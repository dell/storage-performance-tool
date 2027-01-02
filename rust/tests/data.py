"""Steps on parts of objects, those that change their data, and reads that compare it.

The server does what an update says, so an object has what the list of the step
says only if each of them sent the right bytes for the right place.
"""

import csv
import json
import os
import re
import socket
import time
from pathlib import Path

import endpoints
import integrity
import options
import stages
from integrity import fleet
from rdma_integrity import ENGINE, fake, prepare
from stages import file, load, repeated

KB = 1024


def spans(text, size):
    """The first byte of each range and the one after its last byte, for an object of this size."""
    result = []
    for part in text.removeprefix("bytes=").split(","):
        first, last = re.fullmatch(r"(\d*)-(\d*)", part).groups()
        result.append((int(first), int(last) + 1 if last else None) if first else (size - int(last), size))
    return result


def changed(data, text, body):
    """What an object has after such an update."""
    data, rest = bytearray(data), body
    for first, end in spans(text, len(data)):
        size = end - first if end else len(rest) if first == len(data) else len(data) - first
        assert first <= len(data) and len(rest) >= size, (text, len(data), len(body))
        data[first:first + size], rest = rest[:size], rest[size:]
    assert not rest, (text, len(body))
    return bytes(data)


class Parts:
    """A storage whose clients can write and read parts of an object."""

    def do_PUT(self):
        wanted = self.headers["Range"]
        if wanted is None:
            return super().do_PUT()
        path, version = self.target()
        assert not version, self.path
        body, server = self.receive()[0], self.server
        with server.lock:
            server.count["UPDATE"] += 1
            number, versions = server.count["UPDATE"], server.objects.get(path)
            server.log.append(("UPDATE", path, wanted))
            kind = server.mode(number, path) if callable(server.mode) else None
            if kind is None and versions:
                name = f"u{len(versions)}.{number}" if server.versioned else ""
                entry = (name, changed(versions[-1][1], wanted, body), versions[-1][2])
                server.objects[path] = [*versions, entry] if server.versioned else [entry]
        if not versions or kind:
            return self.reply(kind or 404)
        self.reply(200, headers=[("x-amz-version-id", name)] if name else [])

    def do_GET(self):
        wanted, server = self.headers["Range"], self.server
        if wanted is None:
            return super().do_GET()
        path, version = self.target()
        with server.lock:
            server.count["RANGES"] += 1
            number = server.count["RANGES"]
            server.log.append(("RANGES", path, wanted))
            found = [entry for entry in server.objects.get(path, []) if not version or entry[0] == version]
        if not found:
            return self.reply(404)
        name, data = found[-1][:2]
        parts = [(first, data[first:end]) for first, end in spans(wanted, len(data))]
        kind = server.mode(number, path) if callable(server.mode) else None
        about = [("x-amz-version-id", name)] if name else []
        if kind == "whole":
            return self.reply(200, data, about)
        if kind == "damaged":
            first, part = parts[-1]
            parts[-1] = first, part[:-1] + bytes([part[-1] ^ 1])
        if kind == "moved":
            parts[-1] = parts[-1][0] + 1, parts[-1][1]
        if kind == "fewer":
            parts.pop()
        if kind == "twice":
            parts[-1] = parts[0]
        if kind == "turned":
            parts.reverse()
        if kind == "short":
            parts[-1] = parts[-1][0], parts[-1][1][:-1]
        says = lambda first, part: f"bytes {first}-{first + len(part) - 1}/{len(data)}"
        if kind == "last":
            return self.reply(206, parts[-1][1], [*about, *(("Content-Range", says(*part)) for part in parts)])
        if len(parts) == 1 and kind != "fewer":
            return self.reply(206, parts[0][1], [*about, ("Content-Range", says(*parts[0]))])
        lines = [f"\r\n--edge\r\nContent-Type: text/plain\r\nContent-Range: {says(*part)}\r\n\r\n".encode() + part[1]
                 for part in parts]
        body = b"".join(lines)[2 * (number % 2):] + {"open": b"\r\n", "more": b"\r\nmore"}.get(kind, b"\r\n--edge--\r\n")
        self.reply(206, body, [*about, ("Content-Type", "multipart/byteranges; boundary=edge")])


class Storage(Parts, stages.Storage):
    pass


class Told:
    def asked_for(self, kind):
        return [(path, text.removeprefix("bytes=")) for name, path, text in self.log if name == kind]

    def done(self, step=-1):
        """Successes, failures and bytes."""
        return tuple(self.total(column, step) for column in ("CountSucc", "CountFail", "Size"))

    def says(self, step=-1):
        return "".join((self.steps[step] / name).read_text() for name in ("messages.log", "errors.log") if self.steps)


class Run(Told, stages.Run):
    storage = Storage


class Versioned(Told, options.Run):
    """A bucket that keeps all versions. Its server also checks the signature of each request."""

    storage = type("Storage", (Parts, options.Storage), {})


class Chosen(Told, endpoints.Run):
    def __init__(self, *args, **settings):
        super().__init__(*args, storage=Storage, **settings)


def launch(*args, by=Run, **settings):
    return by(*args, **settings)


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, *args, threads=4):
    return ["engine", f"--load-op-type={op}", f"--load-step-id={op}", "--run-id=77",
            f"--storage-driver-limit-concurrency={threads}", "--output-metrics-average-period=0", *args]


def create(n, out, *args, size="10000B", path="/fixture", threads=4):
    return engine("create", f"--load-op-limit-count={n}", f"--item-output-path={path}", f"--item-data-size={size}",
                  f"--item-output-file={out}", *args, threads=threads)


def on(op, items, out=None, *args, random=None, fixed=None, verify=False):
    more = [f"--item-data-ranges-random={random}"] if random is not None else []
    more += [f"--item-data-ranges-fixed={fixed}"] if fixed is not None else []
    more += ["--item-data-verify=true"] if verify else []
    more += [f"--item-output-file={out}"] if out else []
    return engine(op, f"--item-input-file={items}", *more, *args)


def rows(path):
    """Name, offset, size, layer and mask of each object."""
    with Path(path).open(newline="") as f:
        found = [(name, offset, int(size), *state.split("/")) for name, offset, size, state in csv.reader(f)]
    return [(name, offset, size, int(layer, 16), int.from_bytes(bytes.fromhex(mask.zfill(2)), "little"))
            for name, offset, size, layer, mask in found]


def names(work, *kinds):
    return [Path(f"{work}-{kind}.csv") for kind in kinds]


def contents(r):
    return {path: versions[-1][1] for path, versions in r.objects.items()}


def cells(text, size):
    """The numbers of the cells that these ranges are."""
    result = []
    for first, end in spans(text, size):
        cell = (first + 1).bit_length() - 1
        assert (first, end) == ((1 << cell) - 1, min((2 << cell) - 1, size)), (text, size)
        result.append(cell)
    return result


def shared(device):
    """For workers that have the same one."""
    return " ".join(f"{name}={value}" for name, value in device[1].items())


@case
def an_update_replaces_some_cells(run, work):
    made, once, twice = names(work, "made", "once", "twice")
    r = run(create(12, made))
    assert r.code == 0 and r.done() == (12, 0, 120_000), r.output
    before, objects = contents(r), r.objects
    r = run(on("update", made, once, random=3), objects=objects)
    asked = r.asked_for("UPDATE")
    assert r.code == 0 and r.rows()[0]["OpType"] == "UPDATE" and len(dict(asked)) == len(asked) == 12, (r.output, asked)
    bytes_, state = 0, {name: mask for name, _, _, _, mask in rows(once)}
    for path, text in asked:
        chosen = cells(text, 10_000)
        # v5 lists them in this order.
        assert len(chosen) == 3 and chosen == sorted(chosen) and sum(1 << cell for cell in chosen) == state[path], (text, state)
        bytes_ += sum(end - first for first, end in spans(text, 10_000))
        now = contents(r)[path]
        assert len(now) == 10_000 and all(now[a:b] != before[path][a:b] for a, b in spans(text, 10_000) if b - a > 8)
    assert r.done() == (12, 0, bytes_) and len(set(state.values())) > 1, (r.done(), bytes_)
    assert [row[:4] for row in sorted(rows(once))] == [row[:4] for row in sorted(rows(made))], rows(once)
    objects = r.objects
    r = run(on("read", once, verify=True), objects=objects)
    assert r.code == 0 and r.done() == (12, 0, 120_000), r.output
    # It is no longer what the first list says.
    r = run(on("read", made, verify=True), objects=objects)
    assert r.code == 1 and r.done() == (0, 12, 0) and "has other content than it should from byte" in r.says(), (r.output, r.says())
    # There are 14 cells. Those that have the next layer get the one after it.
    r = run(on("update", once, twice, random=14), objects=objects)
    assert r.code == 0 and r.done() == (12, 0, 120_000), r.output
    assert all(len(cells(text, 10_000)) == 14 for _, text in r.asked_for("UPDATE"))
    assert {(row[0], row[4]) for row in rows(twice)} == set(state.items()) and {row[3] for row in rows(twice)} == {1}, rows(twice)
    r = run(on("read", twice, verify=True), objects=r.objects)
    assert r.code == 0 and r.done() == (12, 0, 120_000), r.output
    # None has more.
    r = run(on("update", once, twice.with_suffix(".no"), random=15), objects=objects)
    assert r.code == 1 and r.done() == (0, 12, 0) and not r.asked_for("UPDATE"), r.output
    assert "fewer cells than item.data.ranges.random" in r.says(), r.says()


@case
def an_update_has_the_configured_ranges(run, work):
    made, first = names(work, "made", "first")
    r = run(create(6, made))
    start, objects = contents(r), r.objects
    for i, (fixed, wanted, bytes_, size) in enumerate([
        ("0-99,5000-5999,-10", "0-99,5000-5999,-10", 1110, 10_000), ("-10,0-99", "-10,0-99", 110, 10_000),
        ("9000-", "9000-", 1000, 10_000), ("1KB-2KB,100-199", "1024-2048,100-199", 1125, 10_000),
        ("-100-", "10000-", 100, 10_100), ("-100-,-50-", "10000-10099,10100-", 150, 10_150),
        ("0-0,-100-", "0-0,10000-", 101, 10_100), ("9990-10009", "9990-10009", 20, 10_010),
        ("10000-10004", "10000-10004", 5, 10_005), ("9990-10009,-10-", "9990-10009,10010-", 30, 10_020),
        ("-10-,10005-10019", None, 0, 0), ("10000-10009,10010-10019", "10000-10009,10010-10019", 20, 10_020)]):
        out = names(work, f"out{i}")[0]
        r = run(on("update", made, out, fixed=fixed), objects=objects)
        if wanted is None:
            assert r.code == 1 and r.done() == (0, 6, 0) and "twice" in r.says() and not r.log, (r.output, r.log)
            continue
        assert r.code == 0 and r.done() == (6, 0, 6 * bytes_), (fixed, r.output)
        assert sorted(r.asked_for("UPDATE")) == sorted((path, wanted) for path in start), r.log
        assert sorted(rows(out)) == [(*row[:2], size, 0, 0) for row in sorted(rows(made))], rows(out)
        # It is the same data, which a longer object has more of.
        assert all(now[:10_000] == start[path] and len(now) == size for path, now in contents(r).items()), fixed
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (6, 0, 6 * size), (fixed, r.output)
    # What has the next layer keeps that.
    r = run(on("update", made, first, random=7), objects=objects)
    for i, fixed in enumerate(("0-9999", "-1000-", "4000-4999,-6000-")):
        out = names(work, f"more{i}")[0]
        after = run(on("update", first, out, fixed=fixed), objects=r.objects)
        assert after.code == 0 and [(row[0], *row[3:]) for row in rows(out)] and {row[4] for row in rows(out)} == {row[4] for row in rows(first)}
        again = run(on("read", out, verify=True), objects=after.objects)
        assert again.code == 0 and again.done()[:2] == (6, 0), (fixed, again.output, again.says())
    for fixed, text in {"0-99,50-149": "names some bytes of the object twice", "10001-10002": "does not have all bytes",
                        "-10001": "does not have all bytes", "9000-,-1": "twice"}.items():
        r = run(on("update", made, fixed=fixed), objects=objects)
        assert r.code == 1 and r.done() == (0, 6, 0) and not r.asked_for("UPDATE") and text in r.says(), (fixed, r.output, r.says())


@case
def an_update_can_replace_the_whole_object(run, work):
    made, out, last = names(work, "made", "out", "last")
    for size in (10_000, 1, 0):
        made.unlink(missing_ok=True), out.unlink(missing_ok=True)
        r = run(create(5, made, size=f"{size}B"))
        before = contents(r)
        r = run(on("update", made, out), objects={path: [("", b"x" * size, {})] for path in before})
        assert r.code == 0 and r.done() == (5, 0, 5 * size) and contents(r) == before, r.output
        assert rows(out) == rows(made) or sorted(rows(out)) == sorted(rows(made)), rows(out)
        # Nothing is a range of an empty object.
        assert sorted(r.asked_for("UPDATE")) == sorted((path, f"0-{size - 1}") for path in before if size), r.log
        assert len(stages.requests(r, "PUT")) == 5, r.log
    # A list with changed cells: all of them are written like that.
    made.unlink()
    r = run(create(5, made))
    r = run(on("update", made, last, random=4), objects=r.objects)
    wanted = contents(r)
    r = run(on("update", last), objects={path: [("", b"x" * 10_000, {})] for path in wanted})
    assert r.code == 0 and contents(r) == wanted, r.output


@case
def a_verified_read_finds_every_damage(run, work):
    made, = names(work, "made")
    r = run(create(9, made, size="100000B"))
    objects = r.objects
    r = run(on("read", made, verify=True), objects=objects)
    assert r.code == 0 and r.done() == (9, 0, 900_000), r.output

    def damaged(number, path, data, meta):
        place = {2: 0, 4: 50_000, 6: 99_999}.get(number)
        if place is not None:
            return data[:place] + bytes([data[place] ^ 1]) + data[place + 1:], meta
        return {8: (data[:-1], meta), 9: (data + b"x", meta)}.get(number)

    r = run(on("read", made, verify=True), objects=objects, damage=damaged)
    assert r.done() == (4, 5, 400_000), (r.code, r.output, r.says())
    assert re.search(r"has other content than it should from byte (0|50000|99999) on", r.says()), r.says()
    # Nobody looks at the content without the setting.
    r = run(on("read", made), objects=objects, damage=lambda n, path, data, meta: (bytes(len(data)), meta))
    assert r.code == 0 and r.done() == (9, 0, 900_000), r.output
    # Repeated data needs no list of its own, but other data is something else.
    r = run(on("read", made, None, "--item-data-input-seed=7a42d9c483244168", verify=True), objects=objects)
    assert r.code == 1 and r.done() == (0, 9, 0), r.output


@case
def a_read_can_ask_for_some_ranges(run, work):
    made, changed_, = names(work, "made", "changed")
    r = run(create(8, made))
    r = run(on("update", made, changed_, random=5), objects=r.objects)
    objects = r.objects
    for random in (1, 2, 14):
        for verify in (False, True):
            r = run(on("read", changed_, random=random, verify=verify), objects=objects)
            asked = r.asked_for("RANGES")
            bytes_ = sum(end - first for _, text in asked for first, end in spans(text, 10_000))
            assert r.code == 0 and r.done() == (8, 0, bytes_) and len(dict(asked)) == 8, (random, verify, r.output, r.says())
            assert all(len(cells(text, 10_000)) == random for _, text in asked), asked
    for fixed, size in {"0-99": 100, "-10": 10, "9000-": 1000, "5000-5999,0-99,-10": 1110, "0-4999,5000-9999": 10_000}.items():
        r = run(on("read", changed_, fixed=fixed, verify=True), objects=objects)
        assert r.code == 0 and r.done() == (8, 0, 8 * size) and {text for _, text in r.asked_for("RANGES")} == {fixed}, (fixed, r.output, r.says())
    for fixed in ("9999-10000", "10000-", "-10001", "0-10,10-20"):
        r = run(on("read", changed_, fixed=fixed), objects=objects)
        assert r.code == 1 and r.done() == (0, 8, 0) and not r.asked_for("RANGES"), (fixed, r.output)
    wrong = ["damaged", "moved", "fewer", "twice", "short", "whole", "last", "open", "more"]
    for kind in wrong + ["turned"]:
        for fixed in ("0-99,200-299,5000-5999", "300-4999"):
            r = run(on("read", changed_, fixed=fixed, verify=True), objects=objects, mode=lambda n, path: kind if n == 3 else None)
            fine = kind == "turned" or kind in ("twice", "last", "open", "more") and "," not in fixed
            assert r.done()[:2] == ((8, 0) if fine else (7, 1)) and r.code == 0, (kind, fixed, r.output, r.says())
    r = run(on("read", changed_, fixed="0-99,200-299"), objects=objects, mode=lambda n, path: "damaged" if n == 3 else None)
    assert r.code == 0 and r.done() == (8, 0, 1600), r.output


@case
def each_load_knows_what_the_one_before_it_has_changed(run, work):
    out, = names(work, "out")
    ranges = lambda **which: {"data": {"ranges": which}}
    verified = {"data": {"verify": True}}
    r = run(script(work, [load("create", 60), load("update", **ranges(random=3)), load("read", **verified),
                          load("update", **ranges(fixed=["-500-"])), load("update", **ranges(random=14)),
                          load("read", **verified | {"output": file(out)})]))
    assert r.code == 0, (r.output, r.says())
    assert r.succeeded() == [("CREATE", 60), ("UPDATE", 60), ("READ", 60), ("UPDATE", 60), ("UPDATE", 60), ("READ", 60)], r.output
    assert {row[2:4] for row in rows(out)} == {(10_500, 1)}, rows(out)
    r = run(on("read", out, verify=True), objects=r.objects)
    assert r.code == 0 and r.done() == (60, 0, 60 * 10_500), r.output


def script(work, loads, *args, size="10000B"):
    return stages.script(work, "Pipeline", loads, *args, size=size)


class Slow(Storage):
    """It takes longer for some requests, and no object may have two at the same time."""

    def do_PUT(self):
        path, server = self.target()[0], self.server
        with server.lock:
            number = server.count["AT"] = server.count["AT"] + 1
            assert path not in server.mode, path
            server.mode[path] = number
        time.sleep([0, 0.001, 0.004][number % 3])
        super().do_PUT()

    def receive(self):
        data, headers = super().receive()
        with self.server.lock:
            self.server.log.append(("DATA", self.target()[0], data))
        return data, headers

    def reply(self, *args, **settings):
        if self.command == "PUT":
            with self.server.lock:
                self.server.mode.pop(self.target()[0])
        super().reply(*args, **settings)


@case
def repeated_updates_add_up(run, work):
    made, = names(work, "made")
    again = ["--load-op-recycle-mode=true", "--load-op-limit-count=500"]
    r = run(create(7, made))
    objects = r.objects
    # Other lanes wait while an object has its update.
    for i, (ranges, more) in enumerate([({"random": 2}, []), ({"random": 3}, ["--storage-net-interfaces=lo"]), ({"fixed": "0-9,-5-"}, [])]):
        out = names(work, f"out{i}")[0]
        r = run(on("update", made, out, *again, *more, "--storage-driver-limit-concurrency=16", **ranges), objects=objects, mode={}, storage=Slow)
        assert r.code == 0 and r.done()[:2] == (500, 0) and len(r.asked_for("UPDATE")) == 500, (ranges, r.output)
        # 500 updates of 2 of the 14 cells are about ten layers of each.
        assert len(rows(out)) == 7 and all(row[3] > 5 or row[2] > 10_300 for row in rows(out)), rows(out)
        wanted = sum(row[2] for row in rows(out))
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (7, 0, wanted), (ranges, r.output, r.says())


@case
def a_short_repetition_begins_with_the_first_object(run, work):
    made, = names(work, "made")
    r = run(create(7, made))
    for more in ([], ["--storage-net-interfaces=lo"]):
        again = ["--load-op-recycle-mode=true", "--load-op-limit-count=4", "--storage-driver-limit-concurrency=1"]
        after = run(on("update", made, None, *again, *more, random=2), objects=r.objects)
        assert after.code == 0 and [path for path, _ in after.asked_for("UPDATE")] == [row[0] for row in rows(made)[:4]], after.log


@case
def a_stopped_write_changes_no_list(run, work):
    """Lanes that wait for their turn have chosen an object, but nobody writes it any more."""
    again = ["--load-op-recycle-mode=true", "--load-op-recycle-content-update=true", "--load-op-limit-rate=8",
             "--load-step-limit-time=2s", "--storage-driver-limit-concurrency=10"]
    for i, (op, more) in enumerate([("create", []), ("update", []), ("create", ["--storage-net-interfaces=lo"]), ("update", ["--storage-net-interfaces=lo"])]):
        made, out = names(work, f"made{i}", f"out{i}")
        r = run(create(5, made))
        if op == "create":
            made.write_text(made.read_text().replace("/fixture/", ""))
        place = ["--item-output-path=/fixture"] if op == "create" else []
        r = run(on(op, made, out, *place, *again, *more), objects=r.objects)
        assert r.code == 0 and r.done()[0] > 8 and len(rows(out)) == 5, (op, more, r.output)
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (5, 0, 50_000), (op, more, r.output, r.says())


@case
def a_changed_object_is_in_the_list_once(run, work):
    made, twice, odd, kept = names(work, "made", "twice", "odd", "kept")
    r = run(create(6, made))
    objects, lines = r.objects, made.read_text().splitlines(keepends=True)
    twice.write_text("".join([*lines, lines[2].replace(",0/0", ",1/0")]))
    # An object of 10,000 bytes has 14 cells.
    odd.write_text("".join([*lines[:5], lines[5].replace(",0/0", ",0/0040")]))
    renew = ["--load-op-recycle-mode=true", "--load-op-recycle-content-update=true", "--load-op-limit-count=20"]
    with fleet(work) as workers:
        for more in ([], workers.args):
            for items, text in ((twice, "has an object in several rows"), (odd, "items file line 6 names a part that its object does not have")):
                for args in (on("update", items, None, *more, random=2), on("update", items, None, *more), on("update", items, None, *renew, *more),
                             on("create", items, None, *renew, *more)):
                    r = run(args, objects=objects)
                    assert r.code == 1 and text in r.output and not r.log, (args, r.output, r.log)
                # So it is if only a later load changes them.
                r = run(script(work, [load("read", input=file(items)), load("update", data={"ranges": {"random": 2}})], *more), objects=objects)
                assert r.code == 1 and text in r.output and not r.log, (r.output, r.log)
            # The names say something else to a load that works on files.
            named, other = ("".join(line.replace("/fixture/", place, 1) for line in lines[:2] for place in places)
                            for places in (("/fixture/", "fixture/"), ("/fixture/d/", "/fixture/d/./")))
            for listed, good in ((named, False), (other, True)):
                odd.with_suffix(".names").write_text(listed)
                first = load("noop", input=file(odd.with_suffix(".names")))
                first["storage"] = {"driver": {"type": "fs"}}
                second = load("update")
                second["storage"] = {"driver": {"type": "s3"}}
                there = {path: [("", b"x" * 10_000, {})] for path, *_ in rows(odd.with_suffix(".names"))}
                r = run(script(work, [first, second], *more), objects=there)
                assert (r.code == 0) == good and ("has an object in several rows" in r.output) != good, (listed, r.output, r.log)
                assert {path for path, _ in r.asked_for("UPDATE")} == (set(there) if good else set()), r.log
                assert not good or r.succeeded() == [("NOOP", 4), ("UPDATE", 4)], r.output
            # Two objects of a manifest can become the same new one.
            args = on("create", kept, None, "--item-output-path=/fixture", *renew, *more)
            kept.write_text("bucket,key,size,version_id\na,k,10000,\na,l,10000,\nb,k,10000,\n")
            r = run(args)
            assert r.code == 1 and "has an object in several rows" in r.output and not r.log, (r.output, r.log)
            kept.write_text("bucket,key,size,version_id\na,k,10000,\na,l,10000,\nb,m,10000,\n")
            r = run(args)
            assert r.code == 0 and r.done() == (20, 0, 200_000) and set(r.objects) == {f"/fixture/{key}" for key in "klm"}, (r.output, r.done())
            # Others leave their objects alone.
            r = run(on("read", twice, None, *more, verify=True), objects=objects)
            assert r.code == 0 and r.done() == (6, 1, 60_000), (r.output, r.says())


@case
def a_pipeline_changes_one_kind_of_storage(run, work):
    made, = names(work, "made")
    objects = run(create(6, made)).objects
    random = {"ranges": {"random": 3}}

    def by(driver, *args, **item):
        return {**load(*args, **item), "storage": {"driver": {"type": driver}}}

    with fleet(work) as workers:
        for more in ([], workers.args):
            for loads in (
                [by("fs", "update", input=file(made), data=random), by("s3", "update", data=random)],
                [by("fs", "create", input=file(made), output={"path": str(work)}), by("s3", "update")],
                [by("s3", "create", 6), by("dummy-mock", "update", data=random)],
                [by("s3", "update", input=file(made), data=random), by("s3", "read"), by("dummy-mock", "delete")],
            ):
                r = run(script(work, loads, *more), objects=objects)
                text = "the loads of a pipeline that changes the data of objects cannot work in several kinds of storage"
                assert r.code == 1 and text in r.output and not r.log and contents(r) == {path: body for path, ((_, body, _),) in objects.items()}, (r.output, r.log)
            # Without a change each can have its own.
            r = run(script(work, [by("s3", "create", 6), by("dummy-mock", "read")], *more))
            assert r.code == 0 and r.succeeded() == [("CREATE", 6), ("READ", 6)], r.output


@case
def a_step_changes_a_name_once(run, work):
    out, = names(work, "out")
    naming = ["--item-naming-type=serial", "--item-naming-radix=10", "--item-naming-length=1", "--item-naming-seed=4",
              "--item-naming-step=1", "--item-naming-prefix=/fixture/"]
    objects = run(create(10, out, *naming[:-1])).objects
    assert len(objects) == 10, objects

    def update(n, *more, naming=naming):
        out.unlink(missing_ok=True)
        args = engine("update", f"--load-op-limit-count={n}", "--item-data-size=10000B", "--item-data-ranges-random=7", f"--item-output-file={out}")
        return run([*args, *naming, *more], objects=objects)

    with fleet(work) as workers:
        # One of them has two names and the others one.
        r = update(4, *workers.args, "--item-naming-radix=4")
        assert r.code == 0 and r.done()[:2] == (4, 0) and {name for name, *_ in rows(out)} == {f"/fixture/{i}" for i in range(4)}, r.output
        for more, most in (([], 10), (workers.args, 9), (workers.args, 7)):
            r = update(most, *more)
            assert r.code == 0 and r.done()[:2] == (most, 0) and len({name for name, *_ in rows(out)}) == most, (r.output, r.done())
            r = run(on("read", out, None, *more, verify=True), objects=r.objects)
            assert r.code == 0 and r.done()[:2] == (most, 0), (r.output, r.says())
            for n in (11, 0):
                r = update(n, *more)
                assert r.code in (1, 2) and "item.naming gives the same name to several objects" in r.output and not r.log, (n, r.output, r.log)
            # So it is with those that a pipeline makes.
            loads = [load("create", 11), load("update", data={"ranges": {"random": 1}})]
            r = run(script(work, loads, *naming[:-1], *more))
            assert r.code in (1, 2) and "item.naming gives the same name to several objects" in r.output and not r.log, (r.output, r.log)
            # A load that gets no operation has no need for them.
            twice = work.with_name(f"{work.name}-twice.csv")
            twice.write_text("".join(f"/fixture/{name},0,10240,0/0\n" for name in "aba"))
            for idle in stages.limited(stages.weighted("update", 0), count=11), stages.weighted("update", 0, input=stages.file(twice)):
                r = run(stages.script(work, "Weighted", [stages.limited(stages.weighted("create", 9), count=9), idle], *naming, *more))
                assert r.code == 0 and r.succeeded()[0] == ("CREATE", 9), r.output
        # All of them would have the same ones.
        random = ["--item-naming-type=random", "--item-naming-seed=5", "--item-naming-prefix=/fixture/"]
        r = update(9, *workers.args, naming=random)
        assert r.code in (1, 2) and "item.naming gives the same name to several objects" in r.output and not r.log, (r.output, r.log)


@case
def a_load_without_storage_keeps_the_names(run, work):
    """It has those of the load before it, whatever it says itself."""
    def by(driver, op, **item):
        return load(op, **item) | {"storage": {"driver": {"type": driver}}}

    items = work.with_name(f"{work.name}-items.csv")
    items.write_text("one,0,128,0/0\n")
    for driver in "fs", "dummy-mock", "s3":
        for first in "read", "update":
            place, out = (work.with_name(f"{work.name}-{driver}-{first}{end}") for end in ("", ".csv"))
            place.mkdir(), (place / "one").write_bytes(b"x" * 128)
            loads = [by("fs", first, input=file(items)), by(driver, "noop", output=file(out))]
            r = run(script(work, loads, size="128B"), directory=place)
            assert r.code == 0 and [name for name, *_ in rows(out)] == ["one"], (r.output, r.says())
    # It can be between others.
    for driver in "fs", "dummy-mock":
        out = work.with_name(f"{work.name}-{driver}.csv")
        r = run(script(work, [load("create", 4), by(driver, "noop"), load("update", data={"ranges": {"random": 2}}, output=file(out))]))
        assert r.code == 0 and r.succeeded() == [("CREATE", 4), ("NOOP", 4), ("UPDATE", 4)], r.output
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done()[:2] == (4, 0), r.output


@case
def an_object_that_fails_is_not_updated_again(run, work):
    made, out = names(work, "made", "out")
    r = run(create(9, made))
    bad = sorted(r.objects)[4]
    r = run(on("update", made, out, "--load-op-recycle-mode=true", "--load-op-limit-count=200", "--storage-driver-limit-concurrency=16", random=3),
            objects=r.objects, mode=lambda n, path: 500 if path == bad and n > 40 else None)
    assert r.code == 0 and r.done()[:2] == (199, 1) and bad not in {row[0] for row in rows(out)} and len(rows(out)) == 8, (r.output, rows(out))
    assert "1 of 9 objects were not used again" in r.says(), r.says()
    r = run(on("read", out, verify=True), objects=r.objects)
    assert r.code == 0 and r.done() == (8, 0, 80_000), (r.output, r.says())


@case
def repeated_writes_can_have_new_content(run, work):
    again = ["--load-op-recycle-mode=true", "--storage-driver-limit-concurrency=16"]
    for op in ("create", "update"):
        made, out = names(work, f"{op}-made", op)
        place = ["--item-output-path=/fixture"] if op == "create" else []
        r = run(create(5, made))
        first, objects = contents(r), r.objects
        if op == "create":
            # These are the names below the path of new objects.
            made.write_text(made.read_text().replace("/fixture/", ""))
        r = run(on(op, made, out, *place, *again, "--load-op-recycle-content-update=true", "--load-op-limit-count=400"), objects=objects,
                mode={}, storage=Slow)
        assert r.code == 0 and r.done() == (400, 0, 4_000_000), r.output
        sent = {path: [data for kind, name, data in r.log if (kind, name) == ("DATA", path)] for path in first}
        for path, each in sent.items():
            assert len(set(each)) == len(each) > 50 and each[0] == first[path], (path, len(set(each)), len(each))
        assert len(rows(out)) == 5, rows(out)
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (5, 0, 50_000), (op, r.output, r.says())
        # Otherwise it is the same each time, and nobody has to wait.
        r = run(on(op, made, None, *place, *again, "--load-op-limit-count=100"), objects=objects)
        assert r.code == 0 and contents(r) == first, r.output


@case
def files_have_ranges_too(run, work):
    top, (made, once, more, last) = work.with_name(f"{work.name}-data"), names(work, "made", "once", "more", "last")
    fs = lambda args: [*args, "--storage-driver-type=fs"]
    r = run(fs(create(10, made, path=top)))
    assert r.code == 0 and r.done() == (10, 0, 100_000), r.output
    r = run(fs(on("read", made, verify=True)))
    assert r.code == 0 and r.done() == (10, 0, 100_000), (r.output, r.says())
    before = {path: path.read_bytes() for path in top.iterdir()}
    r = run(fs(on("update", made, once, random=4)))
    bytes_ = sum(end - first for path, *_ , mask in rows(once) for first, end in
                 ((1 << cell) - 1 < 10_000 and ((1 << cell) - 1, min((2 << cell) - 1, 10_000)) for cell in range(14) if mask >> cell & 1))
    assert r.code == 0 and r.done() == (10, 0, bytes_), (r.output, bytes_)
    assert all(path.stat().st_size == 10_000 and path.read_bytes() != data for path, data in before.items())
    r = run(fs(on("read", once, verify=True)))
    assert r.code == 0 and r.done() == (10, 0, 100_000), (r.output, r.says())
    r = run(fs(on("read", made, verify=True)))
    assert r.code == 1 and r.done() == (0, 10, 0) and "has other content than it should from byte" in r.says(), r.says()
    for random, fixed, size in ((3, None, None), (None, "0-99,-10", 110), (None, "5000-", 5000)):
        r = run(fs(on("read", once, random=random, fixed=fixed, verify=True)))
        assert r.code == 0 and r.done()[:2] == (10, 0) and size in (None, r.done()[2] // 10), (random, fixed, r.output, r.says())
    r = run(fs(on("update", once, more, fixed="-100-")))
    assert r.code == 0 and r.done() == (10, 0, 1000) and {path.stat().st_size for path in before} == {10_100}, r.output
    r = run(fs(on("read", more, verify=True)))
    assert r.code == 0 and r.done() == (10, 0, 101_000), (r.output, r.says())
    # The whole file, and one that is not there is not made.
    lost = Path(rows(more)[0][0])
    lost.unlink()
    r = run(fs(on("update", more, last)))
    assert r.code == 0 and r.done() == (9, 1, 9 * 10_100) and not lost.exists() and len(rows(last)) == 9, r.output
    # One that is shorter than its list says.
    os.truncate(rows(last)[0][0], 5000)
    for verify, done in ((False, (9, 0)), (True, (8, 1))):
        r = run(fs(on("read", last, fixed="4000-5999", verify=verify)))
        assert r.code == 0 and r.done()[:2] == done and r.done()[2] in (9 * 2000 - 1000, 8 * 2000), (verify, r.output)


@case
def a_verified_file_has_nothing_more(run, work):
    top, (made, out, last) = work.with_name(f"{work.name}-data"), names(work, "made", "out", "last")
    fs = lambda args: [*args, "--storage-driver-type=fs"]
    r = run(fs(create(4, made, path=top)))
    files = [Path(row[0]) for row in rows(made)]
    with files[1].open("ab") as f:
        f.write(b"more")
    for fixed, good in (None, 3), ("9000-", 3), ("-100", 3), ("0-99", 4), ("9000-9999", 4):
        r = run(fs(on("read", made, fixed=fixed, verify=True)))
        assert r.done()[:2] == (good, 4 - good) and r.code == 0, (fixed, r.output)
        assert good == 4 or "other content than it should from byte 10000 on" in r.says(), r.says()
    # An update of a whole object leaves nothing of the one before.
    r = run(fs(on("update", made, out)))
    assert r.code == 0 and r.done() == (4, 0, 40_000) and all(path.stat().st_size == 10_000 for path in files), r.output
    # Objects without content.
    made.unlink()
    r = run(fs(create(4, made, size="0B", path=f"{top}-0")))
    files = [Path(row[0]) for row in rows(made)]
    files[0].write_bytes(b"x")
    files[1].unlink()
    files[1].mkdir()
    r = run(fs(on("read", made, verify=True)))
    assert r.code == 0 and r.done() == (2, 2, 0) and "cannot verify" in r.says(), (r.output, r.says())
    # A list with what was left of a file can be used again.
    made.unlink(), out.unlink()
    r = run(fs(create(3, made, path=f"{top}-1")))
    r = run(fs(on("update", made, out, random=14)))
    r = run(fs(on("update", out, last, random=14)))
    os.truncate(rows(last)[0][0], 100)
    out.unlink()
    r = run(fs(on("read", last, out)))
    assert r.code == 0 and sorted(row[2] for row in rows(out)) == [100, 10_000, 10_000], (r.output, rows(out))
    r = run(fs(on("read", out, verify=True)))
    assert r.code == 0 and r.done() == (3, 0, 20_100), (r.output, r.says())


@case
def a_mock_counts_the_same_bytes(run, work):
    made, out = names(work, "made", "out")
    mock = lambda args: [*args, "--storage-driver-type=dummy-mock"]
    r = run(mock(create(50, made)))
    r = run(mock(on("update", made, out, random=14)))
    assert r.code == 0 and r.done() == (50, 0, 500_000) and {row[3:] for row in rows(out)} == {(1, 0)} or \
        {row[3:] for row in rows(out)} == {(0, (1 << 14) - 1)}, (r.output, rows(out)[:3])
    r = run(mock(on("read", made, fixed="0-99,-10")))
    assert r.code == 0 and r.done() == (50, 0, 5500), r.output
    r = run(mock(on("update", made, fixed="-1KB-")))
    assert r.code == 0 and r.done() == (50, 0, 50 * KB), r.output
    r = run(mock(on("read", made, verify=True)))
    assert r.code == 0 and "moves no data that item.data.verify=true could compare" in r.says(), r.says()


@case
def an_update_makes_a_version(run, work):
    made, out = names(work, "made", "out")
    on_, v = "--storage-object-versioning=true", {"by": Versioned}
    kept = lambda: options.Has(versioning="Enabled")
    r = run(create(6, made, on_), mode=kept(), **v)
    assert r.code == 0 and all("~v" in row[0] for row in rows(made)), (r.output, rows(made))
    r = run(on("update", made, out, on_, random=3), objects=r.objects, mode=kept(), **v)
    assert r.code == 0 and all("~u" in row[0] for row in rows(out)), (r.output, rows(out))
    r = run(on("update", out, None, on_, fixed="-100-"), objects=r.objects, mode=kept(), **v)
    assert r.code == 0 and all(len(versions) == 3 for versions in r.objects.values()), r.output
    # Each list knows what its versions have.
    for items in (made, out):
        for random in (None, 2):
            again = run(on("read", items, None, on_, random=random, verify=True), objects=r.objects, mode=kept(), **v)
            assert again.code == 0 and again.done()[:2] == (6, 0), (items, again.output, again.says())
            assert all("~" in name for name in again.named("GET") if "/" in name[1:]), again.named("GET")


@case
def other_data_has_ranges_too(run, work):
    """Data of a file, compressible data, and data that no two objects share."""
    source = work.with_name(f"{work.name}-source")
    source.write_bytes(os.urandom(3000))
    for i, more in enumerate((["--item-data-input-file=" + str(source)], ["--item-data-input-layer-size=100B"],
                              ["--item-data-input-seed=12345"],
                              ["--item-data-dedupable=false"])):
        made, out, last = names(work, f"made{i}", f"out{i}", f"last{i}")
        r = run(create(6, made, *more))
        assert r.code == 0, (more, r.output)
        r = run(on("update", made, out, *more, random=3), objects=r.objects)
        assert r.code == 0 and r.done()[:2] == (6, 0), (more, r.output)
        r = run(on("update", out, last, *more, fixed="0-99,-300-"), objects=r.objects)
        assert r.code == 0 and r.done() == (6, 0, 2400), (more, r.output)
        objects = r.objects
        for random in (None, 2):
            r = run(on("read", last, None, *more, random=random, verify=True), objects=objects)
            assert r.code == 0 and r.done()[:2] == (6, 0), (more, r.output, r.says())
        if "dedupable" in more[0]:
            assert "disabling verification" in r.says(), r.says()
            assert len({data[:8] for data in contents(r).values()}) == 6


@case
def a_checksum_is_that_of_the_request(run, work):
    made, = names(work, "made")
    r = run(create(4, made), by=Versioned)
    objects = r.objects
    for name in ("md5", "crc32c", "sha256"):
        header, value = options.CHECKSUMS[name]
        for more in ({"random": 3}, {"fixed": "0-99,-5-"}, {}):
            r = run(on("update", made, None, *options.checksum(name), **more), objects=objects, by=Versioned)
            sent = r.about("PUT")
            assert r.code == 0 and len(sent) == 4 and all(seen.headers[header] == value(seen.data) for seen in sent), (name, more, r.output)
    for random in (None, 3):
        r = run(on("read", made, None, *options.checksum("crc32c"), random=random, verify=True), objects=objects, by=Versioned)
        assert r.code == 0 and not any("checksum" in name.lower() for seen in r.about("GET") for name in seen.headers), r.output


@case
def other_routes_do_the_same(run, work):
    routes = {"bound": (["--storage-net-interfaces=lo"], Run), "rdma": (ENGINE, Run), "chosen": ([endpoints.ALL, endpoints.TURNS], Chosen)}
    for name, (more, by) in routes.items():
        made, out, last = names(work, f"{name}-made", f"{name}-out", f"{name}-last")
        r = run(create(8, made, *more, size="100000B"), by=by)
        assert r.code == 0 and r.done() == (8, 0, 800_000), (name, r.output)
        r = run(on("update", made, out, *more, random=5), objects=r.objects, by=by)
        assert r.code == 0 and len(r.asked_for("UPDATE")) == 8, (name, r.output, r.says())
        r = run(on("update", out, last, *more, fixed="0-99,-1000-"), objects=r.objects, by=by)
        assert r.code == 0 and r.done() == (8, 0, 8800), (name, r.output)
        objects = r.objects
        r = run(on("read", last, None, *more, random=5), objects=objects, by=by)
        assert r.code == 0 and len(r.asked_for("RANGES")) == 8, (name, r.output)
        # RDMA has no route for data that is compared.
        plain = [] if name == "rdma" else more
        for random in (None, 3):
            r = run(on("read", last, None, *plain, random=random, verify=True), objects=objects, by=by)
            assert r.code == 0 and r.done()[:2] == (8, 0), (name, r.output, r.says())


@case
def an_object_without_such_a_range_is_only_a_failure(run, work):
    """Nobody asks for anything there, and the evidence of the route says so."""
    made, = names(work, "made")
    small = made.with_suffix(".small")
    r = run(create(1, small, size="1B"))
    objects = dict(r.objects)
    r = run(create(11, made))
    objects |= r.objects
    made.write_text(made.read_text() + small.read_text())
    device = fake(Run.options)
    with fleet(work, more=shared(device)) as workers:
        for more in (["--storage-net-interfaces=lo"], ENGINE):
            for args in ([], workers.args):
                for op, kind in (("update", "UPDATE"), ("read", "RANGES")):
                    r = run(on(op, made, None, *more, *args, random=3), objects=objects, device=device)
                    assert r.code == 0 and r.done()[:2] == (11, 1) and len(r.asked_for(kind)) == 11, (op, more, r.output, r.says())
                    assert args or "fewer cells than item.data.ranges.random" in r.says(), r.says()
                    sent = r.custody()["requests"]
                    assert sent == {"succeeded": 11, "failed": 0, "payloads": 11}, sent


class Gone(Storage):
    """It takes no connections any more after some requests, each of which needs one."""

    def do_GET(self):
        with self.server.lock:
            self.server.count["RANGE"] += 1
            last = self.server.count["RANGE"] == 12
        self.reply(206, b"x", [("Content-Range", "bytes 0-0/1024"), ("Connection", "close")])
        if last:
            self.server.socket.shutdown(socket.SHUT_RDWR)


@case
def a_connection_that_fails_at_the_end_is_in_the_evidence(run, work):
    """The step ends while lanes connect, some of whose operations have not begun."""
    with fleet(work, 2) as workers:
        for args in ([], workers.args):
            r = run(engine("read", "--item-naming-prefix=/fixture/x", "--item-data-size=1KB", "--item-data-ranges-fixed=0-0",
                           "--load-step-limit-time=2s", "--load-op-limit-fail-count=0", "--storage-net-interfaces=lo",
                           "--storage-driver-threads=3", *args, threads=12), storage=Gone)
            good, bad, _ = r.done()
            assert r.code == 0 and good >= 12 and bad, (r.done(), r.output)
            sent = r.custody()["requests"]
            assert sent["succeeded"] == sent["payloads"] == good and sent["failed"] >= bad, (sent, r.done())


@case
def workers_know_their_objects(run, work):
    made, once, last = names(work, "made", "once", "last")
    source = work.with_name(f"{work.name}-source")
    source.write_bytes(os.urandom(3000))
    device = fake(Run.options)
    with fleet(work, more=shared(device)) as workers:
        # They all have the file with the data. The updates go over HTTP.
        for more in (["--item-data-input-file=" + str(source)], ENGINE):
            r = run(create(30, made, *more, *workers.args), device=device)
            assert r.code == 0, r.output
            for which in ({"random": 6}, {"fixed": "-10-"}, {}):
                after = run(on("update", made, once, *more, *workers.args, **which), objects=r.objects, device=device)
                assert after.code == 0 and after.done()[:2] == (30, 0), (more, which, after.output)
                plain = [] if more == ENGINE else more
                again = run(on("read", once, None, *plain, *workers.args, verify=True), objects=after.objects)
                assert again.code == 0 and again.done()[:2] == (30, 0), (more, which, again.output, again.says())
                once.unlink()
            made.unlink()
        r = run(create(3, made, "--item-data-input-file=/nowhere", *workers.args))
        assert r.code == 1 and "item.data.input.file" in r.output and not r.count["PUT"], r.output
        r = run(create(30, made, *workers.args))
        assert r.code == 0, r.output
        r = run(on("update", made, once, *workers.args, random=6), objects=r.objects)
        assert r.code == 0 and r.done()[:2] == (30, 0) and len(dict(r.asked_for("UPDATE"))) == 30, r.output
        r = run(on("update", once, last, *workers.args, fixed="-10-"), objects=r.objects)
        assert r.code == 0 and r.done() == (30, 0, 300), r.output
        objects = r.objects
        r = run(on("read", last, None, *workers.args, verify=True), objects=objects)
        assert r.code == 0 and r.done() == (30, 0, 300_300), (r.output, r.says())
        r = run(on("read", last, None, *workers.args, random=6, verify=True), objects=objects)
        assert r.code == 0 and r.done()[:2] == (30, 0), (r.output, r.says())


@case
def a_failed_update_changes_nothing(run, work):
    made, out = names(work, "made", "out")
    r = run(create(10, made))
    objects = r.objects
    r = run(on("update", made, out, random=3), objects=objects, mode=lambda n, path: 503 if n % 2 else None)
    assert r.code == 0 and r.done()[:2] == (5, 5) and len(rows(out)) == 5, r.output
    r = run(on("read", out, verify=True), objects=r.objects)
    assert r.code == 0 and r.done() == (5, 0, 50_000), r.output
    r = run(on("update", made, out.with_suffix(".none"), random=3), objects=objects, mode=lambda n, path: 403)
    assert r.code == 1 and r.done()[:2] == (0, 10) and "403" in r.says(), (r.output, r.says())


@case
def what_has_no_meaning_is_refused(run, work):
    made, = names(work, "made")
    r = run(create(4, made))
    objects = r.objects
    meta = "--storage-integrity-mode=metadata"
    for args, text in (
        (on("read", made, fixed="-100-"), "can only append to an object with load.op.type=update"),
        (on("read", made, fixed="99-0"), "needs ranges such as"), (on("read", made, fixed="x"), "needs ranges such as"),
        (on("read", made, random=-1), "item.data.ranges.random"),
        (on("read", made, None, meta, random=1), "item.data.ranges needs storage.integrity.mode=none"),
        (on("update", made, None, meta), "load.op.type=update needs storage.integrity.mode=none"),
        (on("read", made, None, meta, verify=True), "item.data.verify=true needs storage.integrity.mode=none"),
        (on("read", made, None, "--load-op-read-range-size=10", random=1), "cannot be combined with load.op.read.range"),
        (on("read", made, None, "--storage-net-http-read-metadata-only=true", random=1), "metadata.only=false"),
        (on("read", made, None, "--storage-object-tagging-enabled=true", random=1), "tagging.enabled=false"),
        (on("read", made, None, "--storage-driver-type=s3-aws", random=1), "is not supported by the s3-aws storage driver"),
        (on("update", made, None, "--storage-driver-type=s3-aws", random=1), "is not supported by the s3-aws storage driver"),
        (on("read", made, None, *ENGINE, verify=True), "item.data.verify=true needs storage.driver.type=s3"),
        (on("read", made, None, "--load-op-recycle-mode=true", "--load-op-recycle-content-update=true", "--load-op-limit-count=9"),
         "only changes what a load creates or replaces as a whole"),
        (on("update", made, None, "--load-op-recycle-mode=true", "--load-op-recycle-content-update=true", "--load-op-limit-count=9", random=1),
         "only changes what a load creates or replaces as a whole"),
        (on("read", made, None, "--item-data-ranges-threshold=1000B", random=1), "item.data.ranges.threshold cannot divide reads"),
        (on("read", made, None, "--item-data-ranges-threshold=1000B", random=1, verify=True), "item.data.ranges.threshold cannot divide reads"),
        (on("update", made, None, "--storage-driver-type=s3-aws", "--storage-object-tagging-enabled=true"),
         "load.op.type=update needs storage.object.tagging.enabled=false"),
        (on("create", made, None, "--load-op-recycle-mode=true", "--load-op-recycle-content-update=true", "--load-op-limit-count=9",
            "--item-data-ranges-threshold=1000B"), "writes whole objects and needs item.data.ranges.threshold=0"),
    ):
        r = run(args, objects=objects)
        assert r.code == 2 or r.code == 1 and not r.steps, (args, r.code, r.output)
        assert text in r.output and not r.log, (args, text, r.output)
    # v5 ignores these settings for other operations.
    for op in ("stat", "delete"):
        r = run(on(op, made, random=3, verify=True), objects=objects)
        assert r.code == 0 and r.done()[:2] == (4, 0), r.output


@case
def the_sdk_replaces_whole_objects(run, work):
    made, out = names(work, "made", "out")
    r = run(create(5, made))
    before = contents(r)
    r = run([*on("update", made, out), "--storage-driver-type=s3-aws"], objects={path: [("", b"x", {})] for path in before})
    assert r.code == 0 and contents(r) == before and r.done() == (5, 0, 50_000), r.output
    assert sorted(rows(out)) == sorted(rows(made)), rows(out)


@case
def a_script_has_steps_for_it(run, work):
    made, out = names(work, "made", "out")
    source = work.with_name(f"{work.name}.js")
    source.write_text(f"""
        const item = {{data: {{size: "10000B"}}, output: {{path: "/fixture", file: {json.dumps(str(made))}}}}};
        CreateLoad.config({{load: {{op: {{limit: {{count: 20}}}}}}, item}}).run();
        const on = (from, file) => ({{item: {{input: {{file: from}}, output: {{file}}}}}});
        UpdateRandomRangeLoad.config(on({json.dumps(str(made))}, {json.dumps(str(out))})).run();
        ReadVerifyLoad.config(on({json.dumps(str(out))}, null)).run();
        ReadRandomRangeLoad.config(on({json.dumps(str(out))}, null)).run();
        ReadVerifyRandomRangeLoad.config(on({json.dumps(str(out))}, null)).run();
    """)
    r = run(["engine", f"--run-scenario={source}", "--run-id=77", "--output-metrics-average-period=0"])
    assert r.code == 0 and len(r.steps) == 5, r.output
    asked = r.asked_for("UPDATE"), r.asked_for("RANGES")
    assert [len(all_) for all_ in asked] == [20, 40] and all("," not in text for all_ in asked for _, text in all_), asked


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
