"""What a step writes down about each of its requests, in the columns of v5.

The server knows which requests it has had and how it has answered them, so the rows have to say the same. They are also the
only difference that the setting makes: the requests stay what they are.
"""

import csv
import json
import re
import resource
import time
from collections import Counter, namedtuple
from pathlib import Path

import copies
import data
import endpoints
import integrity
import language
import listing
import lists
import mixed
import multipart
import options
import ranges
import settings
import stages
import tables
from aws import by_sdk
from data import create, engine, names, on
from integrity import fleet
from rdma_integrity import ENGINE, fake, prepare
from settings import NIC, ROUTES, Faults, chosen, first, listed, retry, sent, stored
from stages import file, load, repeated, weighted

INTO = "--item-output-path=/fixture"
ON, TIMES = "--output-metrics-trace-persist=true", "--output-metrics-timing-persist=true"
TRACE, TIMING = "op.trace.csv", "timing.metrics.log"
LOST = "cannot write all lines of op.trace.csv or timing.metrics.log"
Row = namedtuple("Row", "node path op status start duration latency data size")

# What v5 calls each status, and what the SDK's driver calls some of them.
CALLED = {301: "RESP_FAIL_CLIENT", 400: "RESP_FAIL_CLIENT", 401: "RESP_FAIL_AUTH", 403: "RESP_FAIL_AUTH", 404: "RESP_FAIL_NOT_FOUND",
          409: "RESP_FAIL_CLIENT", 412: "RESP_FAIL_CLIENT", 413: "RESP_FAIL_SVC", 414: "RESP_FAIL_SVC", 416: "RESP_FAIL_CLIENT",
          429: "RESP_FAIL_CLIENT", 500: "RESP_FAIL_SVC", 503: "RESP_FAIL_SVC", 504: "FAIL_TIMEOUT", 507: "RESP_FAIL_SPACE", "cut": "FAIL_IO"}
BY_SDK = CALLED | {413: "RESP_FAIL_CLIENT", 414: "RESP_FAIL_CLIENT", 504: "RESP_FAIL_SVC"}

CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def launch(*args, by=settings.Run, **more):
    return by(*args, **more)


def trace(r, step=-1, name=TRACE):
    """The rows of a step, each of which has to make sense on its own."""
    with (r.steps[step] / name).open(newline="") as f:
        found = [Row(*row) for row in csv.reader(f)]
    for row in found:
        assert (not row.start) <= (not row.duration) and not ("," in row.path), row
        if row.start:
            assert abs(int(row.start) / 1e6 - time.time()) < 300, row
        if row.duration:
            longest = int(row.duration)
            assert longest > 0 and all(0 < int(part) <= longest for part in (row.latency, row.data) if part), row
        if row.node and row.data:
            assert int(row.latency) <= int(row.data), row
    return found


def node(r):
    return f"127.0.0.1:{r.server.server_port}"


def times(r, step=-1):
    """The latency and the duration of each operation that succeeded."""
    lines = [[int(n) for n in line.split(" ")] for line in (r.steps[step] / TIMING).read_text().splitlines()]
    assert all(0 <= latency <= duration for latency, duration in lines), lines
    return lines


def count(rows, *columns):
    return Counter(tuple(getattr(row, column) for column in columns) for row in rows)


SDK = type("Sdk", (by_sdk(data),), {"storage": settings.Run.storage})


@case
def every_request_has_a_row(run, work):
    objects = stored(20)
    items = listed(work, objects)
    wrong = dict(zip(objects, CALLED))
    mode = lambda: Faults(lambda method, path, n: wrong.get(path))
    for route, (more, how) in (ROUTES | {"aws": ([], {"by": SDK})}).items():
        called = BY_SDK if route == "aws" else CALLED
        for op, sends, moves in (("create", True, True), ("read", False, True), ("update", True, True), ("stat", False, False), ("delete", False, False)):
            r = run(on(op, items, None, ON, *more, *[INTO] * (op == "create")), objects=objects, mode=mode(), **how)
            assert r.code == 0 and r.done()[:2] == (4, 16), (route, op, r.code, r.done(), r.output)
            rows = trace(r)
            assert {(row.path, row.op, row.status) for row in rows} == {(path, op.upper(), called.get(wrong.get(path), "SUCC")) for path in objects}
            assert len(rows) == 20, (route, op, rows)
            for row in rows:
                good = row.status == "SUCC"
                # The SDK only counts what it has stored.
                assert row.size == ("1000" if moves and (good or sends and route != "aws") else "0"), (route, row)
                assert row.start and row.duration and (row.latency or not good), (route, row)
                assert bool(row.data) <= (op == "read" and good), (route, row)
            nodes = {row.node for row in rows}
            assert nodes == ({""} if route == "aws" else {f"127.0.0.{n}:{r.server.server_port}" for n in ([1, 2, 3] if route == "turns" else [1])}), (route, nodes)
            assert not (r.steps[0] / TIMING).exists()
    r = run(on("read", items, None, ON, *ROUTES["turns"][0]), objects=objects, **ROUTES["turns"][1])
    assert r.code == 0 and count(trace(r), "node") == {(f"127.0.0.{n}:{r.server.server_port}",): times for n, times in Counter(r.nodes("GET")).items()}, r.nodes()


@case
def the_requests_stay_what_they_are(run, work):
    """With names of versions or tags, and without them."""
    there = {f"/fixture/o{i}": [("old", b"a" * 3000, {}), ("new", bytes([i]) * 3000, {})] for i in range(12)}
    plain, named = names(work, "plain", "named")
    for items, version in (plain, ""), (named, "~old"):
        items.write_text("".join(f"{path}{version if i % 2 else ''},0,3000,0/0\n" for i, path in enumerate(there)))

    def requests(r):
        headers = lambda seen: tuple((name, value) for name, value in seen.headers.items() if name.lower() not in ("host", "authorization", "x-amz-date", "amz-sdk-invocation-id", "amz-sdk-request"))
        return Counter((seen.method, seen.target, headers(seen)) for seen in r.server.seen)
    versions, tags = ["--storage-object-versioning=true"], ["--storage-object-tagging-enabled=true", "--storage-object-tagging-tags-a=b"]
    for by, routes in (data.Versioned, ([], [NIC])), (by_sdk(type("Suite", (), {"Run": data.Versioned})), ([],)):
        for route in routes:
            for op, more in (("create", [INTO]), ("read", []), ("stat", []), ("delete", []), ("update", []), ("read", versions), ("delete", versions),
                             ("read", ["--item-data-ranges-fixed=10-19"]), ("update", ["--item-data-ranges-fixed=-5"]), ("read", tags), ("update", tags)):
                if by is not data.Versioned and ("ranges" in " ".join(more) or more == tags):
                    continue
                each = []
                for traced in [], [ON, TIMES]:
                    r = run(on(op, named if more == versions else plain, None, *traced, *more, *route), objects=there, mode=options.Has(versioning="Enabled"), by=by)
                    assert r.code == 0 and r.done()[:2] == (12, 0), (op, more, r.output, r.says())
                    assert (r.steps[0] / TRACE).exists() == (r.steps[0] / TIMING).exists() == bool(traced)
                    each.append((requests(r), r.objects.keys(), r.done()))
                assert each[0] == each[1], (op, more, route, *(list((a - b).items())[:2] for a, b in ((each[0][0], each[1][0]), (each[1][0], each[0][0]))))
                rows = trace(r)
                assert len(rows) == 12 == len(times(r)), rows
                # A name has its version only if the lists of the step have it, too.
                version = dict(row.path.partition("~")[::2] for row in rows)
                right = [version[path] == "old" if i % 2 else version[path] not in ("", "old") or op == "delete" for i, path in enumerate(there)]
                assert version.keys() == there.keys() and (all(right) if more == versions else not any(version.values())), (op, more, route, rows)


@case
def an_object_in_parts_has_rows_for_all_requests(run, work):
    bad = set()

    def damage(kind, n, path, part):
        """One object fails for good, and a part of another one only once."""
        if kind == "PART" and part == 2 and (not bad or path in bad):
            bad.add(path)
            return 503
        if kind == "PART" and n == 9:
            return "no-tag"
    for more, how in ([], {}), ([NIC], {}), ([], {"by": by_sdk(multipart)}):
        bad.clear()
        r = run(multipart.engine("create", 9, ON, *more), **({"by": multipart.Run} | how), **({} if how else {"damage": damage}))
        rows = trace(r)
        if how:
            # The engine divides the objects, whoever sends the requests.
            assert r.code == 0 and count(rows, "node", "op", "status", "size") == {("", "CREATE", "SUCC", size): n for size, n in (("0", 18), ("30720", 27), ("10240", 9))}, rows
            continue
        assert r.code == 0 and [done[:2] for done in r.done()] == [(8, 1)] and len(bad) == 1, (r.code, r.done(), bad, r.output, r.count)
        kinds = [r.count[kind] for kind in ("INIT", "PART", "COMPLETE", "ABORT")]
        assert len(rows) == sum(kinds) and {row.node for row in rows} == {node(r)} and {row.op for row in rows} == {"CREATE"}, (kinds, rows)
        sizes = Counter(row.size for row in rows)
        assert sizes["0"] == 9 + 8 + 1 and sizes["30720"] + sizes["10240"] == r.count["PART"], sizes
        # A part without an ETag is one that the service has not got.
        failed = count([row for row in rows if row.status != "SUCC"], "status", "size")
        assert failed["RESP_FAIL_SVC", "30720"] == 4 and sum(n for (status, _), n in failed.items() if status == "RESP_FAIL_NOT_FOUND") == 1, failed
        # Its start and its end.
        assert sum(row.path in bad and (row.status, row.size) == ("SUCC", "0") for row in rows) == 2, rows
    objects = stored(8, 100000)
    for more in [], [NIC]:
        gone = {sorted(objects)[3]}
        r = run(multipart.read(work, objects, ON, TIMES, *more), objects=objects, by=multipart.Run, damage=lambda kind, n, path, part: 404 if path in gone else None)
        rows = trace(r)
        assert r.code == 0 and r.done() == [(7, 1, 700000)], (r.output, r.done())
        whole, parts = [row for row in rows if not row.node], [row for row in rows if row.node]
        assert count(whole, "status", "size") == {("SUCC", "0"): 7, ("RESP_FAIL_NOT_FOUND", "0"): 1} and {row.path for row in whole} == set(objects), whole
        good = [row for row in parts if row.status == "SUCC"]
        assert Counter(row.size for row in good if row.path not in gone) == {"30720": 21, "7840": 7}, good
        assert {row.path for row in parts if row.status != "SUCC"} == gone and len(times(r)) == 7, parts
        # The first answer says which version the object has.
        there, (out,) = {path: [("new", *versions[0][1:])] for path, versions in objects.items()}, names(work, f"out-{len(more)}")
        r = run(multipart.read(work, there, ON, "--storage-object-versioning=true", f"--item-output-file={out}", *more), objects=there, by=multipart.Run, versioned=True)
        rows = trace(r)
        assert r.code == 0 and count([row for row in rows if not row.node], "path") == {(f"{path}~new",): 1 for path in there}, (r.output, rows)
        assert count([row for row in rows if row.node], "path") == {(f"{path}~new",): 4 for path in there} and {row[0] for row in data.rows(out)} == {f"{path}~new" for path in there}, rows


@case
def each_attempt_has_a_row(run, work):
    objects = stored(30)
    items = listed(work, objects)
    bad = sum(chosen(path) for path in objects)
    for route, (more, how) in ROUTES.items():
        if route == "aws":
            how = {"by": SDK}
        r = run(on("read", items, None, ON, TIMES, *retry(3), *more), objects=objects, mode=first(2), **how)
        assert r.code == 0 and r.done() == (30, 0, 30000), (route, r.output)
        assert count(trace(r), "status", "size") == {("SUCC", "1000"): 30, ("RESP_FAIL_SVC", "0"): 2 * bad}, route
        assert len(trace(r)) == sent(r, "GET") and len(times(r)) == 30, route
    # Operations on the same object, and ranged reads, which repeat themselves.
    r = run(on("read", items, None, ON, TIMES, "--load-op-recycle-mode=true", "--load-op-limit-count=100"), objects=objects)
    assert r.code == 0 and count(trace(r), "status") == {("SUCC",): 100} and len(times(r)) == 100, r.output
    r = run(on("read", items, None, ON, random=2), objects=objects)
    assert r.code == 0 and sum(int(row.size) for row in trace(r)) == r.done()[2] and len(trace(r)) == 30, r.output


@case
def an_answer_can_be_about_something_else(run, work):
    """The status of the answer is a good one, and the row tells it anyway."""
    made, = names(work, "made")
    r = run(create(12, made, ON))
    assert r.code == 0 and count(trace(r), "status", "size") == {("SUCC", "10000"): 12}, r.output
    for path in (bad := sorted(r.objects)[:3]):
        name, body, headers = r.objects[path][0]
        r.objects[path] = [(name, body[:-1] + bytes([body[-1] ^ 1]), headers)]
    for more in [], [NIC]:
        again = run(on("read", made, None, ON, TIMES, *more, verify=True), objects=r.objects)
        rows = trace(again)
        assert again.code == 0 and {row.path for row in rows if row.status == "RESP_FAIL_CORRUPT"} == set(bad) and len(times(again)) == 9, again.output
        assert count(rows, "status", "size") == {("SUCC", "10000"): 9, ("RESP_FAIL_CORRUPT", "0"): 3}, rows
    # Whether the service has copied the object is in the document.
    answers = {3: (copies.REFUSED, "RESP_FAIL_SVC"), 5: (copies.REFUSED.replace(b"InternalError", b"AccessDenied"), "RESP_FAIL_CLIENT"), 7: (404, "RESP_FAIL_NOT_FOUND")}
    there = copies.Has(copies=lambda number, path: answers.get(number, [None])[0])
    r = run(copies.copy(ON), objects=copies.stored(10), mode=there, by=copies.Run)
    rows = trace(r)
    assert r.code == 0 and r.done()[:2] == (7, 3) and count(rows, "status") == {("SUCC",): 7} | {(status,): 1 for _, status in answers.values()}, rows
    assert all(row.path.startswith("/other/new/fixture/") and row.size == str(100 + int(row.path[-8:-4])) for row in rows), rows


@case
def an_answer_can_have_no_usable_version(run, work):
    named = ["--storage-object-versioning=true"]
    # No item list can have the names that this server gives.
    for more in [], [NIC]:
        r = run(multipart.engine("create", 1, ON, TIMES, *named, *more, part="30KB"), versioned=True, by=multipart.Run)
        rows = trace(r)
        assert r.code == 1 and count(rows, "status") == {("SUCC",): 5, ("RESP_FAIL_CLIENT",): 1} and not times(r), (r.output, rows)

    class Twice(integrity.Storage):
        def receive(self):
            data, headers = super().receive()
            return data, [*headers, ("x-amz-version-id", "another")]
    for n, more in enumerate(([], [NIC])):
        r = run(integrity.create(work.with_name(f"{work.name}-{n}"), 1, ON, TIMES, *more), versioned=True, handler=Twice, by=integrity.Run)
        rows = trace(r)
        assert r.code == 1 and "invalid object version" in r.output and [row.status for row in rows] == ["RESP_FAIL_CLIENT"] and not times(r), (r.output, rows)


@case
def an_answer_begins_when_it_comes(run, work):
    class Slow(integrity.Storage):
        """Waits before the data, or within the headers of an answer that breaks off."""

        def do_GET(self):
            self.close_connection = True
            data = b"x" * 1000
            if self.server.mode == "cut":
                self.wfile.write(b"HTTP/1.1 200 OK\r\n")
                time.sleep(0.3)
                self.wfile.write(b"Content-Length: 1000\r\n\r\nx")
                return
            length = b"" if self.server.mode == "unframed" else b"Content-Length: 1000\r\n"
            self.wfile.write(b"HTTP/1.1 200 OK\r\nConnection: close\r\n" + length + b"\r\n")
            time.sleep(0.3)
            self.wfile.write(data)
    items = listed(work, stored(1))
    for more in [], [NIC]:
        for mode in "framed", "unframed", "cut":
            r = run(on("read", items, None, ON, *more), handler=Slow, mode=mode, by=integrity.Run)
            row, = trace(r)
            assert int(row.duration) >= 290_000 and 0 < int(row.latency) < 150_000, (mode, r.output, row)
            assert row.status == ("FAIL_IO" if mode == "cut" else "SUCC") and int(row.data) >= 290_000, (mode, row)


@case
def a_lookup_that_fails_is_no_servers_fault(run, work):
    with endpoints.names(lambda name, n: 3 if n == 2 else endpoints.turns(name, n)) as (server, _):
        r = run(endpoints.engine("create", 3, ON, endpoints.STORE, endpoints.LOOKS, server), by=endpoints.Run)
    nodes = [(row.node, row.status) for row in trace(r)]
    port = r.server.server_port
    assert r.code == 0 and nodes == [(f"127.0.0.2:{port}", "SUCC"), (f"s3.example.com:{port}", "FAIL_IO"), (f"127.0.0.1:{port}", "SUCC")], (r.output, nodes)
    # Nor is a read without a request, because the object is too small.
    small = {"/fixture/a": [("", b"x" * 1000, {})], "/fixture/b": [("", b"x" * 100, {})]}
    with endpoints.names(endpoints.turns) as (server, _):
        r = run(ranges.read(work, small, "500B", ON, endpoints.STORE, endpoints.LOOKS, server, "--storage-driver-limit-concurrency=1"),
                objects=small, storage=ranges.Storage, by=endpoints.Run)
    rows = {row.path: (row.node.partition(":")[0], row.status) for row in trace(r)}
    assert rows["/fixture/a"][0].startswith("127.0.0.") and rows["/fixture/b"] == ("s3.example.com", "RESP_FAIL_CLIENT"), (r.output, rows)


@case
def a_request_without_a_connection_has_no_times(run, work):
    many = ["--load-op-limit-count=3", "--item-data-size=1KB"]
    for more in [], [NIC]:
        for args, op, path, size in ((data.engine("create", *many, INTO, ON, *more), "CREATE", "/fixture/", "0"),
                                     (on("read", listed(work, stored(3)), None, ON, *more), "READ", "/fixture/o", "0"),
                                     (lists.lists(ON, *more, prefix="xyz"), "LIST", "xyz", "")):
            r = run(args, mode="leaves", by=integrity.Run)
            rows = trace(r)
            assert r.code == 1 and rows and count(rows, "op", "status", "size") == {(op, "FAIL_IO", size): len(rows)}, (more, r.output, rows)
            assert all(row.path.startswith(path) and not row.duration for row in rows), (more, rows)


@case
def a_path_can_have_any_sign(run, work):
    args = ["--storage-driver-type=dummy-mock", "--item-output-path=", "--load-op-limit-count=4", ON]
    for prefix, begins in ('"abc', '"abc'), ('a"b"', 'a"b"'), ("a,b", "a"):
        r = run(data.engine("create", *args, f"--item-naming-prefix={prefix}"))
        rows = trace(r)
        assert r.code == 0 and len(rows) == 4 and all(row.path.startswith(begins) for row in rows), (prefix, r.output, rows)


def small_files(pid, limit=30_000):
    resource.prlimit(pid, resource.RLIMIT_FSIZE, (limit, limit))


def no_space(workers, limit=30_000):
    """One of the two workers has no space for its rows. Those of a run before this one can still be there."""
    def writes(pid):
        try:
            return any(integrity.link_of(link).endswith(TRACE) for link in Path(f"/proc/{pid}/fd").iterdir())
        except OSError:
            return False
    until = time.monotonic() + 10
    while len(found := [pid for pid in integrity.descendants(workers.server.pid) if writes(pid)]) != 2:
        assert time.monotonic() < until, found
        time.sleep(0.01)
    small_files(found[-1], limit)


@case
def nothing_hides_that_rows_are_missing(run, work):
    class Refuses(integrity.Storage):
        def do_PUT(self):
            self.receive()
            time.sleep(0.005)
            self.reply(403 if self.server.mode == "refuses" else 200)
    for mode in "", "refuses":
        args = data.engine("create", "--load-op-limit-count=1000", INTO, "--item-data-size=1KB", ON, "--output-metrics-average-persist=false")
        r = run(args, mode=mode, handler=Refuses, by=integrity.Run, stop=lambda server: server.requests > 10,
                act=lambda process: small_files(process.pid))
        errors, counts = (r.steps[0] / "errors.log").read_text(), json.loads((r.steps[0] / "custody.json").read_text())
        assert r.code == 1 and LOST in r.output and LOST in errors and counts["lost_lines"] is True, (mode, r.output, errors, counts)
    # Another reason comes first. The requests take a while, so that both workers are at work when one of them loses its space.
    class Slow(integrity.Storage):
        def do_PUT(self):
            time.sleep(0.005)
            super().do_PUT()

        def do_GET(self):
            time.sleep(0.003)
            super().do_GET()
    args = lambda name, *more: integrity.create(work.with_name(f"{work.name}-made-{name}"), 1000, "--storage-integrity-output-requireExactCount=true", ON,
                                          "--output-metrics-average-persist=false", *more, size="1KB")
    with fleet(work.with_name(f"{work.name}-both"), n=2) as workers:
        for more in [], workers.args:
            r = run(args(len(more), *more), mode="refuse-some", handler=Slow, by=integrity.Run, stop=lambda server: server.requests > 10,
                    act=lambda process: no_space(workers) if more else small_files(process.pid))
            errors = (r.steps[0] / "errors.log").read_text()
            assert r.code == 1 and "expected 1000 created objects, but 667 succeeded; " + LOST in r.output and LOST in errors, (r.output, errors)
        r = run(args("none", *workers.args), mode="refuses", handler=Refuses, by=integrity.Run, stop=lambda server: server.requests > 10,
                act=lambda _: no_space(workers))
        errors, missing = (r.steps[0] / "errors.log").read_text(), "expected 1000 created objects, but 0 succeeded"
        assert r.code == 1 and f"no successful operations; {LOST}; {missing}" in r.output and LOST in errors and missing in errors, (r.output, errors)
    args = on("read", listed(work, stored(3000)), None, ON, TIMES)
    for weak, limit in (False, 30_000), (True, 100_000), (False, 150_000):
        # Either one of the workers has no space for its files, or the controller has none for theirs, or only for each alone.
        with fleet(work.with_name(f"{work.name}-{weak}-{limit}"), n=2) as workers:
            def act(process):
                no_space(workers) if weak else small_files(process.pid, limit)
            r = run([*args, *workers.args], objects=stored(3000), stop=lambda server: server.requests > 100, act=act, handler=Slow, by=integrity.Run)
        errors = (r.steps[0] / "errors.log").read_text()
        if weak or limit > 30_000:
            assert LOST in r.output, (r.output, errors, [(file.name, file.stat().st_size) for file in r.steps[0].iterdir()])
            own, counts = [file.read_text() for file in r.steps[0].glob("errors.node-*.log")], r.custody()
            assert r.code == 1 and LOST in r.output and LOST in errors and sum(LOST in text for text in own) == weak and counts["lost_lines"] is True and counts["accepted"] == 3000, (r.output, errors, own)
            lines = [file.read_bytes().count(b"\n") for file in r.steps[0].glob("op.trace.node-*.csv")]
            assert (min(lines) < 1500) == weak and max(lines) == 1500 and (r.steps[0] / TRACE).stat().st_size <= 200_000, lines
        else:
            assert r.code == 1 and "cannot store the files of a worker in the temporary directory" in r.output, (r.output, errors)
    # A listing without all rows is still a whole one.
    prefix = "dir" * 65
    with fleet(work.with_name(f"{work.name}-list"), n=2) as workers:
        r = run([*lists.lists("--load-op-list-max_keys=1", ON, prefix=prefix, threads=1), *workers.args], objects=lists.named([f"{prefix}{i:04}" for i in range(150)]),
                mode=lists.slow(0.003), by=lists.Run, stop=lambda server: server.count["LIST"] > 8,
                act=lambda _: no_space(workers))
    errors = (r.steps[0] / "errors.log").read_text()
    assert r.code == 1 and LOST in errors and "listing" not in errors + r.output and r.custody()["accepted"] == 300, (r.output, errors)
    # But they do not hide that one is not.
    objects, selection = listing.named([f"d{i}/{j:03}" for i in range(5) for j in range(135)]), listing.selection(work)
    hide = lambda number, query, text: re.sub("<Contents><Key>d3/000</Key>.*?</Contents>", "", text) if query.get("prefix") == "d3/" else text
    with fleet(work.with_name(f"{work.name}-gap"), n=2) as workers:
        for limit in resource.RLIM_INFINITY, 30_000:
            r = run(listing.discover(work, "--load-op-list-max_keys=1", ON, *workers.args), objects=objects, mode=hide, by=listing.Run,
                    stop=lambda server: server.count["LIST"] > 20,
                    act=lambda _: no_space(workers, limit))
            assert r.code == 1 and "the listing of a worker is not whole" in r.output and listing.nothing(selection), (limit, r.output)
            assert (LOST in r.output) == (limit == 30_000) and r.custody()["listing_gap"] is True, (limit, r.output, r.custody())
    # A listing that the script stops is only too short if it selects objects.
    source = """const one = ListLoad.config({load: {step: {id: "list"}, op: {list: {max_keys: 1}}}, item: {type: "path", input: {path: "/fixture"},
        naming: {prefix: "%s"}}}).start();\nexpect(one.await(2000, MILLISECONDS), false);""" % prefix
    with fleet(work.with_name(f"{work.name}-cut"), n=2) as workers:
        r = run(language.script(work, source, "--storage-driver-limit-concurrency=1", ON, *workers.args), objects=lists.named([f"{prefix}{i:04}" for i in range(2000)]),
                mode=lists.slow(0.003), by=lists.Run, stop=lambda server: server.count["LIST"] > 8, act=lambda _: no_space(workers))
        assert r.code == 1 and LOST in r.output and "listing" not in r.output, r.output
        selection = Path(f"{work}-stopped.csv")
        source = """const one = ListLoad.config({load: {step: {id: "list"}, op: {list: {max_keys: 1}}}, storage: {integrity: {mode: "metadata"}},
            item: {type: "path", input: {path: "/fixture"}, output: {file: "%s"}}}).start();\nexpect(one.await(1000, MILLISECONDS), false);""" % selection
        r = run(language.script(work, source, ON, *workers.args), objects=listing.named([f"d{i}/{j:03}" for i in range(5) for j in range(999)]),
                mode=lambda *more: time.sleep(0.003) or more[-1], by=listing.Run)
    logs = [path.read_text() for path in r.steps[0].glob("errors.node-*.log")]
    assert r.code == 1 and "the listing of a worker is not whole" in r.output and listing.nothing(selection), r.output
    assert len(logs) == 2 and all("the scenario stopped a LIST that selects objects before its end" in log for log in logs), logs


@case
def no_workload_gets_at_the_results(run, work):
    listed_ = work.with_name(f"{work.name}-list.csv")
    listed_.write_text(f"{TRACE},0,1,0/0\n")
    args = lambda into, *names: data.engine("create", "--storage-driver-type=fs", "--load-op-limit-count=1", "--load-step-id=linear", "--item-data-size=1B",
                                            *(names or [f"--item-input-file={listed_}"]), f"--item-output-path={into}", ON)
    root = work.with_name(work.name.removesuffix("-files"))
    for n, (into, prefix) in enumerate((("log/linear", ""), ("log", ""), ("./log//linear/below", ""), ("files/../log/linear", ""), ("", "log/linear/a"), ("files", "../log/%{1}"))):
        r = run(args(f"{root}/{n}/{into}", *[f"--item-naming-prefix={prefix}"] * bool(prefix)))
        assert r.work == root / str(n), (r.work, root)
        assert r.code == 2 and "item.output.path cannot be a directory for the results of the steps" in r.output and not r.steps, r.output
    # Files beside that directory are fine.
    r = run(args(root / "6", "--item-naming-prefix=log"))
    assert r.code == 0 and len(trace(r)) == 1 and trace(r)[0].path.startswith(f"{root}/6/log"), r.output
    r = run(args(root / "7/log/../files"))
    assert r.code == 0 and (root / "7/files" / TRACE).read_bytes() and len(trace(r)) == 1, r.output
    # A link can be there before the directory that it leads to.
    for n, (into, prefix) in enumerate((("log/linear", "op.trace.cs"), ("log", "linear/op.trace.cs"), ("below/../log", "")), 8):
        link = work.with_name(f"{work.name}-link-{n}")
        link.symlink_to(root / str(n) / into)
        r = run(args(link, *[f"--item-naming-prefix={prefix}"] * bool(prefix)))
        assert r.work == root / str(n) and r.code == 2 and "item.output.path cannot be a directory for the results of the steps" in r.output, (r.work, r.output)


@case
def every_load_has_its_rows(run, work):
    objects = stored(9)
    items = listed(work, objects)
    pipeline = [load("create", 12), load("read"), load("delete")]
    weights = [weighted("create", 50, 20), weighted("stat", 50, 20, input=file(items)) | {"load": {"op": {"type": "stat", "weight": 50, "recycle": {"mode": True}, "limit": {"count": 20}}}}]
    with fleet(work) as workers:
        for more in [], [NIC], workers.args:
            r = run(stages.script(work, "Pipeline", pipeline, ON, TIMES, *more))
            assert r.code == 0 and count(trace(r), "op", "status") == {(op, "SUCC"): 12 for op in ("CREATE", "READ", "DELETE")}, r.output
            assert len(times(r)) == 36 and {row.node for row in trace(r)} == {node(r)}
            r = run(stages.script(work, "Weighted", weights, ON, TIMES, *more), objects=objects)
            assert r.code == 0 and count(trace(r), "op") == Counter({(op,): n for op, n in r.succeeded()}), (r.output, r.succeeded())
            r = run(mixed.script(work, {"get": 40, "put": 30, "stat": 20, "delete": 10}, {}, "--load-op-limit-count=120", ON, TIMES, *more, pool=items), objects=objects)
            assert r.code == 0, r.output
            rows = trace(r)
            assert count(rows, "op") == Counter({(op,): n for op, n in r.succeeded()}) and len(rows) == len(times(r)) == 120, (r.output, rows[:5])
            assert {row.path for row in rows if row.op in ("READ", "STAT")} <= set(objects) and "" not in {row.path for row in rows}, rows[:5]
            if more == workers.args:
                for name in TRACE, TIMING:
                    parts = [(r.steps[-1] / name.replace(".csv", "").replace(".log", "")).with_name(f"{Path(name).stem}.node-{n:03}{Path(name).suffix}") for n in range(3)]
                    assert "".join(part.read_text() for part in parts) == (r.steps[-1] / name).read_text() and all(part.stat().st_size for part in parts), parts
    # Only the loads that ask for them.
    quiet = load("read") | {"output": {"metrics": {"trace": {"persist": False}}}}
    r = run(stages.script(work, "Pipeline", [pipeline[0], quiet, pipeline[2]], ON))
    assert r.code == 0 and count(trace(r), "op") == {("CREATE",): 12, ("DELETE",): 12}, (r.output, trace(r))


@case
def files_and_mocks_have_rows_too(run, work):
    top, (made,) = work.with_name(f"{work.name}-data"), names(work, "made")
    fs = "--storage-driver-type=fs"
    r = run(create(6, made, ON, TIMES, fs, path=top))
    there = {str(path) for path in top.iterdir()}
    assert r.code == 0 and {row.path for row in trace(r)} == there and count(trace(r), "node", "op", "status", "size") == {("", "CREATE", "SUCC", "10000"): 6}, r.output
    assert len(times(r)) == 6
    gone, other = sorted(there)[:2]
    Path(gone).unlink(), Path(other).write_bytes(b"x" * 10000)
    with fleet(work) as workers:
        for more in [], workers.args:
            r = run(on("read", made, None, ON, fs, *more, verify=True))
            rows = {row.path: row for row in trace(r)}
            assert r.code == 0 and len(rows) == 6 and (rows[gone].status, rows[gone].size, rows[gone].duration) == ("FAIL_IO", "0", ""), (r.output, rows)
            assert (rows[other].status, rows[other].size) == ("RESP_FAIL_CORRUPT", "0") and count(rows.values(), "status")["SUCC", ] == 4, rows
    r = run(on("delete", made, None, ON, fs))
    assert r.code == 0 and count(trace(r), "op", "status", "size") == {("DELETE", "SUCC", "0"): 5, ("DELETE", "FAIL_IO", "0"): 1}, trace(r)
    r = run(create(7, made.with_suffix(".mock"), ON, TIMES, "--storage-driver-type=dummy-mock", path=""))
    # Like its item list, without the bucket that stands for the mock.
    assert r.code == 0 and count(trace(r), "node", "op", "status", "size") == {("", "CREATE", "SUCC", "10000"): 7} and len(times(r)) == 7, r.output
    assert {row.path for row in trace(r)} == {row[0] for row in data.rows(made.with_suffix(".mock"))}, trace(r)
    r = run(on("noop", made, None, ON))
    assert r.code == 0 and count(trace(r), "node", "op", "status", "size") == {("", "NOOP", "SUCC", "0"): 6}, r.output


@case
def a_page_has_a_row(run, work):
    objects = {f"/fixture/{top}/{i:03}": [("", b"x", {})] for top in "ab" for i in range(50)}
    list_ = lambda prefix, *args: lists.lists("--load-op-list-max_keys=10", ON, *args, prefix=prefix)
    by = type("Pages", (data.Told, lists.Run), {})
    with fleet(work) as workers:
        for more in [], [NIC], workers.args:
            r = run(list_("a/", *more), objects=objects, by=by)
            assert r.code == 0 and {row.path[:2] for row in trace(r)} == {"a/"} and count(trace(r), "node", "op", "status", "size") == {(node(r), "LIST", "SUCC", ""): r.pages()}, (r.output, trace(r))
    r = run(list_("b/"), objects=objects, by=by, mode=lambda n, query, text: 403 if query["prefix"] == "b/3" else text)
    assert count(trace(r), "status") == {("SUCC",): r.pages() - 1, ("RESP_FAIL_AUTH",): 1}, (r.output, trace(r))
    # Nobody asks for rows about what comes before the step.
    r = run(engine("read", "--item-input-path=/fixture", ON), objects=objects, by=by)
    assert r.code == 0 and count(trace(r), "op") == {("READ",): 100}, (r.output, trace(r)[:5])


@case
def what_a_stop_cuts_off_has_no_row(run, work):
    made, = names(work, "made")
    for n, more in enumerate(([], [NIC])):
        out = made.with_suffix(f".{n}")
        r = run(create(0, out, ON, TIMES, "--load-step-limit-time=1s", "--load-op-wait-limit=1", *more),
                mode=Faults(lambda method, path, n: 5. if chosen(path, 40) else 0.01))
        good, failed, _ = r.done()
        assert good and not failed and len(trace(r)) == good == len(times(r)) and settings.custody(r)["unresolved"], (r.output, r.done())
    # An answer that does not come in time is a failure, and one that never began has no time.
    r = run(create(8, made, ON, "--storage-net-timeoutMilliSec=500"), mode=Faults(lambda method, path, n: 2. if chosen(path, 2) else None))
    rows = trace(r)
    assert count(rows, "status")["FAIL_IO", ] == r.done()[1] > 0 and all(int(row.duration) > 400_000 for row in rows if row.status != "SUCC"), (r.output, rows)


@case
def memory_of_a_device_counts_like_a_body(run, work):
    made, = names(work, "made")
    device = fake(settings.Run.options)
    r = run([*create(10, made, ON), *ENGINE], device=device)
    assert r.code == 0 and count(trace(r), "node", "op", "status", "size") == {(node(r), "CREATE", "SUCC", "10000"): 10}, (r.output, trace(r))
    # An answer that declines the offer has the data itself.
    for mode in None, "declined":
        again = run([*on("read", made, None, ON), *ENGINE, "--storage-rdma-fallback=true"], device=device, objects=r.objects, mode=mode)
        rows = trace(again)
        assert again.code == 0 and again.done()[:2] == (10, 0) and sum(int(row.size) for row in rows) == 100_000, (again.output, rows)
        assert len(rows) == 10 and {row.op for row in rows} == {"READ"}, rows
    r = run([*on("read", made, None, ON), *ENGINE], device=device, objects=r.objects, mode="declined")
    assert r.code == 1 and count(trace(r), "status", "size") == {("RESP_FAIL_SVC", "0"): 10}, (r.output, trace(r))


@case
def tables_have_rows_without_paths(run, work):
    r = run(tables.step("tableWrite", 3, ON, TIMES), mode=tables.made(), by=tables.Run)
    rows = trace(r)
    assert r.code == 0 and count(rows, "node", "path", "op", "status") == {("", "", "CREATE", "SUCC"): 3} and all(int(row.size) > 1000 for row in rows), (r.output, rows)
    assert len(times(r)) == 3


@case
def a_run_can_ask_for_them(run, work):
    asks = "--engine-override=output.metrics.trace.persist=true"
    r = run(["read", "-b", "fixture", "-n", "15", "--cleanup", "--read-phase-pause-seconds=1", asks])
    # As in v5, a step that only prepares something has none.
    assert r.code == 0 and not (r.steps[0] / TRACE).exists(), (r.output, r.steps)
    assert [count(trace(r, step), "op", "status") for step in (1, 2)] == [{("READ", "SUCC"): 15}, {("DELETE", "SUCC"): r.count["PUT"]}], [count(trace(r, step), "op", "status") for step in (1, 2)]
    r = run(["read", "-b", "fixture", "-n", "15", "--cleanup", "--read-phase-pause-seconds=1"])
    assert r.code == 0 and not any((step / name).exists() for step in r.steps for name in (TRACE, TIMING)), r.output


@case
def a_standalone_delete_has_its_own_files(run, work):
    import deletes
    objects = stored(5)
    items = f"--items-file={listed(work, objects)}"
    r = run(["delete", items, "--engine-override=output.metrics.trace.persist=true"], objects=objects, by=deletes.Run)
    assert r.code == 2 and "needs output.metrics.trace.persist=false. Its delete.requests.csv has each request" in r.output and not r.steps, r.output
    r = run(["delete", items, "--engine-override=output.metrics.timing.persist=true"], objects=objects, by=deletes.Run)
    assert r.code == 0 and "output.metrics.timing.persist has no effect on a standalone DELETE" in (r.steps[-1] / "messages.log").read_text(), r.output
    assert not (r.steps[-1] / TIMING).exists() and (r.steps[-1] / "delete.requests.csv").exists()


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
