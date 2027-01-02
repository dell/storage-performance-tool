"""Steps that find their objects in the storage, steps whose new objects are copies, and names with expressions.

The server lists what it has and makes the copies itself. It checks the
signature of every request, so also what a copy says about its source.
"""

import csv
import fcntl
import os
import re
import shutil
import signal
import threading
import time
from pathlib import Path
from urllib.parse import parse_qs, unquote

import data
import endpoints
import integrity
import listing
import mixed
import multipart
import options
import stages
from aws import by_sdk
from data import names, rows, shared
from integrity import fleet
from rdma_integrity import ENGINE, fake, prepare
from stages import file, load

REFUSED = b"<Error><Code>InternalError</Code><Message>try again</Message></Error>"


class Has(options.Has):
    """What the service says about a page, from its number, its query and its text, and about a copy, from its number
    and its path: a status, or the document of a good answer. It can also have another version for the `origin` of the copies."""

    def __init__(self, there=("fixture", "other"), *args, pages=None, copies=None, origin=None, **settings):
        super().__init__(there, *args, **settings)
        self.pages, self.copies, self.origin = pages, copies, origin

    def __call__(self, number, query, text=None):
        # Other requests have no text.
        return self.pages(number, query, text) if self.pages and text else text


class Storage(data.Parts, options.Storage, listing.Storage):
    def do_GET(self):
        if "list-type=2" not in self.path:
            return options.Storage.do_GET(self)
        self.mark("LIST")
        listing.Storage.do_GET(self)

    def do_PUT(self):
        source = self.headers["x-amz-copy-source"]
        if source is None:
            return super().do_PUT()
        # The SDK has no length for a request without content.
        assert self.headers["Content-Length"] in ("0", None) and self.headers["Range"] is None, self.headers.items()
        # Everything is encoded, except what separates the parts of the path.
        # v5 leaves some signs as they are.
        plain = "" if self.server.sorts else "+=&"
        assert re.fullmatch(rf"/[^/?]+/[A-Za-z0-9/._~%{plain}-]+(\?versionId=[A-Za-z0-9._~%-]+)?", source), source
        place, _, query = source.partition("?")
        version = parse_qs(query).get("versionId", [""])[0]
        server, path = self.server, self.target()[0]
        with server.lock:
            server.count["COPY"] += 1
            number = server.count["COPY"]
            server.log.append(("COPY", path, (unquote(place), version), self.connection.getsockname()[0]))
            found = [entry for entry in server.objects.get(unquote(place), []) if not version or entry[0] == version]
            says = server.mode.copies(number, path) if server.mode.copies else None
            if found and says is None:
                name = server.version.format(f"c{number}") if server.versioned else ""
                server.objects[path] = [*(server.objects.get(path, []) if name else []), (name, found[-1][1], found[-1][2])]
        if not found or isinstance(says, int):
            return self.reply(says or 404, b"<Error><Code>NoSuchKey</Code></Error>")
        named = [("x-amz-version-id", name), ("x-amz-copy-source-version-id", server.mode.origin or found[-1][0])] if says is None and name else []
        self.reply(200, says or b'<?xml version="1.0"?>\n<CopyObjectResult><ETag>"1"</ETag></CopyObjectResult>', named)


class Run(data.Told, options.Run):
    storage = Storage

    def __init__(self, *args, mode=None, **settings):
        super().__init__(*args, mode=Has() if mode is None else mode, **settings)

    def copied(self):
        """The path of each copy and its source."""
        return [(path, source) for kind, path, source, *_ in self.log if kind == "COPY"]


class Chosen(Run):
    """The server has three addresses."""
    service = type("Nodes", (endpoints.Nodes, options.Server), {})


class InParts(data.Told, multipart.Run):
    """It knows uploads, and no copies."""


def launch(*args, by=Run, **settings):
    return by(*args, **settings)


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, *args, path="/fixture", prefix="", threads=4):
    return data.engine(op, f"--item-input-path={path}", *[f"--item-naming-prefix={prefix}"] * bool(prefix), *args, threads=threads)


def copy(*args, into="/other/new", **settings):
    return engine("create", f"--item-output-path={into}", *args, **settings)


def stored(n, prefix="", size=100):
    """These objects have names that say nothing about their data."""
    return {f"/fixture/{prefix}{i:04}.bin": [("", bytes([i % 251]) * (size + i), {})] for i in range(n)}


def held(r, top):
    """What is there after a run, by the name below this path."""
    return {path.removeprefix(top): each[-1][1] for path, each in r.objects.items() if path.startswith(top)}


def made(run, out, n=12, *args, **settings):
    """Objects of SPT, and the list of them."""
    r = run(data.create(n, out, "--item-naming-prefix=obj/", *args), **settings)
    assert r.code == 0 and len(r.objects) == n, r.output
    return r.objects


@case
def a_step_finds_its_objects(run, work):
    out, = names(work, "out")
    objects = stored(30, "a/") | stored(7, "b/")
    size = sum(100 + i for i in range(30))
    for op, count, bytes_ in (("read", "GET", size), ("stat", "HEAD", 0), ("noop", None, 0)):
        out.unlink(missing_ok=True)
        r = run(engine(op, f"--item-output-file={out}", prefix="a/"), objects=objects)
        assert r.code == 0 and r.done() == (30, 0, bytes_) and r.count["LIST"] == 1, (op, r.output, r.done(), r.count)
        assert sorted((name, size) for name, _, size, *_ in rows(out)) == [(path, len(each[0][1])) for path, each in sorted(objects.items())][:30]
        # As in v5, the user learns that nobody knows what these objects have.
        assert ("WARN | " in r.says() and 'bucket fixture, prefix "a/": 30 listed keys are not SPT-generated item ids (first '
                '"a/0000.bin"); the path item input uses them with data offset 0' in r.says()), r.says()
    # The list comes before the step, and its first request before those for the objects.
    assert not list(r.steps[-1].glob("*.csv.*")) and r.log[0][0] == "LIST" or "LIST" in [kind for kind, *_ in r.log][:3], r.log[:5]
    r = run(engine("delete", prefix="/a/"), objects=objects)
    assert r.code == 0 and r.done()[0] == 30 and set(r.objects) == set(stored(7, "b/")), r.output
    # It does not ask for more objects than it needs.
    sizes = []
    pages = lambda number, query, text: sizes.append((int(query["max-keys"]), query.get("continuation-token"))) or text
    r = run(engine("read", "--load-op-limit-count=5"), objects=objects, mode=Has(pages=pages))
    assert r.code == 0 and r.done()[:2] == (5, 0) and sizes == [(5, None)], (r.output, sizes)
    sizes.clear()
    many = {f"/fixture/{i:05}": [("", b"x", {})] for i in range(2300)}
    r = run(engine("read", "--load-op-limit-count=2200", threads=32), objects=many, mode=Has(pages=pages))
    assert r.code == 0 and r.done() == (2200, 0, 2200) and [size for size, _ in sizes] == [1000, 1000, 200], (r.output, sizes)
    # Objects can come again and in another order.
    r = run(engine("read", "--load-op-recycle-mode=true", "--load-op-limit-count=100", prefix="a/"), objects=objects)
    assert r.code == 0 and r.done()[:2] == (100, 0), r.output
    r = run(engine("read", "--load-op-shuffle=true", prefix="a/", threads=1), objects=objects)
    asked = [path for kind, path, *_ in r.log if kind == "GET AT"]
    assert r.code == 0 and r.done()[:2] == (30, 0) and sorted(asked) == sorted(objects)[:30] != asked, (r.output, asked)


@case
def a_read_of_any_object_finds_all_of_them(run, work):
    objects = stored(1200)
    random = ["--load-op-randomItems=true", "--load-op-limit-count=30"]
    directory = work.with_name(f"{work.name}-files")
    directory.mkdir()
    for i in range(300):
        (directory / f"{i:04}").write_bytes(b"x")
    with fleet(work) as workers:
        for more in [], workers.args:
            r = run(engine("read", *random, *more), objects=objects)
            asked = [path for kind, path, *_ in r.log if kind == "GET AT"]
            # Each comes from the first 30 with a chance of 1 in 40.
            assert r.code == 0 and r.done()[:2] == (30, 0) and r.count["LIST"] == 2, (r.output, r.count)
            assert len(asked) == 30 and sum(path in sorted(objects)[:30] for path in asked) < 15, asked
    out, = names(work, "out")
    r = run(engine("read", *random, "--storage-driver-type=fs", f"--item-output-file={out}", path=directory))
    assert r.code == 0 and len(rows(out)) == 30 and len({row[0] for row in rows(out)}) > 20, (r.output, rows(out))


@case
def names_tell_what_the_objects_have(run, work):
    out, = names(work, "out")
    for more in ([], ["--item-naming-type=serial", "--item-naming-radix=16"]):
        out.unlink(missing_ok=True)
        objects = made(run, out, 12, *more)
        r = run(engine("read", "--item-data-verify=true", *more, prefix="obj/"), objects=objects)
        assert r.code == 0 and r.done() == (12, 0, 120_000) and "WARN" not in r.says(), (r.output, r.says())
        # So an update of a listed object can be verified, too.
        after = out.with_suffix(".after")
        after.unlink(missing_ok=True)
        r = run(engine("update", "--item-data-ranges-random=2", f"--item-output-file={after}", *more, prefix="obj/"), objects=objects)
        assert r.code == 0 and r.done()[:2] == (12, 0), r.output
        r = run(data.on("read", after, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (12, 0, 120_000), (r.output, r.says())
    r = run(engine("read", "--item-data-verify=true", prefix="obj/"), objects=objects | stored(1, "obj/"))
    assert r.code == 1 and "is no name that SPT generated" in r.output and not r.count["GET"], (r.output, r.count)


@case
def a_listing_that_fails_ends_the_step(run, work):
    objects = stored(3)
    fails = lambda status, times: Has(pages=lambda number, query, text: status if number <= times else text)
    for status, times, good in ((503, 2, True), (500, 2, True), (429, 1, True), (503, 9, False), (403, 1, False), (404, 1, False)):
        r = run(engine("read"), objects=objects, mode=fails(status, times))
        assert r.count["LIST"] == (times + good if good else 3 if status == 503 else 1), (status, r.count)
        if good:
            assert r.code == 0 and r.done()[:2] == (3, 0), r.output
        else:
            assert r.code == 1 and f"cannot list the bucket fixture: HTTP {status}" in r.output and not r.count["GET"], (r.output, r.count)
    r = run(engine("read"), objects=objects, mode=Has(pages=lambda number, query, text: "<Else/>"))
    assert r.code == 1 and "cannot list the bucket fixture: " in r.output, r.output
    # There is nothing to do for the step, which is a mistake.
    r = run(engine("read", prefix="none"), objects=objects)
    assert r.code == 1 and 'the bucket fixture, prefix "none" has no objects for the step' in r.output, r.output
    for name, versioning, text in (("a,b", None, "has a comma or a line break"), ("a\nb", None, "has a comma or a line break"),
                                   ("a~b", "Enabled", "cannot tell the end of the key")):
        found = objects | {f"/fixture/{name}": [("v0" if versioning else "", b"x", {})]}
        more = [f"--storage-object-versioning={'true' if versioning else 'false'}"]
        r = run(engine("read", *more), objects=found, mode=Has(versioning=versioning))
        assert r.code == 1 and text in r.output and not r.count["GET"], (name, r.output)
    for args, text in (
            (engine("read", path="/fixture/below"), 'names a place in the bucket "fixture", and only a whole bucket can be listed. '
                                                    'Use item.naming.prefix for what the keys start with, such as "below/"'),
            (engine("read", path="/"), "has no bucket to list"),
            (engine("read", path="//fixture"), "has no bucket to list"),
            (copy(path="/fixture//"), "has no bucket to list"),
            (engine("read", "--storage-driver-type=dummy-mock"), "the dummy-mock storage driver has nothing that a listing")):
        r = run(args, objects=objects)
        assert r.code == 2 and text in r.output and not r.count, (r.output, r.count)


@case
def a_stop_also_ends_the_listing(run, work):
    def slow(number, query, text):
        time.sleep(0.3)
        return text
    objects = {f"/fixture/{i:05}": [("", b"x", {})] for i in range(9000)}
    with fleet(work) as workers:
        for more in ([], workers.args):
            r = run(engine("read", *more), objects=objects, mode=Has(pages=slow), stop=lambda server: server.count["LIST"] >= 2)
            assert r.code == 1 and "cancelled" in r.output and r.count["LIST"] < 9 and not r.count["GET"], (r.output, r.count)


@case
def workers_share_what_the_controller_finds(run, work):
    out, = names(work, "out")
    objects = stored(31, "a/")
    with fleet(work) as workers:
        r = run(engine("read", f"--item-output-file={out}", *workers.args, prefix="a/"), objects=objects)
        assert r.code == 0 and r.done() == (31, 0, sum(len(each[0][1]) for each in objects.values())) and r.count["LIST"] == 1, (r.output, r.count)
        assert {row[0] for row in rows(out)} == set(objects) and "31 listed keys are not SPT-generated" in r.says(), r.says()
        # Each worker has to do its part of the operations.
        sizes = []
        pages = lambda number, query, text: sizes.append(int(query["max-keys"])) or text
        r = run(engine("read", "--load-op-limit-count=10", *workers.args), objects=objects, mode=Has(pages=pages))
        assert r.code == 0 and r.done()[:2] == (10, 0) and sizes == [12], (r.output, sizes)
        r = run(engine("read", *workers.args, prefix="none"), objects=objects)
        assert r.code == 1 and "has no objects for the step" in r.output and not r.count["GET"], r.output
        r = run(copy(*workers.args, prefix="a/"), objects=objects)
        assert r.code == 0 and r.done()[:2] == (31, 0) and r.count["COPY"] == 31, (r.output, r.count)
        assert held(r, "/other/new/fixture/") == held(r, "/fixture/"), sorted(r.objects)


@case
def several_loads_can_find_objects(run, work):
    first, second = stored(20, "a/"), stored(10, "b/")
    place = lambda prefix, **more: dict(input={"path": "/fixture"}, naming={"prefix": prefix}, **more)
    args = stages.script(work, "Pipeline", [load("read", **place("a/")), load("delete")])
    weighted = [load("read", **place("a/")), load("stat", **place("b/"))]
    for one in weighted:
        one["load"]["op"]["weight"] = 50
    both = work.with_name(f"{work.name}-both")
    with fleet(work) as workers:
        for more in ([], workers.args):
            r = run(args + more, objects=first | second)
            assert r.code == 0 and r.succeeded() == [("READ", 20), ("DELETE", 20)] and set(r.objects) == set(second), r.output
            r = run(stages.script(both, "Weighted", weighted, *more), objects=first | second)
            assert r.code == 0 and r.succeeded() == [("READ", 20), ("STAT", 10)] and r.count["LIST"] == 2, (r.output, r.count)
            # A mixed step has its pool there. None of its objects comes only once.
            config = {"load": {"op": {"weights": {"get": 60, "stat": 40, "put": 0, "delete": 0}, "limit": {"count": 300}}}, "item": place("a/")}
            path = work.with_name(f"{work.name}-mixed.js")
            path.write_text(f"MixedLoad.config({integrity.json.dumps(config)}).run();\n")
            r = run(["engine", f"--run-scenario={path}", "--run-id=77", "--load-step-id=mixed", *more], objects=first | second)
            assert r.code == 0 and sum(n for _, n in r.succeeded()) == 300 and r.count["LIST"] == 1, (r.output, r.count)
            assert {path for kind, path, *_ in r.log if kind == "GET AT"} <= set(first), (r.log, r.says())
            assert more or "MixedLoad: loaded 20 seed items from /fixture" in r.says(), r.says()
            # Without a read, it needs none of them.
            config["load"]["op"] = {"weights": {"get": 0, "stat": 0, "put": 60, "delete": 40}, "limit": {"count": 30}}
            path.write_text(f"MixedLoad.config({integrity.json.dumps(config)}).run();\n")
            r = run(["engine", f"--run-scenario={path}", "--run-id=77", "--load-step-id=mixed", "--item-output-path=/fixture", *more], objects=first)
            assert r.code == 0 and sum(n for _, n in r.succeeded()) == 30 and not r.count["LIST"] and set(first) <= set(r.objects), (r.output, r.count)
            # Its own ones have other names than those that are there, also if another step named them in the same way.
            config["item"]["naming"] = {"type": "serial", "seed": 0, "step": 1, "shards": 0}
            path.write_text(f"MixedLoad.config({integrity.json.dumps(config)}).run();\n")
            there = {f"/fixture/{n}": [("", b"original", {})] for n in "0123456789abcdefghijklmnopqrstuvwxyz"}
            r = run(["engine", f"--run-scenario={path}", "--run-id=77", "--load-step-id=mixed", "--item-output-path=/fixture", *more], objects=there)
            assert r.code == 0 and there.items() <= r.objects.items(), (r.output, r.objects)


@case
def a_copy_is_made_by_the_storage(run, work):
    out, listed = names(work, "out", "listed")
    strange = "a b+c&d=é%/~x?y#z\u20ac"
    objects = stored(20, "a/") | {f"/fixture/a/{strange}": [("", b"strange", {})]}
    size = sum(len(each[0][1]) for each in objects.values())
    for more in ([], ["--storage-auth-version=2"]):
        out.unlink(missing_ok=True)
        r = run(copy(f"--item-output-file={out}", *more, prefix="a/"), objects=objects)
        assert r.code == 0 and r.done() == (21, 0, size) and r.count["COPY"] == 21 and not r.count["PUT"], (r.output, r.done(), r.count)
        assert r.rows()[0]["OpType"] == "CREATE" and held(r, "/other/new/fixture/") == held(r, "/fixture/"), sorted(r.objects)
        assert {row[0]: row[2] for row in rows(out)} == {path: len(each[-1][1]) for path, each in r.objects.items() if path.startswith("/other")}
    r = run(data.on("read", out), objects=r.objects)
    assert r.code == 0 and r.done() == (21, 0, size), r.output
    # A list names the objects as well. Without a path in front of them, it only has the names of new ones.
    listed.write_text("a/0001.bin,0,101,0/0\n/fixture/a/0002.bin,0,102,0/0\n")
    place = [f"--item-input-file={listed}", "--item-output-path=/other"]
    r = run(engine("create", *place), objects=objects)
    assert r.code == 0 and r.done() == (2, 0, 203) and not r.count["LIST"], (r.output, r.count)
    assert sorted(r.copied()) == [("/other/a/0001.bin", ("/fixture/a/0001.bin", "")),
                                  ("/other/fixture/a/0002.bin", ("/fixture/a/0002.bin", ""))], r.copied()
    r = run(data.engine("create", *place), objects=objects)
    assert r.code == 0 and r.done() == (2, 0, 203) and not r.count["COPY"] and r.count["PUT"] == 2, (r.output, r.count)
    # A copy can be made again and again.
    r = run(copy("--load-op-recycle-mode=true", "--load-op-limit-count=100", prefix="a/0"), objects=objects)
    assert r.code == 0 and r.done()[:2] == (100, 0) and len(held(r, "/other/")) == 20, (r.output, r.done())


@case
def a_copy_has_the_data_of_its_source(run, work):
    made_, changed, out = names(work, "made", "changed", "out")
    objects = made(run, made_)
    r = run(data.on("update", made_, changed, random=3), objects=objects)
    args = [f"--item-input-file={changed}", f"--item-output-file={out}"]
    r = run(copy(*args, into="/other"), objects=r.objects)
    assert r.code == 0 and r.done() == (12, 0, 120_000), r.output
    assert sorted(row[1:] for row in rows(out)) == sorted(row[1:] for row in rows(changed)), rows(out)
    r = run(data.on("read", out, verify=True), objects=r.objects)
    assert r.code == 0 and r.done() == (12, 0, 120_000), (r.output, r.says())
    # So do later loads of a pipeline know it.
    settings = {"input": {"path": "/fixture"}, "naming": {"prefix": "obj/"}, "output": {"path": "/other"}}
    loads = [load("create", **settings), load("read", data={"verify": True}), load("update", data={"ranges": {"random": 2}}),
             load("read", data={"verify": True}), load("delete")]
    with fleet(work) as workers:
        for more in ([], workers.args):
            r = run(stages.script(work, "Pipeline", loads, *more), objects=objects)
            assert r.code == 0 and {n for _, n in r.succeeded()} == {12} and set(r.objects) == set(objects), (r.output, r.says())


@case
def a_copy_has_a_version(run, work):
    out, listed = names(work, "out", "listed")
    each = [("v1.+=", b"first", {}), ("v2.+=", b"the second", {})]
    objects = {f"/fixture/a/{i}": each for i in range(5)}
    there = lambda **more: Has(versioning="Enabled", **more)
    on = "--storage-object-versioning=true"
    r = run(copy(on, f"--item-output-file={out}"), objects=objects, mode=there())
    assert r.code == 0 and r.done() == (5, 0, 50) and {version for _, (_, version) in r.copied()} == {""}, (r.output, r.copied())
    found = {path: versions[-1][0] for path, versions in r.objects.items() if path.startswith("/other")}
    assert len(found) == 5 and {row[0] for row in rows(out)} == {f"{path}~{version}" for path, version in found.items()}, (rows(out), found)
    # A list can name another one than the latest.
    listed.write_text("".join(f"/fixture/a/{i}~v1.+=,0,5,0/0\n" for i in range(5)))
    for by in (Run, by_sdk(Here)):
        out.unlink()
        r = run(copy(on, f"--item-input-file={listed}", f"--item-output-file={out}"), objects=objects, mode=there(), by=by)
        assert r.code == 0 and r.done() == (5, 0, 25) and {version for _, (_, version) in r.copied()} == {"v1.+="}, (r.output, r.copied())
        assert set(held(r, "/other/").values()) == {b"first"}, r.objects
        # Each of these is a new version.
        r = run(copy(on, "--load-op-recycle-mode=true", "--load-op-limit-count=40"), objects=objects, mode=there(), by=by)
        assert r.code == 0 and r.done()[:2] == (40, 0) and r.count["COPY"] == 40, (r.output, r.says())
        assert sum(len(each) for path, each in r.objects.items() if path.startswith("/other")) == 40, r.objects
        # An old version can be the latest one again.
        r = run(copy(on, f"--item-input-file={listed}", into="/"), objects=objects, mode=there(), by=by)
        assert r.code == 0 and r.done() == (5, 0, 25) and {each[-1][1] for each in r.objects.values()} == {b"first"}, (r.output, r.objects)
        r = run(copy(on, f"--item-input-file={listed}"), objects=objects, mode=there(origin="v2.+="), by=by)
        assert r.code == 1 and r.done()[:2] == (0, 5) and "another version of the object than the request" in r.says(), (r.output, r.says())


@case
def nothing_is_copied_onto_itself(run, work):
    listed, = names(work, "listed")
    objects = stored(3)
    for into, second in (("/fixture", "0001.bin"), ("/fixture/", "0001.bin"), ("/", "/fixture/0001.bin")):
        listed.write_text(f"/fixture/0000.bin,0,100,0/0\n{second},0,101,0/0\n")
        for more, by in (([], Run), (["--storage-net-interfaces=lo"], Run), ([], by_sdk(Here))):
            r = run(copy(f"--item-input-file={listed}", *more, into=into), objects=objects, by=by)
            assert r.code == 1 and r.done() == (0, 2, 0) and not r.count["COPY"] and r.objects == objects, (into, more, r.output, r.count)
            assert "the copy would have the same name as its source" in r.says(), r.says()


@case
def a_manifest_says_which_versions_to_copy(run, work):
    r = run(integrity.create(work, 5), mode=Has(versioning="Enabled"))
    assert r.code == 0 and all(version for (version, *_), in r.objects.values()), (r.output, r.objects)
    for on in "false", "true":
        # Its sizes are those of these versions.
        objects = {path: [*versions, ("newer", b"something else", {})] for path, versions in r.objects.items()}
        again = run(copy(f"--item-input-file={work}.csv", f"--storage-object-versioning={on}", into="/other"), objects=objects, mode=Has(versioning="Enabled"))
        copied = {path: version for _, (path, version) in again.copied()}
        assert again.code == 0 and again.done() == (5, 0, sum(len(each[0][1]) for each in r.objects.values())), again.output
        assert copied == {path: versions[0][0] for path, versions in r.objects.items()}, copied


@case
def no_copy_takes_the_place_of_another_object(run, work):
    listed, = names(work, "listed")
    at = lambda *each: {f"/{path}": [("", data, {})] for path, data in each}
    nested = at(("fixture/a", b"abc"), ("fixture/sub/a", b"XYZ"))
    versions = {"/fixture/k": [("v1", b"old", {}), ("v2", b"newest", {})]}
    head, rows_ = "bucket,key,size,version_id\n", "a,0,3,0/0\nsub/a,1,3,0/0\n"
    both = head + "fixture,k,3,v1\nfixture,k,6,v2\n"
    name, source = "different sources whose copies would have the same name", "would replace another one that the step copies too"
    with fleet(work, n=2) as workers:
        for by in (Run, by_sdk(Here)):
            for more in ([], workers.args):
                for objects, text, into, reason in (
                        (nested, rows_, "/fixture/sub", source), (versions, both, "/other", name),
                        (at(("fixture/k", b"old"), ("other/k", b"new")), head + "fixture,k,3,\nother,k,3,\n", "/other/new", name)):
                    listed.write_text(text)
                    r = run(copy(f"--item-input-file={listed}", *more, into=into), objects=objects, by=by)
                    assert r.code == 1 and reason in r.output and not r.count["COPY"] and r.objects == objects, (r.output, r.count)
    # Not every bucket keeps versions, whatever the step wants. Without them, an object is replaced.
    null = {"/fixture/a": [("", b"abc", {})], "/fixture/sub/a": [("null", b"XYZXYZ", {})]}
    for versioning, text, objects, into, reason in (
            ("true", both, versions, "/other", name), ("true", both, versions, "/fixture/sub", name),
            ("false", head + "fixture,a,3,\nfixture,sub/a,6,null\n", null, "/fixture/sub", source)):
        listed.write_text(text)
        r = run(copy(f"--item-input-file={listed}", f"--storage-object-versioning={versioning}", into=into), objects=objects, mode=Has(versioning="Enabled"))
        assert r.code == 1 and reason in r.output and not r.count["COPY"] and r.objects == objects, (r.output, r.objects)
    # Copies of an earlier run are not copied, but replaced.
    objects = at(("fixture/a", b"new"), ("fixture/c/fixture/a", b"old"))
    listed.write_text("/fixture/a,0,3,0/0\n/fixture/c/fixture/a,1,3,0/0\n")
    r = run(copy(f"--item-input-file={listed}", into="/fixture/c"), objects=objects)
    assert r.code == 0 and r.done() == (1, 1, 3) and held(r, "/fixture/c/") == {"fixture/a": b"new"}, (r.output, r.objects)


class Here:
    """This suite for `by_sdk`."""
    Run = Run


@case
def a_good_status_is_not_enough_for_a_copy(run, work):
    objects = stored(6)
    answers = {1: REFUSED, 2: b"  \n \r\n" * 900 + b'<?xml version="1.0"?>\n' + REFUSED, 3: 500, 4: 404}
    for threads in (1, 4):
        r = run(copy(threads=threads), objects=objects, mode=Has(copies=lambda number, path: answers.get(number)))
        assert r.code == 0 and r.done()[:2] == (2, 4) and len(held(r, "/other/")) == 2, (r.output, r.done())
    r = run(copy(threads=1), objects=objects, mode=Has(copies=lambda number, path: REFUSED))
    assert r.code == 1 and r.done() == (0, 6, 0), r.output
    assert "the target did not copy the object, although its status said so" in r.says() + r.output, r.says()
    # An object that is gone by then.
    more = lambda number, query, text: text.replace("<IsTruncated>", "<Contents><Key>z</Key><Size>5</Size></Contents><IsTruncated>")
    r = run(copy(), objects=objects, mode=Has(pages=more))
    assert r.code == 0 and r.done()[:2] == (6, 1) and "404" in r.says(), (r.output, r.says())


@case
def other_routes_find_and_copy_too(run, work):
    objects = stored(24, "a/")
    bound = ["--storage-net-interfaces=lo"]
    device, sdk = fake(Run.options), by_sdk(Here)
    chosen = [endpoints.ALL, endpoints.TURNS]
    with fleet(work, more=shared(device)) as workers:
        for args, settings in ((bound, {}), (bound + workers.args, {}), (chosen, {"by": Chosen}), (ENGINE, {"device": device}),
                               ([*ENGINE, *workers.args], {"device": device}), ([], {"by": sdk}), (workers.args, {"by": sdk})):
            r = run(copy(*args, prefix="a/"), objects=objects, **settings)
            assert r.code == 0 and r.done()[:2] == (24, 0) and (r.count["COPY"], r.count["LIST"]) == (24, 1), (args, r.output, r.says(), r.count)
            assert held(r, "/other/new/fixture/") == held(r, "/fixture/"), args
            again = run(copy(*args, "--load-op-retry=true", prefix="a/"), objects=objects, mode=Has(copies=lambda number, path: 503 if number % 4 == 1 else None), **settings)
            assert again.code == 0 and again.done()[:2] == (24, 0) and again.count["COPY"] > 24, (args, again.output, again.says(), again.count)
            assert len({address for kind, _, _, address in (entry for entry in r.log if entry[0] == "COPY")}) == (3 if args == chosen else 1), args
            r = run(engine("read", *args, prefix="a/"), objects=objects, **settings)
            assert r.code == 0 and r.done()[:2] == (24, 0) and r.count["LIST"] == 1, (args, r.output, r.says())


@case
def what_is_no_copy_is_refused(run, work):
    listed, = names(work, "listed")
    listed.write_text("/fixture/a,0,1000,0/0\n")
    objects = stored(3)
    needs = "item.input.path makes the new objects copies, which needs "
    for args, code, text in (
            (copy("--storage-checksum-enabled=true"), 2, needs + "storage.checksum.enabled=false"),
            (copy("--storage-integrity-mode=metadata", "--storage-integrity-algorithm=sha256"), 2, needs + "storage.integrity.mode=none"),
            (copy("--load-op-recycle-mode=true", "--load-op-recycle-content-update=true"), 2, "load.op.recycle.content.update"),
            (copy("--item-data-ranges-threshold=10", f"--item-input-file={listed}"), 2, "SPT copies each object with one request"),
            (copy("--storage-targetBucket-count=2"), 2, "cannot be combined with item.input.path in a CREATE step"),
            (copy(into="/fixture/"), 2, 'The copy output path "/fixture/" is the item input path "/fixture": every object would be copied onto itself'),
            (copy(into=""), 2, "need a bucket in item.output.path")):
        r = run(args, objects=objects)
        assert r.code == code and text in r.output and not r.count["COPY"], (args, r.code, r.output)
    # Some of what is there already would be copied onto itself.
    r = run(copy(into="/fixture/copies"), objects=objects)
    assert r.code == 0 and r.done()[:2] == (3, 0), r.output
    assert 'WARN | ' in r.says() and 'the copy output path "/fixture/copies" lies under the item input path "/fixture": the listing also returns keys' in r.says()
    # Smaller ones do not reach the threshold.
    r = run(copy("--item-data-ranges-threshold=1MB"), objects=objects)
    assert r.code == 0 and r.done()[:2] == (3, 0), r.output
    r = run(copy(f"--item-input-file={listed}", "--storage-driver-type=dummy-mock"))
    assert r.code == 0 and r.done() == (1, 0, 1000) and not r.count, r.output


@case
def files_are_found_and_copied(run, work):
    top, to, (out, after) = work.with_name(f"{work.name}-data"), work.with_name(f"{work.name}-copies"), names(work, "out", "after")
    fs = lambda args: [*args, "--storage-driver-type=fs"]
    r = run(fs(data.create(10, out, "--item-naming-prefix=obj", path=top)))
    assert r.code == 0, r.output
    (top / "below").mkdir(), (top / "below/obj").write_bytes(b"x"), (top / "other").write_bytes(b"abc")
    (top / "link").symlink_to(top / "other"), (top / "obj-gone").symlink_to(top / "none")
    with fleet(work) as workers:
        for more in ([], workers.args):
            r = run(fs(engine("read", "--item-data-verify=true", *more, path=f"{top}/", prefix="obj")))
            assert r.code == 0 and r.done() == (10, 0, 100_000), (r.output, r.says())
            assert "skipped entries that are not regular files, such as subdirectories: 1." in r.says(), r.says()
            # Any word is a number, unless it is too long.
            r = run(fs(engine("read", *more, path=top)))
            assert r.code == 0 and r.done() == (12, 0, 100_006) and "10 listed keys are not SPT-generated" in r.says(), (r.output, r.says())
            after.unlink(missing_ok=True)
            r = run(fs(copy(f"--item-output-file={after}", *more, path=top, prefix="obj", into=to)))
            assert r.code == 0 and r.done() == (10, 0, 100_000) and len(rows(after)) == 10, (r.output, r.says())
            assert all(Path(name).read_bytes() == (top / Path(name).name).read_bytes() for name, *_ in rows(after)), rows(after)
            r = run(fs(data.on("read", after, None, *more, verify=True)))
            assert r.code == 0 and r.done() == (10, 0, 100_000), (r.output, r.says())
            # However many slashes the path has.
            for args in ([], [f"--item-input-file={out}"]):
                r = run(fs(copy(*more, *args, path=f"/{work.parent}//{top.name}/", prefix="obj", into=f"{to}//more")))
                assert r.code == 0 and r.done() == (10, 0, 100_000), (r.output, r.says())
    # This one only matters if it is one of the chosen files.
    odd = os.fsdecode(os.fsencode(top) + b"/other-\xff")
    Path(odd).write_bytes(b"x")
    r = run(fs(engine("read", path=top, prefix="obj")))
    assert r.code == 0 and r.done()[:2] == (10, 0), r.output
    r = run(fs(engine("read", path=top)))
    assert r.code == 1 and "is a name that no item list can have" in r.output, r.output
    os.unlink(odd)
    for into in (top, top.parent):
        r = run(fs(copy(path=top, into=into)))
        assert r.code == 2 and "or one of its parent directories: each copy would write over its own source file" in r.output, r.output
    out.write_text(f"{top}/other,0,3,0/0\n{top}/below/obj,0,9,0/0\n")
    r = run(fs(copy(f"--item-input-file={out}", path=top, into=top)))
    assert r.code == 1 and r.done() == (0, 2, 0) and (top / "other").read_bytes() == b"abc", (r.output, r.says())
    # Other texts for the same directory.
    for into in (f"{top}//", f"/{top}/", f"{work.parent}//{top.name}", f"{top}/.", f"{work.parent}/./{top.name}"):
        r = run(fs(copy(path=top, into=into)))
        assert r.code == 2 and "or one of its parent directories: each copy" in r.output, r.output
        r = run(fs(copy(f"--item-input-file={out}", path=top, into=into)))
        assert r.code == 1 and r.done() == (0, 2, 0) and not [*top.glob("**/other/**/other")], (r.output, r.says())
    # This one is the directory as soon as another one exists.
    out.write_text("other,0,3,0/0\n")
    r = run(fs(copy(f"--item-input-file={out}", path=top, into=f"{top}/absent/..")))
    assert r.code == 1 and (top / "other").read_bytes() == b"abc" and "as it has the same place" in r.says(), (r.output, r.says())
    (top / "absent").rmdir()
    # Nor can one file take the place of another.
    (top / "below/other").write_bytes(b"XYZ")
    out.write_text("other,0,3,0/0\nbelow/other,1,3,0/0\n")
    r = run(fs(copy(f"--item-input-file={out}", path=top, into=f"{top}/./below")))
    assert r.code == 1 and "would replace another one that the step copies too" in r.output and (top / "below/other").read_bytes() == b"XYZ", r.output
    (top / "below/other").unlink()
    # These are two sizes of one file.
    out.write_text("other,0,3,0/0\nother,0,2,0/0\n")
    r = run(fs(copy(f"--item-input-file={out}", path=top, into=to)))
    assert r.code == 1 and "different sources whose copies would have the same name" in r.output, r.output
    # Files have no versions.
    for version, code in ("", 0), ("v1", 2):
        out.write_text(f"bucket,key,size,version_id\n{top.parts[1]},{'/'.join(top.parts[2:])}/other,3,{version}\n")
        for args in (copy(f"--item-input-file={out}", path=top, into=to), data.on("read", out, None)):
            r = run(fs(args))
            assert r.code == code and ("the fs storage driver has no versions of objects" in r.output) == bool(version), (args, r.output)
    r = run(fs(engine("read", path=f"{top}/none")))
    assert r.code == 1 and f"cannot list the directory {top}/none: " in r.output, r.output
    r = run(fs(engine("delete", path=top, prefix="obj")))
    assert r.code == 0 and {p.name for p in top.iterdir()} == {"below", "other", "link", "obj-gone"}, r.output


@case
def a_late_copy_empties_no_file(run, work):
    source, target, (listed, ) = work.with_name(f"{work.name}-source"), work.with_name(f"{work.name}-target"), names(work, "listed")
    source.mkdir(), target.mkdir()
    (source / "a").write_bytes(b"abc"), (target / "a").write_bytes(b"still here")
    for size in 3, 0:
        listed.write_text(f"a,0,{size},0/0\n")
        # Whoever wants to write the file waits until the lease is over.
        with (target / "a").open("rb") as held:
            fcntl.fcntl(held, fcntl.F_SETSIG, signal.SIGURG)
            fcntl.fcntl(held, fcntl.F_SETLEASE, fcntl.F_RDLCK)
            timer = threading.Timer(3, fcntl.fcntl, (held, fcntl.F_SETLEASE, fcntl.F_UNLCK))
            timer.start()
            r = run(copy(f"--item-input-file={listed}", "--storage-driver-type=fs", "--load-step-limit-time=1s", "--load-op-wait-limit=1",
                         path=source, into=target))
            timer.join()
        assert r.code == 1 and (target / "a").read_bytes() == b"still here", (r.output, r.says())


@case
def a_load_that_is_over_empties_no_file(run, work):
    source, target, *lists = [work.with_name(f"{work.name}-{name}") for name in ("source", "target", "first", "second")]
    source.mkdir(), target.mkdir()
    loads, leases = [], []
    for name, listed, wait in zip("ab", lists, (1, 8)):
        (source / name).write_bytes(b"abc"), (target / name).write_bytes(b"still here")
        listed.write_text(f"{name},0,3,0/0\n")
        loads.append(stages.weighted("create", 50, input={**file(listed), "path": str(source)}, output={"path": str(target)}))
        loads[-1]["load"]["op"]["wait"] = {"limit": wait}
    # The first one gives up long before the second one has to, whose file is free soon enough.
    with (target / "a").open("rb") as a, (target / "b").open("rb") as b:
        for held, seconds in (a, 3.5), (b, 5):
            fcntl.fcntl(held, fcntl.F_SETSIG, signal.SIGURG)
            fcntl.fcntl(held, fcntl.F_SETLEASE, fcntl.F_RDLCK)
            leases.append(threading.Timer(seconds, fcntl.fcntl, (held, fcntl.F_SETLEASE, fcntl.F_UNLCK)))
            leases[-1].start()
        r = run(stages.script(work, "Weighted", loads, "--storage-driver-type=fs", limits={"time": "1s"}))
        for timer in leases:
            timer.join()
    there = {path.name: path.read_bytes() for path in target.iterdir()}
    assert r.code == 1 and there == {"a": b"still here", "b": b"abc"}, (there, r.output, r.says())


@case
def a_pipeline_can_copy_objects_and_go_on(run, work):
    listed, out = names(work, "listed", "out")
    source, target = work.with_name(f"{work.name}-source"), work.with_name(f"{work.name}-target")
    r = run(data.engine("create", "--load-op-limit-count=2", "--item-data-size=10000B", "--storage-driver-type=fs", f"--item-output-path={source}", f"--item-output-file={listed}"))
    assert r.code == 0, r.output
    first, second = listed.read_text().splitlines(True)
    update = load("update")
    update["item"] = {"data": {"ranges": {"random": 2}}, "output": file(out)}
    with fleet(work, n=2) as workers:
        for more in ([], workers.args):
            # Two changes of one copy would leave nobody who knows what it has.
            for rows_, good in (first + second, True), (first * 5, False):
                listed.write_text(rows_)
                out.unlink(missing_ok=True)
                loads = [load("create", input={**file(listed), "path": str(source)}, output={"path": str(target)}), update]
                r = run(stages.script(work, "Pipeline", loads, "--storage-driver-type=fs", *more))
                assert (r.code == 0) == good == ("has an object in several rows" not in r.output), r.output
                assert good or not out.exists(), out.read_text()
            listed.write_text(first + second)
            out.unlink(missing_ok=True)
            loads = [load("create", input={**file(listed), "path": str(source)}, output={"path": str(target)}), update]
            r = run(stages.script(work, "Pipeline", loads, "--storage-driver-type=fs", *more))
            assert r.code == 0 and run(data.on("read", out, None, "--storage-driver-type=fs", *more, verify=True)).done() == (2, 0, 20_000), r.output
    # New objects have no version of their sources.
    listed.write_text("bucket,key,size,version_id\nfixture,a,3,v1\n")
    out.unlink()
    read = load("read", output=file(out))
    read["storage"] = {"object": {"tagging": {"enabled": True}}}
    loads = [load("create", input={**file(listed), "path": "/fixture"}, output={"path": "/other"}), read]
    r = run(stages.script(work, "Pipeline", loads), objects={"/fixture/a": [("v1", b"abc", {}), ("v2", b"newest", {})]})
    assert r.code == 0 and [row[0] for row in rows(out)] == ["/other/a"], (r.output, r.says())


@case
def files_of_a_mixed_step_have_no_versions(run, work):
    listed, = names(work, "listed")
    top, to = work.with_name(f"{work.name}-data"), work.with_name(f"{work.name}-new")
    top.mkdir()
    for name in "ab":
        (top / name).write_bytes(b"newest")
    with fleet(work, n=2) as workers:
        for more in ([], workers.args):
            for weights, place in ({"put": 50, "delete": 50}, "deletes"), ({"put": 50, "get": 50}, "pool"):
                for version, good in ("old", False), ("", True):
                    listed.write_text("bucket,key,size,version_id\n" + "".join(f"{top.parts[1]},{'/'.join(top.parts[2:])}/{name},6,{version}\n" for name in "ab"))
                    r = run(mixed.script(work, weights, {}, "--load-op-limit-count=40", "--storage-driver-type=fs", *more, output=str(to), **{place: listed}))
                    assert (r.code == 0) == good == ("the fs storage driver has no versions of objects" not in r.output), (weights, r.output)
                    assert good or sorted(top.iterdir()) == [top / "a", top / "b"] and not to.exists(), (weights, r.output)
                    shutil.rmtree(to, ignore_errors=True)
                    for name in "ab":
                        (top / name).write_bytes(b"newest")


NUMBER = "${this.last() + 1}%{0}"


def numbered(n, out=None, *args, path="/fixture/${path:random(16, 2)}", prefix=NUMBER + "-", **settings):
    """New objects in random directories, whose names start with a number."""
    return data.engine("create", f"--load-op-limit-count={n}", f"--item-output-path={path}", f"--item-naming-prefix={prefix}",
                       *[f"--item-output-file={out}"] * bool(out), "--item-data-size=10000B", *args, **settings)


def places(r, root="/fixture/"):
    """The numbers in the names of the objects, each of which is in one or two directories."""
    names_ = [re.fullmatch(re.escape(root) + r"([0-9a-f]/){1,2}(\d+)-[0-9a-z]+(~.*)?", path) for path in r.objects]
    assert all(names_), sorted(r.objects)[:5]
    return sorted(int(name.group(2)) for name in names_)


@case
def each_new_object_has_its_own_values(run, work):
    out, = names(work, "out")
    parts = ["--item-data-ranges-threshold=4KB"]
    device, sdk = fake(Run.options), by_sdk(Here)
    for more, settings in (([], {}), (["--item-data-dedupable=false"], {}), (parts, {"by": InParts}), (["--storage-net-interfaces=lo"], {}),
                           ([*parts, "--storage-object-versioning=true"], {"by": InParts}),
                           (ENGINE, {"device": device}), ([endpoints.ALL, endpoints.TURNS], {"by": Chosen}), ([], {"by": sdk})):
        out.unlink(missing_ok=True)
        r = run(numbered(40, out, *more), **settings)
        assert r.code == 0 and r.done() == (40, 0, 400_000), (more, r.output, r.says())
        # This server takes the versioning of a bucket for an object.
        r.objects.pop("/fixture", None)
        assert places(r) == list(range(1, 41)) and {row[0] for row in rows(out)} == set(r.objects), (more, sorted(r.objects))
        assert len({path.split("/")[2] for path in r.objects}) > 5, sorted(r.objects)
        r = run(data.on("read", out, None, *[text for text in more if "dedup" in text or "versioning" in text], verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (40, 0, 400_000), (more, r.output, r.says())
    # Only the buckets are known before.
    r = run(numbered(5, path="/new/#{date:formatNowIso8601()}"), mode=Has([]))
    assert r.code == 0 and r.server.mode.there == {"new"} and len(r.objects) == 5, (r.output, r.server.mode.there)
    assert all(re.match(r"/new/20\d\d-\d\d-\d\dT[0-9:]{8},\d{3}/\d-", path) for path in r.objects), r.objects.keys()
    r = run(numbered(5, path="/", prefix="/fixture/" + NUMBER + "/"))
    assert r.code == 0 and {path.split("/")[2] for path in r.objects} == set("12345"), (r.output, r.objects.keys())


@case
def a_list_cannot_have_every_value(run, work):
    out, = names(work, "out")
    path = "/fixture/#{date:formatNowIso8601()}"
    chain = [load("create", 5, output={"path": path}), load("noop"), load("read", output=file(out))]
    with fleet(work) as workers:
        for more in ([], workers.args):
            for args in numbered(5, out, *more, path=path), stages.script(work, "Pipeline", chain, *more):
                out.unlink(missing_ok=True)
                r = run(args)
                says = r.output + "".join(log.read_text() for log in r.steps[-1].glob("errors*.log"))
                assert r.code == 1 and "a comma or a line break, which no item list can have" in says and not r.count["PUT"], (says, r.count)
    r = run(integrity.create(work, 20, f"--item-naming-prefix={path[9:]}/"))
    assert r.code == 0 and sorted(f"/{row[0]}/{row[1]}" for row in integrity.committed(Path(f"{work}.csv"), "create")) == sorted(r.objects), r.output


@case
def some_expressions_have_one_value_for_all(run, work):
    settings = {"S3_BUCKET": "fixture"}
    there = lambda: Has(["bucket-1", "fixture"])
    with fleet(work, n=3) as workers:
        for more in ([], workers.args):
            for path, prefix, bucket in (("/bucket-%{1}/${path:random(16, 2)}", "${this.last() + 1}%{0}-", "bucket-1"),
                                         ("/%{env:get('S3_BUCKET')}/#{path:random(16, 2)}", "a%{2}", "fixture"),
                                         ("", "/bucket-%{1}/${this.last() + 1}%{0}-", "bucket-1")):
                r = run(numbered(6, None, "--storage-targetBucket-provision=false", *more, path=path, prefix=prefix), mode=there(), env=settings)
                assert r.code == 0 and {name.split("/")[1] for name in r.objects} == {bucket} and len(r.objects) == 6, (r.output, r.objects.keys())
                assert r.server.mode.there == {"bucket-1", "fixture"}, r.server.mode.there
            r = run(numbered(9, None, *more, path="/fixture/%{rnd.nextInt(1000000)}/${this.last() + 1}%{0}", prefix="%{rnd.nextInt(1000000)}-${rnd.nextInt(9)}"))
            assert r.code == 0 and len(r.objects) == 9, r.output
            for part in (lambda path: path.split("/")[2], lambda path: path.split("/")[-1].split("-")[0]):
                assert len({part(path) for path in r.objects}) == 1, r.objects.keys()
    # What it gives is a plain text.
    r = run(numbered(5, path="/fixture/%{env:get('S3_REGION')}/${rnd.nextInt(5)}"), env={"S3_REGION": "${nothing()}"})
    assert r.code == 2 and "a configuration expression gives another one in item-output-path" in r.output and not r.count["PUT"], r.output
    for path in ("/fixture/%{'$'}{this.last()+1}-${1}", "/fixture/%{env:get('S3_REGION')}"):
        r = run(numbered(5, path=path, prefix="x"), env={"S3_REGION": "${this.last()+1}"})
        assert r.code == 2 and "a configuration expression gives another one in item-output-path" in r.output and not r.count["PUT"], r.output
    for path in "${this.last()}%{env:get('S3_REGION')}", "${env:get('S3_REGION')}":
        r = run(numbered(5, prefix=path), env={"S3_REGION": "${1}"})
        assert r.code == 2 and "a configuration expression gives another one in item.naming.prefix" in r.output and not r.count["PUT"], r.output


@case
def a_changed_object_has_a_name_of_its_own(run, work):
    out, = names(work, "out")
    def made(prefix, *more):
        # With this prefix, the first and the last one could both be 111.
        naming = {"type": "serial", "seed": 0, "step": 1, "radix": 10, "prefix": "${this.last() - 1}%{12}" + prefix}
        loads = [load("create", 11, output={"path": "/fixture"}, naming=naming), load("update", output=file(out))]
        return run(stages.script(work, "Pipeline", loads, "--storage-driver-limit-concurrency=1", *more))
    with fleet(work) as workers:
        for more in [], workers.args:
            r = made("", *more)
            assert r.code == 1 and "item.naming.prefix ends with an expression that changes, so several objects could get the same name" in r.output and not r.count["PUT"], r.output
    r = made("-")
    assert r.code == 0 and len(r.objects) == 11 == len({row[0] for row in rows(out)}), (r.output, rows(out))
    r = run(data.on("read", out, None, verify=True), objects=r.objects)
    assert r.code == 0 and r.done()[:2] == (11, 0), (r.output, r.says())


@case
def later_loads_know_the_names(run, work):
    settings = {"output": {"path": "/fixture/${path:random(16, 2)}"}, "naming": {"prefix": NUMBER + "-"}}
    loads = [load("create", 30, **settings), load("read", data={"verify": True}), load("update", data={"ranges": {"random": 2}}),
             load("read", data={"verify": True}), load("delete")]
    again = [loads[0], stages.repeated("read", 100)]
    # One answer of five is a failure, after which nobody knows the name any more.
    class Flaky(Storage):
        def do_PUT(self):
            with self.server.lock:
                self.server.count["tries"] += 1
                fails = self.server.count["tries"] % 5 == 0 and self.headers["Range"] is None
            if not fails:
                return super().do_PUT()
            self.receive()
            self.reply(500)
    with fleet(work) as workers:
        for more in ([], workers.args):
            r = run(stages.script(work, "Pipeline", loads, *more))
            assert r.code == 0 and {n for _, n in r.succeeded()} == {30} and not r.objects, (r.output, r.says())
            r = run(stages.script(work, "Pipeline", loads[:2], *more))
            # Each worker counts for itself.
            assert r.code == 0 and places(r) == sorted([*range(1, 11)] * 3 if more else range(1, 31)), (r.output, sorted(r.objects))
            r = run(stages.script(work, "Pipeline", again, *more))
            assert r.code == 0 and r.succeeded() == [("CREATE", 30), ("READ", 100)], (r.output, r.says())
            r = run(stages.script(work, "Pipeline", [loads[0], loads[1]], *more), storage=Flaky)
            assert r.code == 0 and r.succeeded() == [("CREATE", 24), ("READ", 24)], (r.output, r.says())


@case
def files_and_mocks_have_such_names_too(run, work):
    top, (out,) = work.with_name(f"{work.name}-data"), names(work, "out")
    fs = "--storage-driver-type=fs"
    with fleet(work) as workers:
        for more in ([], workers.args):
            out.unlink(missing_ok=True)
            r = run(numbered(12, out, fs, *more, path=f"{top}/{len(more)}/" + "${path:random(16, 2)}"))
            assert r.code == 0 and r.done() == (12, 0, 120_000), (r.output, r.says())
            listed = {row[0] for row in rows(out)}
            assert listed == {str(path) for path in (top / str(len(more))).rglob("*") if path.is_file()} and len(listed) == 12, listed
            # Each value goes to one file.
            numbers = sorted(int(Path(path).name.partition("-")[0]) for path in listed)
            assert numbers == (sorted([*range(1, 5)] * 3) if more else [*range(1, 13)]), numbers
            r = run([*data.on("read", out, None, *more, verify=True), fs])
            assert r.code == 0 and r.done() == (12, 0, 120_000), (r.output, r.says())
            # The list has the whole path, also if the text does not begin with it.
            out.unlink()
            path = "${'" + f"{top}/whole-{len(more)}" + "'}/%{1}"
            r = run(numbered(12, out, fs, *more, path=path))
            assert r.code == 0 and all(row[0].startswith(f"{top}/whole-") and Path(row[0]).is_file() for row in rows(out)), rows(out)
            r = run([*data.on("read", out, None, *more, verify=True), fs])
            assert r.code == 0 and r.done() == (12, 0, 120_000), (r.output, r.says())
    # A later load knows where the files are, below the directory of the process.
    names_ = {"output": {"path": "new/${path:random(16, 2)}"}, "naming": {"prefix": NUMBER + "-"}}
    r = run([*stages.script(work, "Pipeline", [load("create", 12, **names_), load("read")]), fs])
    assert r.code == 0 and r.succeeded() == [("CREATE", 12), ("READ", 12)], (r.output, r.says())
    found = [path for path in (r.work / "new").rglob("*") if path.is_file()]
    assert sorted(int(path.name.partition("-")[0]) for path in found) == [*range(1, 13)], found
    out.unlink()
    r = run(numbered(12, out, "--storage-driver-type=dummy-mock"))
    assert r.code == 0 and len({row[0] for row in rows(out)}) == 12, (r.output, rows(out))


@case
def what_has_to_be_known_before_is_refused(run, work):
    listed, = names(work, "listed")
    listed.write_text("/fixture/a,0,1000,0/0\n")
    mixed = work.with_name(f"{work.name}-mixed.js")
    config = {"load": {"op": {"weights": {"put": 60, "delete": 40, "get": 0, "stat": 0}, "limit": {"count": 30}}}, "item": {"output": {"path": "/fixture/${rnd.nextInt(5)}"}}}
    mixed.write_text(f"MixedLoad.config({integrity.json.dumps(config)}).run();\n")
    for args, text in (
            (numbered(5, path="/fixture${rnd.nextInt(5)}/x"), "the bucket in item.output.path cannot be an expression that changes"),
            (numbered(5, path="", prefix="fixture#{rnd.nextInt(5)}/"), "the bucket in item.naming.prefix cannot be"),
            (numbered(5, None, "--storage-targetBucket-count=2"), "need a single target bucket"),
            (numbered(5, None, f"--item-input-file={listed}"), "for objects with new names"),
            (numbered(5, path="/fixture/${rnd.nextInt(0)}"), "invalid configuration expression in item.output.path"),
            (numbered(5, prefix="${nothing()}"), "configuration expression in item.naming.prefix"),
            (copy(into="/other/${rnd.nextInt(5)}"), "for objects with new names"),
            (engine("read", prefix="${rnd.nextInt(5)}"), "if it chooses the objects in item.input.path"),
            (copy(prefix="foo-%{1}-${rnd.nextInt(5)}"), "if it chooses the objects in item.input.path"),
            (engine("list", "--item-type=path", prefix="${rnd.nextInt(5)}"), "a LIST step cannot have an expression that changes"),
            (["engine", f"--run-scenario={mixed}", "--run-id=77"], "of a mixed step cannot have expressions")):
        r = run(args, objects=stored(2))
        assert r.code in (1, 2) and text in r.output and not r.count["PUT"] and not r.count["LIST"], (args, r.output)
    # Who creates nothing has no use for them.
    r = run(data.engine("read", f"--item-input-file={listed}", "--item-output-path=/a${rnd.nextInt(5)}", "--item-naming-prefix=${nothing()}"),
            objects={"/fixture/a": [("", b"x" * 1000, {})]})
    assert r.code == 0 and r.done() == (1, 0, 1000), r.output


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
