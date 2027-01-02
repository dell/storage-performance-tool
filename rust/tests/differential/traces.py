"""Compare the rows that v5 and the native binary write about each request with `output.metrics.trace.persist`.

Both engines run the same script against the servers of the other suites, which
fail the same requests for both. So the files have to have the same rows, apart
from when something happened, and how long it took. Only which columns have a
time is compared.

Some rows of v5 are different on purpose. It counts the bytes of an error document
as data of a READ. An object that is read in parts has two rows of its own, one of them
from before its first request. And the row of an abort shows the failure before
it, or is missing if the service did not complete the upload.
"""

import copy
import csv
import importlib.util
import json
import re
import sys
import threading
from collections import Counter, namedtuple
from pathlib import Path

import verification  # Puts the directory of the next one before this one.

import integrity  # isort: skip


def other(name, path):
    """Another suite, whose name is also that of a comparison."""
    spec = importlib.util.spec_from_file_location(name, path)
    sys.modules[name] = module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


here = Path(__file__).resolve()
mixes = other("mixes", here.with_name("mixed.py"))
sdk = other("sdk", here.with_name("aws.py"))
faulty, parts, found_copies = (other(f"the_{name}", here.parent.parent / f"{name}.py") for name in ("settings", "multipart", "copies"))
Row = namedtuple("Row", "node path op status start duration latency data size")
CASES = {}


def load(op, count=0, *, listed=True, item=None, **more):
    """With `listed` it has the objects of the case."""
    op = {"type": op} | ({"limit": {"count": count}} if count else {}) | more
    item = {"data": {"size": "1000B"}, "output": {"path": "/fixture"}} | ({"input": {"file": "STAGED/in.csv"}} if listed else {}) | (item or {})
    return {"load": {"op": op}, "item": item}


def case(name, *loads, done, objects=30, size=1000, faults=None, damage=None, copies=None, varies=lambda row: row, twice=False, completed=True,
         chance=False, kind="Pipeline", driver="s3", nodes=1, versions=False, args=()):
    """`done` has the successes and failures of each load. `varies` leaves out of a row what is different on purpose. With
    `twice`, v5 has two rows without an address for what one tells. An upload that was not `completed` has no row for its
    abort. By `chance`, only the kinds of rows are the same. The bucket can keep `versions`, and the list names older ones."""
    if versions:
        args = [*args, "--storage-object-versioning=true"]
    CASES[name] = {"loads": loads, "done": done, "objects": faulty.stored(objects, size) if isinstance(objects, int) else objects, "faults": faults,
                   "damage": damage, "copies": copies, "varies": varies, "twice": twice, "completed": completed, "chance": chance, "kind": kind, "driver": driver,
                   "nodes": nodes, "versions": versions, "args": args}


ANSWERS = [301, 400, 401, 403, 404, 405, 409, 412, 413, 414, 416, 429, 500, 501, 502, 503, 504, 505, 507, 599, "cut"]
wrong = lambda answers: lambda method, path, n: dict(enumerate(answers)).get(int(path[-3:]))
untimed = lambda row: row._replace(latency="", data="")
# v5 leaves out a duration below a microsecond.
instant = lambda row: untimed(row)._replace(duration="")
new = lambda row: row._replace(path="NEW") if row.op == "CREATE" else row
unsized = lambda row: row._replace(size="")
# Which object gets which version is a matter of chance.
anyone = lambda row: row._replace(path=re.sub("(~[uv]).*", r"\1", row.path))
aborted = lambda row: row._replace(status="") if row.size == "0" else row

for op in "create", "read", "stat", "update", "delete":
    case(op, load(op), done=[(30, 0)])
    case(f"failed-{op}", load(op), faults=wrong(ANSWERS), done=[(30 - len(ANSWERS), len(ANSWERS))])
# Nobody has asked for the times of what does not happen.
for op in "create", "read", "stat", "update", "delete":
    case(f"versions-{op}", load(op), versions=True, done=[(30, 0)], varies=(lambda row: row) if op in ("read", "stat") else anyone)
case("noop", load("noop"), done=[(30, 0)], varies=instant)
case("new-objects", load("create", 30, listed=False), objects=0, done=[(30, 0)])
case("empty", load("create", 30, listed=False, item={"data": {"size": "0"}}), objects=0, done=[(30, 0)])
case("tried-again", load("read", retry=True, retryLimit=5), faults=lambda method, path, n: 503 if n < 2 and faulty.chosen(path) else None, done=[(30, 0)])
case("recycled", load("read", 100, recycle={"mode": True}), objects=5, done=[(100, 0)], varies=lambda row: row._replace(path=""))
case("other-data", load("read", item={"data": {"size": "1000B", "verify": True}}), done=[(0, 30)])
case("random-ranges", load("read", item={"data": {"size": "1000B", "ranges": {"random": 2}}}), done=[(30, 0)], varies=unsized)
case("fixed-ranges", load("read", item={"data": {"size": "1000B", "ranges": {"fixed": ["10-19"]}}}), done=[(30, 0)])
case("random-updates", load("update", item={"data": {"size": "1000B", "ranges": {"random": 2}}}), done=[(30, 0)], varies=unsized)
case("fixed-updates", load("update", item={"data": {"size": "1000B", "ranges": {"fixed": ["10-19"]}}}), done=[(30, 0)])
case("workers", load("read"), faults=wrong(ANSWERS), done=[(30 - len(ANSWERS), len(ANSWERS))], nodes=2)
case("new-objects-of-workers", load("create", 30, listed=False), objects=0, done=[(30, 0)], nodes=2, varies=new)

case("pipeline", load("create", 30, listed=False), load("read", listed=False), load("delete", listed=False), objects=0, done=[(30, 0)] * 3)
case("weighted", load("create", 30, weight=50, listed=False), load("stat", weight=50), kind="Weighted", done=[(30, 0)] * 2, varies=new)
case("mixed", load("create", 200, weights={"put": 40, "get": 30, "stat": 20, "delete": 10}), kind="Mixed", done=None, chance=True,
     varies=lambda row: row._replace(path=""))
case("copies", load("create", item={"input": {"path": "/fixture"}, "output": {"path": "/other/new"}}), copies={}, done=[(30, 0)])
said = {"001": found_copies.REFUSED, "002": found_copies.REFUSED.replace(b"InternalError", b"AccessDenied"), "003": b"<Error><Message>x</Message></Error>", "004": 503, "005": 404}
case("refused-copies", load("create", item={"input": {"path": "/fixture"}, "output": {"path": "/other/new"}}), copies=said, done=[(25, 5)])


def sometimes(kind, answer, times=1, part=None):
    """Every third object gets this answer that often."""
    def damage():
        seen = Counter()

        def wrong(found, _, path, about):
            if found != kind or int(path[-3:]) % 3 or part not in (None, about):
                return None
            seen[path] += 1
            return answer if seen[path] <= times else None
        return wrong
    return damage


def part(op, size="100KB"):
    return load(op, item={"data": {"size": size, "ranges": {"threshold": "30KB"}}})


LARGE = {"size": 100000}
case("parts", part("create"), damage=lambda: None, done=[(30, 0)], **LARGE)
case("a-part-again", part("create"), damage=sometimes("PART", 503, part=2), done=[(30, 0)], **LARGE)
case("a-part-without-a-tag", part("create"), damage=sometimes("PART", "no-tag", part=2), done=[(30, 0)], **LARGE)
case("a-part-that-never-works", part("create"), damage=sometimes("PART", 503, times=99, part=2), done=[(20, 10)], varies=aborted, **LARGE)
case("no-upload", part("create"), damage=sometimes("INIT", 503, times=99), done=[(20, 10)], **LARGE)
case("no-name-for-an-upload", part("create"), damage=sometimes("INIT", "no-id", times=99), done=[(20, 10)], **LARGE)
case("no-object", part("create"), damage=sometimes("COMPLETE", 503, times=99), done=[(20, 10)], completed=False, **LARGE)
case("an-error-with-status-200", part("create"), damage=sometimes("COMPLETE", "refused", times=99), done=[(20, 10)], completed=False, **LARGE)
case("read-in-parts", part("read"), damage=lambda: None, done=[(30, 0)], twice=True, **LARGE)
case("a-range-again", part("read"), damage=sometimes("RANGE", 503), done=[(30, 0)], twice=True, **LARGE)

case("files", load("create", 30, listed=False, item={"output": {"path": "OUT/files"}}), objects=0, driver="fs", done=[(30, 0)])
case("no-files", load("read"), driver="fs", done=[(0, 30)])
case("mock", load("create", 30, listed=False), objects=0, driver="dummy-mock", done=[(30, 0)], varies=instant)
for op in "create", "read", "delete":
    case(f"sdk-{op}", load(op), driver="s3-aws", done=[(30, 0)])
# The two SDKs try the others again, each in its own way.
REFUSED = [400, 401, 403, 404, 405, 409, 412, 413, 414, 416]
case("sdk-failed-create", load("create"), driver="s3-aws", faults=wrong(REFUSED), done=[(30 - len(REFUSED), len(REFUSED))])
case("sdk-failed-read", load("read"), driver="s3-aws", faults=wrong(REFUSED), done=[(30 - len(REFUSED), len(REFUSED))])
case("sdk-parts", part("create"), driver="s3-aws", damage=lambda: None, done=[(30, 0)], **LARGE)


class Pair(mixes.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def server(self, native):
        """The one that knows what the case is about."""
        case, suite, mode, trouble = self.case, faulty, "listed", None
        if case["copies"] is not None:
            suite, mode = found_copies, found_copies.Has(copies=lambda number, path: case["copies"].get(path[-3:]))
        elif case["damage"]:
            suite, trouble = parts, case["damage"]()
        elif case["faults"]:
            mode = faulty.Faults(case["faults"])
        elif case["versions"]:
            suite, mode = faulty.Versioned, faulty.Kept(lambda *_: None)
        run = getattr(suite, "Run", suite)
        storage = type("Storage", (sdk.Chunked,) * (case["driver"] == "s3-aws") + (run.storage,), {"exact": native, "upload": "u{}-x"})
        objects = copy.deepcopy(case["objects"])
        if case["versions"]:
            objects = {path: [("old", data, headers), ("new", data[:-1], headers)] for path, [(_, data, headers)] in objects.items()}
        server = run.service(objects, mode, case["versions"], trouble, storage, self.options.gateway)
        server.sorts = native
        return server

    def engine(self, native):
        case, directory = self.case, self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        (directory / "staged/in.csv").write_text("".join(f"{path}{'~old' * case['versions']},0,{len(each[-1][1])},0/0\n" for path, each in case["objects"].items()))
        common = {"load": {"step": {"id": "pair"}}, "storage": {"driver": {"limit": {"concurrency": 4}}}}
        if case["driver"] != "s3":
            common["storage"]["driver"]["type"] = case["driver"]
        texts = [json.dumps(one) for one in case["loads"]]
        kind = "" if len(texts) == 1 and case["kind"] == "Pipeline" else case["kind"]
        script = f"{kind}Load.config({json.dumps(common)})" + "".join(f".{'append' if len(texts) > 1 else 'config'}({text})" for text in texts) + ".run();\n"
        home = directory / "out" if native else Path("/tmp/out")
        source = directory / "scenario.js"
        source.write_text(script.replace("STAGED", str(directory / "staged" if native else "/tmp/staged")).replace("OUT", str(home)))
        with self.server(native) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={integrity.SECRET}", "--storage-auth-version=4", "--item-naming-type=serial", "--item-naming-radix=10",
                    "--item-naming-seed=99", "--output-metrics-trace-persist=true", *case["args"]]
            try:
                code = self.native(home, source, args) if native else self.java(directory, source, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        step = directory / "out/log/pair"
        with (step / "metrics.total.csv").open(newline="") as f:
            done = [(int(row["CountSucc"]), int(row["CountFail"])) for row in csv.DictReader(f)]
        assert case["done"] in (None, done), ("native" if native else "java", done, self.output[-2000:])
        with (step / "op.trace.csv").open(newline="") as f:
            rows = [self.known(Row(*row), str(home), server) for row in csv.reader(f)]
        if case["twice"]:
            rows = [row for row in rows if row.node] + sorted({untimed(row) for row in rows if not row.node})
        if native and not case["completed"]:
            for path in {row.path for row in rows if row.status != "SUCC"}:
                rows.remove(next(row for row in rows if (row.path, row.status, row.size) == (path, "SUCC", "0")))
        rows = Counter(map(case["varies"], rows))
        # A step without any success has failed for the native binary.
        return {"failed": code != 0 and any(good for good, _ in done), "rows": {",".join(map(str, row)): bool(n) if case["chance"] else n for row, n in rows.items()}}

    def known(self, row, home, server):
        """The row without what only the clock and the place of the run say."""
        timed = {name: bool(getattr(row, name)) for name in ("start", "duration", "latency", "data")}
        assert row.node in ("", f"{self.options.gateway}:{server.server_port}"), row
        if row.op == "READ" and row.status not in ("SUCC", "RESP_FAIL_CORRUPT"):
            timed["data"], row = "", row._replace(size="")
        return row._replace(node=row.node and "node", path=row.path.replace(home, "HOME"), **timed)


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    found = [text for _, text in verification.differences(java, native)]
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
