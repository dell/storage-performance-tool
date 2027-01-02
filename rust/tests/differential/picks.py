"""Compare reads of random objects with the first version of v5 that has them.

Which object a read gets is a matter of chance. So each run is checked by itself:
every object has to get about as many reads as the others, and some of them have to
get another one before others have their first. What is compared are the numbers,
what the storage was asked for apart from that, and which runs are refused.
"""

import csv
import importlib.util
import json
import sys
import threading
from collections import Counter
from pathlib import Path

import run
import verification  # Puts the directory of the next one before this one.

import integrity  # isort: skip

# v5.18.0-alpha.2. The other suites have v5.17.4, which does not know the setting.
run.IMAGE = IMAGE = "ghcr.io/dell/storage-performance-tool@sha256:497fe2fbb0aeaebf1c16f81e3a0e61a4869791d0f4fa77dcd66e302730d0cbeb"


def other(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    sys.modules[name] = module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


here = Path(__file__).resolve()
ends = other("ends", here.with_name("settings.py"))
Faults, stored = ends.Faults, ends.faulty.stored
CASES = {}


def load(op="read", count=0, *, time=None, listed=True, item=None, **more):
    op = {"type": op, "randomItems": True} | ({"limit": {"count": count}} if count else {}) | more
    item = {"data": {"size": "1000B"}, "output": {"path": "/fixture"}} | ({"input": {"file": "STAGED/in.csv"}} if listed else {}) | (item or {})
    return {"load": {"op": op, "step": {"limit": {"time": time} if time else {}}}, "item": item}


def case(name, *loads, objects=20, done=None, faults=None, refused=False, kind="Pipeline", nodes=1, row=",0,1000,0/0", args=(), params=None):
    """`done` has the successes and failures of the reads, or is not given if these are a matter of chance. A run that is
    `refused` reads nothing. Every line of the list ends with `row`. With `params`, v5's CLI makes the script."""
    CASES[name] = {"loads": loads, "objects": stored(objects) if objects else {}, "done": done, "faults": faults, "refused": refused,
                   "kind": kind, "nodes": nodes, "row": row, "args": args, "params": params}


case("by-count", load(count=1000), done=(1000, 0))
case("fewer-than-objects", load(count=60), objects=100, done=(60, 0))
case("one-object", load(count=50), objects=1, done=(50, 0))
case("by-time", load(time="2s"))
case("with-a-rate", load(count=100, limit={"count": 100, "rate": 100}), done=(100, 0))
case("with-a-list-of-the-reads", load(count=500, item={"output": {"file": "OUT/list.csv"}}), done=(500, 0))
case("listed", load(count=400, listed=False, item={"input": {"path": "/fixture"}}), objects=30, done=(400, 0))
case("some-fail", load(count=1000), faults=lambda method, path, n: 503 if path.endswith("7") else None)
case("all-fail", load(count=100), faults=lambda *_: 503, done=(0, 100))
case("too-many-fail", load(time="30s", limit={"fail": {"count": 20}}), faults=lambda *_: 503)
case("tried-again", load(count=400, retry=True, retryLimit=5), faults=lambda method, path, n: 503 if n < 2 else None, done=(400, 0))
case("with-workers", load(count=1000), objects=30, nodes=3, done=(1000, 0))
case("with-workers-by-time", load(time="3s"), objects=30, nodes=2)
case("without-it", load(randomItems=False), done=(20, 0))

for op in "create", "stat", "update", "delete", "list":
    case(f"no-{op}", load(op, 100), refused=True)
case("no-recycling", load(count=100, recycle={"mode": True}), refused=True)
case("no-shuffling", load(count=100, shuffle=True), refused=True)
case("no-list", load(count=100, listed=False), refused=True)
case("an-empty-list", load(count=100), objects=0, refused=True)
case("too-few-for-the-workers", load(count=100), objects=2, nodes=3, refused=True)
case("no-handoff", load("create", 20, listed=False, randomItems=False), load(count=100, listed=False), objects=0, refused=True)
case("from-the-cli", objects=0, params={
    "WorkloadType": "read", "Threads": 4, "Bucket": "fixture", "Label": "pair", "ObjectSize": "1KB", "SeedCount": 20, "Duration": "2s",
    "ReadRandomObjects": True, "BaseTimestamp": verification.STAMP})


def by_chance(name, asked, even):
    """Check which objects have had the reads, in the order of these. They are only `even` if all workers read as much."""
    each = Counter(asked)
    mean = len(asked) / len(each)
    if even and len(each) > 1 and mean > 10:
        assert max(abs(n - mean) for n in each.values()) < 5 * mean ** 0.5, (name, each)
    if len(each) > 1:
        assert len(set(asked[:len(each)])) < len(each), (name, "no object came twice", asked[:len(each)])
    return sorted(each) if mean > 10 else None


class Pair(ends.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def script(self, directory, native, home):
        case, staged = self.case, str(directory / "staged" if native else "/tmp/staged")
        source = directory / "scenario.js"
        if case["params"]:
            self.go("TestGenerate", directory, {"Params": case["params"]})
            return source
        common = json.dumps({"load": {"step": {"id": "pair-0"}}, "storage": {"driver": {"limit": {"concurrency": 4}}}})
        texts = [json.dumps(one) for one in case["loads"]]
        if len(texts) > 1:
            text = f"{case['kind']}Load.config({common})" + "".join(f".append({one})" for one in texts) + ".run();\n"
        else:
            text = f"Load.config({common}).config({texts[0]}).run();\n"
        source.write_text(text.replace("STAGED", staged).replace("OUT", str(home)))
        return source

    def engine(self, native):
        case, directory = self.case, self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        (directory / "staged/in.csv").write_text("".join(f"{path}{case['row']}\n" for path in case["objects"]))
        home = directory / "out" if native else Path("/tmp/out")
        source = self.script(directory, native, home)
        faults = Faults(case["faults"] or (lambda method, path, n: None))
        server = ends.faulty.Run.service(dict(case["objects"]), faults, False, None, ends.faulty.Run.storage, self.options.gateway)
        with server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={integrity.SECRET}", "--storage-auth-version=4", *case["args"]]
            try:
                code = self.native(home, source, args) if native else self.java(directory, source, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        return self.found(directory, server, code, native)

    def found(self, directory, server, code, native):
        case, name = self.case, ("native" if native else "java", self.name)
        # The log has those that succeed in their order, and the others count too.
        asked = [path for kind, path, *_ in server.log if kind == "GET" and path.count("/") == 2 and path != "/fixture/"]
        reads = sum(n for (kind, path), n in server.mode.seen.items() if kind == "GET" and path.count("/") == 2 and path != "/fixture/")
        if case["refused"]:
            assert code and not asked and self.output.strip(), (name, code, len(asked), self.output[-2000:])
            return {"failed": True}
        steps = [path for path in (directory / "out/log").glob("pair-*") if (path / "metrics.total.csv").exists()]
        rows = [row for step in steps for row in csv.DictReader((step / "metrics.total.csv").open(newline="")) if row["OpType"] == "READ"]
        assert len(rows) == 1, (name, rows, self.output[-2000:])
        done = int(rows[0]["CountSucc"]), int(rows[0]["CountFail"])
        assert case["done"] in (None, done), (name, done, self.output[-2000:])
        assert int(rows[0]["Size"]) == 1000 * done[0] * (1.024 if case["params"] else 1), (name, rows)
        tries = sum(done) + (2 * len(case["objects"]) if "tried-again" in name else 0)
        # The end of a step can cut off a few, and v5 also counts some as failed that it did not send.
        few = 4 * case["nodes"] if case["done"] is None else 0
        assert tries - (0 if native else few) <= reads <= tries + few, (name, reads, tries)
        listed = [tuple(row) for path in (directory / "out").glob("list.csv") for row in csv.reader(path.open(newline=""))]
        if listed:
            assert Counter(row[0] for row in listed) == Counter(asked), (name, "another list")
        found = sorted(asked) if self.name == "without-it" else by_chance(name, asked, case["nodes"] == 1 or case["done"]) if asked else None
        # A step without a success fails in v6 alone.
        return {"failed": code != 0 if done[0] else None, "done": case["done"], "both": (done[0] > 0, done[1] > 0), "listed": len(listed), "rows": sorted({row[1:] for row in listed}),
                "objects": len(found) if found and case["params"] else found, "ends early": self.name == "too-many-fail" and float(rows[0]["StepDuration[s]"]) < 20}


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    found = [text for _, text in verification.differences(java, native)]
    if found and options.verbose:
        found += [f"Java: {java} {java_output[-700:]}", f"native: {native} {native_output[-700:]}"]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
