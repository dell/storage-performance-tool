"""Compare reads of ranges of v5 and the native binary.

Both engines run the same script against the server of `tests/ranges.py`, which
gives both the same wrong answers. They have to ask for as many ranges, and to
leave the same files with the same rows, above all in `range.read.csv`.
"""

import csv
import importlib.util
import json
from collections import Counter
from pathlib import Path

import verification

spec = importlib.util.spec_from_file_location("staged", Path(__file__).with_name("stages.py"))
staged = importlib.util.module_from_spec(spec)
spec.loader.exec_module(staged)

import ranges  # noqa: E402  (the path to it comes with the modules above)

CASES = {}
SAME = ("schema_version", "engine_run_id", "step_id", "context_index", "terminal", "mode", "size", "fixed_offset_present",
        "fixed_offset", "alignment", "overflow")


def case(name, loads, rows, objects=20, kind="", damage=None, gone=(), limits=None, nodes=1, threads=4, **more):
    """`rows` has the successes of each load. Without any, both engines have to refuse the step. The list names the
    objects that are `gone` too. `objects` can be their sizes."""
    sizes = [5000] * objects if isinstance(objects, int) else objects
    known = {f"/fixture/o{i:03}": [("", bytes(size), {})] for i, size in enumerate(sizes)}
    CASES[name] = {"loads": loads if isinstance(loads, list) else [loads], "rows": rows, "names": known, "kind": kind,
                   "objects": {path: held for i, (path, held) in enumerate(known.items()) if i not in gone},
                   "damage": damage and (lambda number, path: damage(path)), "limits": limits or {}, "nodes": nodes,
                   "threads": threads, "more": more, "mode": "", "chance": False, "manifest": False,
                   "fails": rows is None}


def read(size, count=0, recycle=False, **settings):
    settings = ranges.ranged(size, count, input=staged.OLD, **settings)
    return ranges.again(settings) if recycle else settings


def handed(settings):
    del settings["item"]["input"]
    return settings


def once(kind):
    """The first request for each object gets this answer."""
    def damage(path, seen=Counter()):
        seen[path] += 1
        return kind if seen[path] % 2 else ""
    return damage


case("random", read("1000", align="8"), [20])
case("fixed", read("1KB", offset="0"), [20])
case("whole-objects", read("5000"), [20])
case("legacy-units", read("2kb", offset="1KiB", align="0"), [20])
case("after-the-end", read("100", offset="4950"), [5], [4000, 4951, 5000, 5050, 6000, 7000, 8000, 9000])
case("small-objects", read("100"), [3], [0, 99, 100, 101, 5000])
for answer in ("whole", "none", "twice", "other", "parts", "short", "unknown", "chunked"):
    case(f"answer-{answer}", read("1000", retry=2), [20 if answer in ("unknown", "chunked") else 0],
         damage=lambda path, answer=answer: answer)
for status in (403, 404, 500, 503, 507):
    case(f"always-{status}", read("1000", retry=2), [0], 6, damage=lambda path, status=status: status)
case("no-retry", read("1000"), [0], 6, damage=lambda path: 503)
case("second-try", read("1000", retry=1), [6], 6, damage=once(503))
case("cut", read("1000"), [0], 6, damage=lambda path: "cut")
case("second-try-after-a-cut", read("1000", retry=1), [6], 6, damage=once("cut"))
case("starts-again", read("1000", 100, recycle=True), [100])
case("leaves-out-what-is-gone", read("1000", 100, recycle=True), [97], gone=(3, 7, 9))
case("lists-whole-objects", read("1000", output=staged.LEFT), [20])
case("in-a-pipeline", [staged.load("create", 30), handed(ranges.ranged("1KB", input={})),
                       handed(ranges.ranged("10", offset="0", input={})), staged.load("delete")], [30] * 4, 0, "Pipeline")
case("on-workers", read("1000", retry=2), [39], 40, gone=(5,), nodes=2)
case("not-for-writes", staged.load("create", 5) | {"load": {"op": {"type": "create", "limit": {"count": 5},
                                                                 "read": {"range": {"size": "1KB"}}}}}, None)
case("without-a-size", read(None, offset="0"), None)
case("with-a-fraction", read("1.5KB"), None)
case("not-aligned", read("10", offset="3", align="2"), None)
case("with-digests", read("1000"), None, storage={"integrity": {"mode": "metadata"}})
case("without-a-timeout", read("1000"), None, storage={"net": {"timeoutMilliSec": 0}})


class Pair(staged.Pair):
    handler = ranges.Storage

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def script(self, directory, place):
        case = self.case
        rows = [f"{key},0,{len(versions[-1][1])},0/0\n" for key, versions in sorted(case["names"].items())]
        (directory / "staged/old.csv").write_text("".join(rows))
        config = {"item": {"data": {"size": "10KB"}, "output": {"path": "/fixture"}},
                  "load": {"step": {"id": "pair-step", "limit": case["limits"]}},
                  "storage": {"driver": {"limit": {"concurrency": case["threads"]}}, **case["more"].get("storage", {})}}
        loads = case["loads"]
        if not case["kind"]:
            config["load"] |= loads[0]["load"]
            config["item"] |= loads[0]["item"]
            loads = []
        text = f"{case['kind']}Load.config({json.dumps(config)})" + "".join(f".append({json.dumps(load)})" for load in loads)
        text = text.replace("STAGED", str(place)).replace("OUT", str(Path(place).parent / "out"))
        (directory / "scenario.js").write_text(f"{text}.run();\n")
        self.out = directory / "out"

    def asked(self, server):
        found = super().asked(server)
        spans = [(path, *span[:2]) for kind, path, span in server.log if kind == "RANGE"]
        offsets = {load["load"]["op"].get("read", {"range": {}})["range"].get("offset") for load in self.case["loads"]}
        fixed = None not in offsets
        found["spans"] = sorted(span if fixed else (span[0], span[2] - span[1]) for span in spans)
        if self.case["kind"] or self.case["loads"][0]["load"]["op"].get("recycle"):
            # Chance decides the names of new objects, and how often each old one is read.
            found["spans"] = sorted(span[1:] for span in found["spans"])
        return found

    def step(self, step, places):
        found = super().step(step, places)
        if (step / ranges.RANGE).exists():
            with (step / ranges.RANGE).open(newline="") as f:
                rows = list(csv.DictReader(f))
            found["range columns"] = list(rows[0])
            # v5 draws an ID for each worker, and a native one has its number.
            workers = list(dict.fromkeys(row["worker_id"] for row in rows))
            found["range workers"] = [(workers.index(row["worker_id"]), row["context_index"]) for row in rows]
            # Which worker gets which object is not part of the comparison.
            found["range rows"] = [{key: row[key] for key in SAME} for row in rows]
            found["range sums"] = {key: sum(int(row[key]) for row in rows) for key in ranges.NUMBERS[2:]}
        return found


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    # Only a native step fails that had no success at all.
    fails = pair.case["fails"], pair.case["fails"] or not any(pair.case["rows"])
    found = [f"{engine}: expected {'a' if failure else 'no'} failure" for engine, step, failure
             in zip(("Java", "native"), (java, native), fails) if step.pop("failed") != failure]
    if not pair.case["fails"] and pair.case["loads"][0]["load"]["op"].get("recycle"):
        # v5 also counts objects that it has lined up to read them again.
        for step in java, native:
            sums = step["steps"]["pair-step"]["range sums"]
            assert sums["selected"] - sums["unattempted"] == sums["attempted"], sums
            del sums["selected"], sums["unattempted"]
    found += [text for _, text in verification.differences(java, native)]
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
