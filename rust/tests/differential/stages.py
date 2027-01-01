"""Compare pipelines, weighted steps and steps with a manifest as their item list of v5 and the native binary.

Both engines run the same script against the server of `tests/mixed.py`. They
have to leave the same files with the same rows, and the same objects on the
server. Where a time limit ends the step, chance decides the numbers, and only
the rest has to agree.
"""

import collections
import csv
import hashlib
import importlib.util
import json
import re
from pathlib import Path

import verification

spec = importlib.util.spec_from_file_location("mixes", Path(__file__).with_name("mixed.py"))
mixes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixes)

SOURCES = ("PipelineLoadStepClient", "WeightedLoadStepClient")
CASES = {}


def load(op=None, count=0, weight=None, id=None, **item):
    """What the script appends. A file is a list in STAGED or a result in OUT."""
    settings = {"type": op} if op else {}
    settings |= {"limit": {"count": count}} if count else {}
    settings |= {} if weight is None else {"weight": weight}
    return {"load": {"op": settings} | ({"step": {"id": id}} if id else {}), "item": item}


def case(name, kind, loads, rows, objects=0, limits=None, chance=False, mode="", fails=None, nodes=1, threads=4, queue=0,
         manifest=False):
    """`rows` has the successes of each load. Without any, both engines have to refuse the step. A `manifest` lists the
    first of two versions of each object."""
    objects = mixes.stored(objects)
    if manifest:
        objects = {path: [("old/+=", data, {}), ("new", data[:9], {})] for path, ((_, data, _),) in objects.items()}
    CASES[name] = {"kind": kind, "loads": loads, "rows": rows, "objects": objects, "limits": limits or {},
                   "chance": chance, "mode": mode, "fails": fails, "nodes": nodes, "threads": threads, "queue": queue,
                   "manifest": manifest}


def again(**settings):
    """A READ that starts over when it has read everything."""
    settings = load("read", **settings)
    settings["load"]["op"]["recycle"] = {"mode": True}
    return settings


OLD, LEFT, MORE = {"file": "STAGED/old.csv"}, {"file": "OUT/left.csv"}, {"file": "OUT/more.csv"}

case("create-read-delete", "Pipeline", [load("create", 300), load("read"), load("delete")], [300, 300, 300])
case("one-load", "Pipeline", [load("create", 30, output=LEFT)], [30])
case("read-twice", "Pipeline", [load("create", 60), load("read"), load("read")], [60, 60, 60])
case("from-a-list", "Pipeline", [load("read", input=OLD), load("delete", output=LEFT)], [40, 40], objects=40)
case("refused-writes", "Pipeline", [load("create", 90), load("read", output=LEFT)], [60, 60], mode="refuse-some")
case("delayed", "Pipeline", [load("create", 20, output={"delay": "1s"}), load("read")], [20, 20])
case("starts-again", "Pipeline", [load("create", 20), again()], [20, None], limits={"time": "3s"}, chance=True)
case("repeats-with-a-list", "Pipeline", [load("create", 20), again(output=LEFT)], [20, None], limits={"time": "3s"}, chance=True)
case("timed", "Pipeline", [load("create"), load("read"), load("delete")], [None] * 3, limits={"time": "3s"}, chance=True)
case("ids-do-not-count", "Pipeline", [load("create", 20, id="pair-first"), load("read", id="pair-last")], [20, 20])
case("pipeline-on-workers", "Pipeline", [load("create", 200), load("read"), load("delete", output=LEFT)], [200] * 3, nodes=2)
case("no-stages", "Pipeline", [], None)
case("unknown-stage", "Pipeline", [load("create", 5), load("blow")], None)

case("shares", "Weighted", [load("create", 100, 60), load("read", 0, 40, input=OLD)], [100, 50], objects=50)
case("scaled-weights", "Weighted", [load("create", 40, 1), load("delete", 0, 3, input=OLD, output=LEFT)], [40, 50], objects=50)
case("weight-of-zero", "Weighted", [load("create", 0, 0), load("create", 40, 5)], [0, 40], limits={"time": "20s"})
case("ids-of-their-own", "Weighted", [load("create", 30, 50, "pair-first", output=LEFT),
                                      load("create", 40, 50, "pair-last", output=MORE)], [30, 40])
case("only-the-last-id", "Weighted", [load("create", 30, 50), load("create", 40, 50, "pair-last")], [30, 40])
case("only-the-first-id", "Weighted", [load("create", 30, 50, "pair-first"), load("create", 40, 50)], [30, 40])
case("timed-shares", "Weighted", [load("create", weight=20), again(weight=80, input=OLD)], [None] * 2, objects=50,
     limits={"time": "3s"}, chance=True, queue=10)
case("weighted-on-workers", "Weighted", [load("create", 60, 50, "pair-first"), load("delete", 0, 50, "pair-last", input=OLD)],
     [60, 40], objects=40, nodes=2)
case("no-loads", "Weighted", [], None)

case("read-a-manifest", "Read", [load("read", input=OLD, output=LEFT)], [40], objects=40, manifest=True)
case("delete-a-manifest", "Delete", [load("delete", input=OLD, output=LEFT)], [40], objects=40, manifest=True)
case("create-from-a-manifest", "Create", [load("create", input=OLD, output=LEFT | {"path": "/fixture/a"})], [40], objects=40,
     manifest=True)
case("manifest-on-workers", "Delete", [load("delete", input=OLD, output=LEFT)], [41], objects=41, nodes=2, manifest=True)
case("pipeline-from-a-manifest", "Pipeline", [load("read", input=OLD), load("delete", output=LEFT)], [40, 40], objects=40,
     manifest=True)
case("weighted-from-a-manifest", "Weighted", [load("create", 40, 50), load("delete", 0, 50, input=OLD, output=LEFT)], [40, 40],
     objects=40, nodes=2, manifest=True)


class Pair(mixes.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        self.case["fails"] = self.case["rows"] is None
        work.mkdir()

    def script(self, directory, staged):
        case = self.case
        rows = [f"{key},0,{len(versions[-1][1])},0/0\n" for key, versions in sorted(case["objects"].items())]
        if case["manifest"]:
            rows = ["bucket,key,size,version_id\n"] + [
                f"fixture,{key.split('/')[2]},{len(data)},{version}\n"
                for key, ((version, data, _), _) in sorted(case["objects"].items())]
        (directory / "staged/old.csv").write_text("".join(rows))
        limit = {"concurrency": case["threads"]} | ({"queue": {"input": case["queue"]}} if case["queue"] else {})
        config = {"item": {"data": {"size": "10KB"}, "output": {"path": case.get("path", "/fixture")}},
                  "load": {"step": {"id": "pair-step", "limit": case["limits"]}}, "storage": {"driver": {"limit": limit}}}
        # A step with one load has no others to append.
        word = "append" if case["kind"] in ("Pipeline", "Weighted") else "config"
        loads = "".join(f".{word}({json.dumps(load)})" for load in case["loads"])
        loads = loads.replace("STAGED", str(staged)).replace("OUT", str(Path(staged).parent / "out"))
        (directory / "scenario.js").write_text(f"{case['kind']}Load.config({json.dumps(config)}){loads}.run();\n")
        self.out = directory / "out"

    def balance(self, server, found):
        """The rows have to be what the case expects of both engines."""
        # v5 writes its first lines under the ID of the step before a load renames it.
        found["steps"] = {name: step for name, step in found["steps"].items() if step["files"] != ["messages.log"]}
        rows = [row for name in sorted(found["steps"]) for row in found["steps"][name].get("metrics.total.csv", [])]
        given = [load["load"]["op"]["type"].upper() for load in self.case["loads"]]
        # Some loads have a directory of their own, and the one that names the step can come first.
        for op, count in zip(given, self.case["rows"]):
            (row, *_) = [row for row in rows if row["OpType"] == op and count in (None, int(row["CountSucc"]))] or [None]
            assert row, (op, count, rows)
            rows.remove(row)
        assert not rows, rows
        for name in "left.csv", "more.csv":
            if (self.out / name).exists():
                with (self.out / name).open(newline="") as f:
                    rows = list(csv.reader(f))
                listed = [row[0] for row in rows]
                assert len(listed) == len(set(listed)), name
                known = set(listed) <= set(self.case["objects"])
                found[name] = sorted(rows) if self.case["manifest"] else sorted(listed) if known else len(listed)
        if self.case["chance"]:
            del found["left"]
            for step in found["steps"].values():
                for row in step["metrics.total.csv"]:
                    del row["CountSucc"], row["Size"]

    def asked(self, server):
        kinds = collections.Counter(kind for kind, *_ in server.log)
        found = {"kinds": sorted(kinds) if self.case["chance"] else dict(kinds), "left": len(server.objects),
                 "given left": sorted(set(self.case["objects"]) & set(server.objects))}
        if self.case["manifest"]:
            found["requests"] = sorted(entry for entry in server.log if entry[0] in ("GET", "DELETE")
                                       and entry[1] in self.case["objects"])
            # The names of new objects are random in a weighted step.
            found["contents"] = {path: [hashlib.sha256(data).hexdigest() for _, data, _ in held]
                                 for path, held in server.objects.items() if self.case["kind"] != "Weighted"}
        return found

    def step(self, step, places):
        found = super().step(step, places)
        if self.case["kind"] == "Delete":
            # v5 does not account for the operations of such a step.
            found["files"] = [name for name in found["files"] if not name.startswith("operation.lifecycle.")]
            return {name: value for name, value in found.items() if not name.startswith("operation.lifecycle.")}
        if (step / "config.yaml").exists():
            text = (step / "config.yaml").read_text()
            found["config.yaml"] = len(re.findall(r'^"?load"?:', text, re.M)), re.findall(r'^ +id: "?(pair-[\w-]+)', text, re.M)
        if (step / "operation.lifecycle.csv").exists():
            with (step / "operation.lifecycle.csv").open(newline="") as f:
                found["contexts"] = [row["contexts"] for row in csv.DictReader(f)]
        for name in ("messages.log", "errors.log"):
            lines = (step / name).read_text().splitlines() if (step / name).exists() else []
            lines = [line for line in lines if any(source in line for source in SOURCES) and "Weights" in line]
            found[name] = [self.line(line.split(" | ", 4), places, False) for line in lines]
        return found


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != pair.case["fails"]:
        found.append(f"Java: expected {'a' if pair.case['fails'] else 'no'} failure")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
