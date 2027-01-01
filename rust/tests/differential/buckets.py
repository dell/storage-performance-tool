"""Compare steps over several buckets of v5 and the native binary.

Both engines name new objects with the same seed, and have to put each of them
in the same bucket, create and use the same buckets, say the same about them in
the log, and count the same in the files that have rows for each bucket.

v5 looks at the buckets of a load in the order in which it uses them, and each
worker looks for itself. The native check first looks at those that the load does
not create. So only the buckets and not the requests about them are compared.
"""

import csv
import importlib.util
import re
from pathlib import Path

import verification  # Puts the directory of the next one before this one.

import buckets  # isort: skip
from buckets import KEEP, STEADY, TOTAL, Has, count, listed, numbered  # isort: skip

spec = importlib.util.spec_from_file_location("steps", Path(__file__).with_name("stages.py"))
steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steps)
load = steps.load

# What a row says about the time can differ.
KEPT = ("BucketKind", "MemberIndex", "Bucket", "OpType", "NodesExpected", "NodesReceived", "BucketData")
COUNTS = ("CountSucc", "CountFail", "CountCorrupt", "Size")
WINDOW = ("SteadyStatus", "SteadyTurnovers", "SteadyTrend[%]", "SteadyCV")
# Objects with such a last digit are not stored.
REFUSED = "refused"
SEED = "--item-naming-seed=5"
SERIAL = ("--item-naming-type=serial", "--item-naming-radix=10", SEED)
CASES = {}


def case(name, loads, rows, *args, there=(), replies=(), fails=None, nodes=1, threads=4, objects=None, kind=None, path="/fixture"):
    """The server has the buckets `there`, and gives the `replies` to requests about buckets. Both engines give the
    reason `fails` if they refuse the step, whose loads share the `path`."""
    CASES[name] = {"kind": kind or ("Pipeline" if len(loads) > 1 else loads[0]["load"]["op"]["type"].capitalize()),
                   "loads": loads, "rows": rows, "objects": objects or {}, "limits": {}, "chance": False,
                   "has": (there, replies), "fails": fails, "nodes": nodes, "threads": threads, "queue": 0,
                   "manifest": False, "args": args, "path": path}


def spread(names, n):
    """Objects in several buckets, one after the other."""
    return {f"/{names[i % len(names)]}/{key.split('/')[2]}": held
            for i, (key, held) in enumerate(steps.mixes.stored(n).items())}


def weighted(op, weight, count=0, **item):
    return load(op, count, weight, **item)


OLD, LEFT = {"file": "STAGED/old.csv"}, {"file": "OUT/left.csv"}
FOUR = numbered(4, "fixture")

case("count", [load("create", 240)], [240], count(12), *SERIAL, there=numbered(12, "fixture")[3:5])
case("names", [load("create", 90)], [90], listed("c", "a", "b"), *SERIAL, there=["a"])
case("one-name", [load("create", 20)], [20], listed("other"), *SERIAL)
case("count-of-one", [load("create", 20)], [20], count(1), *SERIAL)
case("random-names", [load("create", 300)], [300], count(4), SEED, there=FOUR)
case("below-a-path", [load("create", 90, output={"path": "/fixture/a/b"})], [90], count(4), *SERIAL)
case("list-of-results", [load("create", 90, output=LEFT)], [90], count(4), *SERIAL)
case("only-existing", [load("create", 90)], [90], count(4), KEEP, *SERIAL, there=FOUR)
case("several-loads", [load("create", 120), load("read"), load("delete")], [120] * 3, count(4), *SERIAL)
case("create-with-an-expression", [load("create", 120)], [120], count(4), *SERIAL, path="/fix%{string:format('ture')}")
case("read-of-unknown-buckets", [load("read", input=OLD)], [60], count(2), there="abc", objects=spread("abc", 60),
     path="/%{string:format('a')}")
case("on-workers", [load("create", 400)], [400], count(4), *SERIAL, nodes=2, there=FOUR[:1])
case("several-loads-on-workers", [load("create", 200), load("read"), load("delete")], [200] * 3, count(4), *SERIAL, nodes=2)
case("refused-objects", [load("create", 120)], [108], count(4), *SERIAL, replies={REFUSED: "7"})
case("shares", [weighted("create", 50, 80), weighted("create", 50, 60, output={"path": "/other"})], [80, 60], count(4),
     *SERIAL, kind="Weighted")
case("shares-of-old-objects", [weighted("create", 50, 80), weighted("read", 50, input=OLD)], [80, 60], count(4), *SERIAL,
     there="abc", objects=spread("abc", 60), kind="Weighted")
case("read", [load("read", input=OLD)], [60], there="abc", objects=spread("abc", 60))
case("read-of-a-set", [load("read", input=OLD)], [60], listed("b", "x", "c"), there="abcx", objects=spread("abc", 60))
case("delete-of-a-set", [load("delete", input=OLD)], [60], count(2), there=[*FOUR, "other"],
     objects=spread([*FOUR[:2], "other"], 60))
case("without-bucket-metrics", [load("create", 90)], [90], count(4), "--output-metrics-bucket-enabled=false", *SERIAL)
case("without-totals", [load("create", 90)], [], count(4), "--output-metrics-summary-persist=false", *SERIAL)
for name, reason, *args in (
        ("missing", 'target bucket "fixture-1" does not exist and target-bucket provisioning is disabled', KEEP),
        ("forbidden", 'target bucket "fixture-2" is not accessible (HTTP 403)'),
        ("not-created", 'failed to create target bucket "fixture-3" (HTTP 500); it is still not accessible (not found)')):
    case(name, [load("create", 30)], None, count(4), *args, fails=reason, threads=1,
         there=FOUR[:1] if name == "missing" else FOUR[:3],
         replies={("HEAD", "fixture-2"): 403} if name == "forbidden" else {("PUT", "fixture-3"): 500})
case("missing-input", [load("read", input=OLD)], None, there="ab", objects=spread("abc", 9), threads=1,
     fails='target bucket "c" does not exist; this step uses existing objects only and never creates a bucket')
for name, reason, *args in (
        ("count-of-zero", "storage.targetBucket.count must be between 1 and 1000, not 0", count(0)),
        ("count-too-large", "must be between 1 and 1000, not 1001", count(1001)),
        ("repeated-name", 'names[2] "a" repeats an earlier name', listed("a", "b", "a")),
        ("name-with-a-path", 'names[1] "b/c" must not contain \'/\'', listed("a", "b/c")),
        ("names-and-count", "lists 2 buckets and cannot be combined with storage.targetBucket.count 2", listed("a", "b"), count(2))):
    case(name, [load("create", 5)], None, *args, fails=reason)
case("bad-base", [load("create", 5, output={"path": "/Ps"})], None, count(2),
     fails='the generated bucket name "Ps-0" is not a valid bucket name')
case("no-base", [load("create", 5, output={"path": ""})], None, count(2),
     fails="requires item.output.path to name a base bucket")
case("copied-objects", [load("create", 5, input=OLD)], None, count(2), objects=steps.mixes.stored(5),
     fails="the bucket count applies only to newly generated objects")


# v5's command gives the set to the engine as settings, and its scripts know how many buckets there are.
for name, params, *args in (
        ("mixed-command", {"WorkloadType": "mixed", "Duration": "2s", "SeedCount": 20, "GetDistrib": 45, "StatDistrib": 30,
                           "PutDistrib": 15, "DeleteDistrib": 10, "BucketCount": 3}, count(3)),
        ("verified-command", {"WorkloadType": "write-verify", "ObjectCount": 60, "BucketCount": 3}, count(3), *SERIAL),
        ("verified-command-with-names", {"WorkloadType": "write-verify", "ObjectCount": 60, "BucketNames": ["c", "a", "b"]},
         listed("c", "a", "b"), *SERIAL)):
    case(name, [{"load": {"op": {"type": "create"}}}], [], *args)
    CASES[name]["params"] = {"Threads": 4, "Bucket": "fixture", "Label": "pair", "ObjectSize": "10KB", "RunID": 77,
                             "BaseTimestamp": verification.STAMP, "Cleanup": True, "IntegrityMaxConsoleFailures": 20, **params}


class Storage(buckets.Storage):
    def do_PUT(self):
        path = self.target()[0]
        last = self.server.mode.get(REFUSED)
        if last and path.count("/") > 1 and path.endswith(last):
            self.receive()
            return self.reply(403, b"<Error/>")
        return super().do_PUT()


class Pair(steps.Pair):
    handler = Storage

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def target(self, server):
        return [*super().target(server), *self.case["args"]]

    def engine(self, native):
        there, replies = self.case["has"]
        self.case["mode"] = Has(there, replies)
        found = super().engine(native)
        if "params" in self.case:
            # Other comparisons look at the rest of these steps.
            found["steps"] = {name: {key: value for key, value in step.items() if "bucket" in key} | {"told": step["told"]}
                              for name, step in found["steps"].items()}
        return found

    def script(self, directory, staged):
        # v5's own generator writes some of them.
        if "params" in self.case:
            steps.mixes.Pair.script(self, directory, staged)
        else:
            super().script(directory, staged)

    def asked(self, server):
        seen = [(kind, path) for kind, path, _ in server.log if isinstance(path, str)]
        objects = [(kind, self.short(path)) for kind, path in seen if path.count("/") > 1 and not kind.endswith(" AT")]
        found = {"asked about": sorted({entry for entry in seen if entry[0].endswith(" BUCKET")}),
                 "there": sorted(server.mode.there), "requests": sorted(objects), "left": sorted(map(self.short, server.objects))}
        if self.is_timed():
            # Time and chance decide the rest.
            found["requests"] = sorted({(kind, path.split("/")[1]) for kind, path in objects})
        return found

    def is_timed(self):
        return "Duration" in self.case.get("params", ())

    def short(self, path):
        """The native names of a weighted step have a part that no other run has."""
        return re.sub(r"/[0-9a-z]+-(\d+)$", r"/\1", path) if self.case["kind"] == "Weighted" else path

    def step(self, step, places):
        found = super().step(step, places)
        for name in TOTAL, STEADY:
            if (step / name).exists():
                with (step / name).open(newline="") as f:
                    rows = list(csv.DictReader(f))
                found[f"{name} header"] = list(rows[0])
                found[name] = {i: {key: row[key] for key in KEPT} for i, row in enumerate(rows)}
                if name == TOTAL and self.is_timed():
                    continue
                if name == TOTAL:
                    for i, row in enumerate(rows):
                        found[name][i] |= {key: row[key] for key in COUNTS}
                    continue
                # Time decides whether there is a steady window, and how many operations are in it.
                with (step / "metrics.steady.total.csv").open(newline="") as f:
                    windows = {row["OpType"]: row for row in csv.DictReader(f)}
                found["bucket windows agree"] = [[row[key] == windows[row["OpType"]][key] for key in WINDOW] for row in rows]
        lines = [line.split(" | ") for line in (step / "messages.log").read_text().splitlines()
                 if "target bucket" in line or "bucket-metrics" in line]
        nodes = lambda found: f"{found[1]}={found[2].count(', ') + 1} nodes"
        found["told"] = [(row[1], re.sub(r"\b(expected|received)=\[([^]]+)\]", nodes, row[-1])) for row in lines]
        # Native checks what it only uses first, so that it creates nothing if that is missing.
        found["told"].sort(key=lambda line: "using existing" not in line[1])
        return found


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    fails = pair.case["fails"]
    if java["failed"] != bool(fails):
        found.append(f"Java: expected {'a' if fails else 'no'} failure")
    found += [f"{who}: the reason is not {fails!r}" for who, output in (("Java", java_output), ("native", native_output))
              if fails and fails not in output]
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
