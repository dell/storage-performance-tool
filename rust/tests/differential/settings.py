"""Compare what v5 and the native binary do after failures, at the end of a step and with their lists.

Both engines run the same script against the server of `tests/settings.py`, which
fails the same attempts for both. So each object has to get as many requests from
them, and the metrics, lists and objects have to be the same afterwards.
"""

import csv
import importlib.util
import json
import threading
from collections import Counter
from pathlib import Path

import verification  # Puts the directory of the next one before this one.

import integrity  # isort: skip


def other(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


here = Path(__file__).resolve()
mixes = other("mixes", here.with_name("mixed.py"))
faulty = other("faulty", here.parent.parent / "settings.py")
Faults, chosen = faulty.Faults, faulty.chosen

CASES = {}


def load(op, count=0, *, retry=None, again=False, time=None, listed=True, out=True, size="1000B", **more):
    """With `listed` it has the objects of the case. `retry` is how often it tries an operation again."""
    op = {"type": op} | ({"limit": {"count": count}} if count else {}) | ({"retry": True, "retryLimit": retry} if retry is not None else {})
    op |= {"recycle": {"mode": True}} if again else {}
    for key, value in more.items():
        op[key] = op.get(key, {}) | value if isinstance(value, dict) else value
    item = {"data": {"size": size}, "output": {"path": "/fixture"} | ({"file": "OUT/list.csv"} if out else {})}
    item |= {"input": {"file": "STAGED/in.csv"}} if listed else {}
    return {"load": {"op": op, "step": {"limit": {"time": time} if time else {}}}, "item": item}


def case(name, *loads, faults=lambda method, path, n: None, objects=30, done=None, args=(), ordered=True, several="Pipeline", timed=False):
    """`done` has the successes and failures of each load, or is not given if these are a matter of chance. Then nothing
    else is compared than the end. Without `ordered`, this is so for which object gets how many requests. A `timed` step
    only ends early if it stops by itself."""
    CASES[name] = {"loads": loads, "faults": faults, "objects": faulty.stored(objects) if objects else {}, "done": done, "nodes": 1,
                   "args": args, "ordered": ordered, "several": several, "timed": timed}


twice = lambda kind: lambda method, path, n: kind if n < 2 and chosen(path) else None
always = lambda kind: lambda method, path, n: kind if chosen(path, 5) else None
paths = [f"/fixture/o{i:03}" for i in range(30)]
bad = sum(chosen(path, 5) for path in paths)
assert bad

for op in "read", "stat", "delete", "update":
    case(f"{op}s", load(op, retry=5), faults=twice(503), done=[(30, 0)])
case("creates", load("create", 30, retry=5, listed=False), objects=0, faults=twice(500), done=[(30, 0)])
case("lost-connections", load("read", retry=5), faults=twice("cut"), done=[(30, 0)])
for status in 500, 501, 502, 503, 504, 505, 507, 413, 414, 400, 403, 404, 405, 408, 409, 411, 412, 416, 429:
    case(f"status-{status}", load("read", retry=2), faults=always(status), done=[(30 - bad, bad)])
case("no-more-attempts", load("read", retry=0), faults=always(503), done=[(30 - bad, bad)])
case("without-it", load("read"), faults=always(503), done=[(30 - bad, bad)])
case("recycled", load("read", 100, retry=5, again=True), faults=twice(503), done=[(100, 0)], ordered=False)
case("with-a-rate", load("read", retry=5, limit={"rate": 50}), faults=twice(503), done=[(30, 0)])
chain = [load("create", 30, retry=5, listed=False, out=False), load("read", retry=5, listed=False, out=False), load("delete", retry=5, listed=False)]
case("pipeline", *chain, objects=0, faults=lambda method, path, n: 503 if n < 2 and chosen(method + path) else None, done=[(30, 0)] * 3)

case("every-success", load("read", 47, again=True, output={"duplicates": True}), objects=5, done=[(47, 0)], ordered=False)
case("each-object", load("read", 47, again=True), objects=5, done=[(47, 0)], ordered=False)
case("nothing-comes-twice", load("read", output={"duplicates": True}), done=[(30, 0)])
last = lambda method, path, n: 6.0 if int(path[-3:]) >= 26 else None
case("left-at-the-end", load("read", time="3s", wait={"finish": False}), faults=last, done=[(26, 0)])
case("all-done", load("read", wait={"finish": False}), faults=lambda *_: 0.05, done=[(30, 0)])
case("other-order", load("read", shuffle=True), args=["--load-batch-size=10"], done=[(30, 0)])
case("new-ones-in-another-order", load("create", 30, listed=False, shuffle=True), objects=0, args=["--load-batch-size=10"], done=[(30, 0)])


class Breaks:
    """The storage breaks after some time. Each run has one of its own."""

    def __init__(self):
        self.seen = 0

    def __call__(self, method, path, n):
        self.seen += 1
        return 503 if self.seen > 800 and self.seen % 10 else 0.005


case("more-failures-than-successes", load("create", time="30s", listed=False, out=False, limit={"fail": {"rate": True, "count": 1000000}}), objects=0,
     faults=Breaks, args=["--load-batch-size=128"], timed=True)
case("too-many-failures", load("create", time="30s", listed=False, out=False, limit={"fail": {"count": 50}}), objects=0, faults=Breaks,
     args=["--load-batch-size=128"], timed=True)


class Pair(mixes.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def engine(self, native):
        case, directory = self.case, self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        (directory / "staged/in.csv").write_text("".join(f"{path},0,{len(each[-1][1])},0/0\n" for path, each in case["objects"].items()))
        common = json.dumps({"load": {"step": {"id": "pair"}}, "storage": {"driver": {"limit": {"concurrency": 4}}}})
        texts = [json.dumps(one) for one in case["loads"]]
        if len(texts) > 1:
            script = f"{case['several']}Load.config({common})" + "".join(f".append({text})" for text in texts) + ".run();\n"
        else:
            script = f"Load.config({common}).config({texts[0]}).run();\n"
        home = directory / "out" if native else Path("/tmp/out")
        source = directory / "scenario.js"
        source.write_text(script.replace("STAGED", str(directory / "staged" if native else "/tmp/staged")).replace("OUT", str(home)))
        faults = case["faults"]
        faults = Faults(faults() if faults is Breaks else faults)
        server = faulty.Run.service(dict(case["objects"]), faults, False, None, faulty.Run.storage, self.options.gateway)
        with server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={integrity.SECRET}", "--storage-auth-version=4", "--item-naming-type=serial", "--item-naming-radix=10",
                    "--item-naming-seed=99", *case["args"]]
            try:
                code = self.native(home, source, args) if native else self.java(directory, source, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        return self.found(directory, server, code, native)

    def found(self, directory, server, code, native):
        case, step = self.case, directory / "out/log/pair"
        with (step / "metrics.total.csv").open(newline="") as f:
            totals = list(csv.DictReader(f))
        done = [(int(row["CountSucc"]), int(row["CountFail"])) for row in totals]
        if case["timed"]:
            return {"failed": code != 0, "ends early": float(totals[0]["StepDuration[s]"]) < 20, "has both": min(done[0]) > 0}
        assert done == case["done"], ("native" if native else "java", done, self.output[-2000:])
        lives, file = [], step / "operation.lifecycle.csv"
        # v5 only has it for some operations.
        if file.exists():
            with file.open(newline="") as f:
                lives = list(csv.DictReader(f))
        attempts = server.mode.seen
        rows = Counter()
        for path in (directory / "out").glob("list.csv"):
            with path.open(newline="") as f:
                rows.update(tuple(row) for row in csv.reader(f))
        return {
            "failed": code != 0, "done": done, "bytes": [int(row["Size"]) for row in totals], "requests": sum(attempts.values()),
            # Which of them comes once more is a matter of chance.
            "objects": sorted((kind, path, n if case["ordered"] else None) for (kind, path), n in attempts.items()),
            "list": sorted(rows) if not case["ordered"] else sorted(rows.items()), "rows": sum(rows.values()),
            "unresolved": sum(int(row["unresolved"]) for row in lives),
            "stored": sorted((path, integrity.sha(each[-1][1])) for path, each in server.objects.items()),
        }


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
