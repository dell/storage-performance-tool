"""Compare mixed steps of v5 and the native binary.

Both engines run the same script against the server of `tests/mixed.py`, which
notes every request. A step that ends after a number of operations has to come
to the same numbers, files and lines. One that v5's own generator wrote for a
duration has to leave the same files, and nothing on the server.
"""

import collections
import copy
import csv
import json
import re
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "rust/tests")]

import integrity  # noqa: E402
import mixed  # noqa: E402
import run  # noqa: E402
import verification  # noqa: E402
from integrity import SECRET  # noqa: E402

ALL = {"get": 45, "put": 15, "delete": 10, "stat": 30}
# v5 writes these for steps of every kind, native ones do not.
GENERIC = ("scatter the items from", "slice the item input", "Items input \"", "load step client started",
           "step slices done", "ops total", "of the output items data", "step service is resolved",
           # Whether the last second of a step has begun when it is asked to go on is a matter of chance.
           "further resuming is not available")
CASES = {}


def stored(n):
    """Objects of one size, since chance decides which of them are read."""
    return {f"/fixture/o{i:03}": [("", bytes(5000), {})] for i in range(n)}


def case(name, weights, count, objects=None, pool=0, deletes=None, threads=4, mode="", fails=False, limits=None,
         chance=False, nodes=1, appended=()):
    """The first `pool` objects are read, and those in the slice `deletes` are deleted. `fails` can be v5's reason. If
    the queue of objects to delete can run empty, `chance` decides how many operations there are of each kind. The
    step also gets the `appended` loads."""
    CASES[name] = {"weights": {"get": 0, "put": 0, "delete": 0, "stat": 0} | weights, "count": count,
                   "objects": objects or {}, "pool": pool, "deletes": deletes, "threads": threads, "mode": mode,
                   "fails": fails, "limits": limits or {}, "chance": chance, "nodes": nodes, "appended": appended}


case("shares", ALL, 1000, stored(150), 50, slice(50, 150))
case("two-rounds", ALL, 2000, stored(230), 30, slice(30, 230), threads=16)
case("shares-on-workers", ALL, 2000, stored(250), 50, slice(50, 250), nodes=2)
case("uneven-shares", {"get": 1, "put": 1, "stat": 1}, 1000, stored(10), 10)
case("only-reads", {"get": 70, "stat": 30}, 1000, stored(10), 10)
case("refused-writes", {"get": 40, "put": 60}, 1000, stored(10), 10, mode="refuse-some")
case("first-in-first-out", {"put": 60, "delete": 40}, 200, stored(3), 0, slice(0, 3), threads=1, chance=True)
case("no-inventory-to-delete", {"put": 90, "delete": 10}, 300, chance=True)
case("rate-is-ignored", {"get": 50, "put": 50}, 1000, stored(5), 5, limits={"rate": 5})
# The last load counts. It neither gets the settings of the one before nor changes the step.
case("appended-loads", {"get": 50, "put": 50}, 1000, stored(5), 5, appended=(
    {"load": {"op": {"weights": {"put": 200}, "limit": {"count": 300}}}, "item": {"output": {"path": "/elsewhere"}}},
    {"load": {"op": {"weights": {"get": 150}}, "step": {"id": "other", "limit": {"time": "1s"}}}}))
case("no-pool", ALL, 100, fails=True)
case("empty-pool", ALL, 100, stored(1), slice(0, 0), fails="the items file has no items")
case("empty-deletes", ALL, 100, stored(3), 3, slice(0, 0), fails=True)
case("one-operation", {"get": 100}, 100, stored(3), 3, fails=True)
for name, more in {
        "seeded": {}, "seeded-cleanup": {"Cleanup": True},
        "never-deletes": {"Cleanup": True, "GetDistrib": 50, "StatDistrib": 20, "PutDistrib": 30, "DeleteDistrib": 0},
}.items():
    CASES[name] = {"objects": {}, "mode": "", "fails": False, "chance": False, "nodes": 1, "params": {
        "WorkloadType": "mixed", "Threads": 4, "Bucket": "fixture", "Label": "pair", "ObjectSize": "10KB",
        "BaseTimestamp": verification.STAMP, "Duration": "2s", "SeedCount": 20, "GetDistrib": 45, "StatDistrib": 30,
        "PutDistrib": 15, "DeleteDistrib": 10, **more}}


class Pair(verification.Pair):
    handler = mixed.Storage
    service = integrity.Server

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def native(self, home, script, args):
        if self.case["nodes"] == 1:
            return super().native(home, script, args)
        with integrity.fleet(home, self.case["nodes"]) as workers:
            return super().native(home, script, [*args, *workers.args])

    def java(self, directory, script, args):
        others = [f"{self.options.network}-{self.name}-{i}" for i in range(1, self.case["nodes"])]
        try:
            for name in others:
                run.docker("run", "-d", "--pull=never", "--name", name, "--network", self.options.network, "-e",
                           "SPT_JAVA_OPTS=-Xms64m -Xmx512m -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2",
                           run.IMAGE, "--run-node=true")
            until = time.monotonic() + 40
            while any(b'Service "load/step/manager" started' not in self.output_of(name) for name in others):
                assert time.monotonic() < until, "a worker does not start"
                time.sleep(0.2)
            more = ["--load-step-node-addrs=" + ",".join(others)] if others else []
            return super().java(directory, script, [*args, *more])
        finally:
            for name in others:
                run.docker("rm", "-f", name, check=False)

    def target(self, server):
        return [f"--storage-net-node-addrs={self.options.gateway}", f"--storage-net-node-port={server.server_port}"]

    def output_of(self, name):
        result = run.docker("logs", name, check=False)
        return result.stdout + result.stderr

    def script(self, directory, staged):
        case = self.case
        if "params" in case:
            self.go("TestGenerate", directory, {"Params": case["params"]})
            return
        names = sorted(case["objects"])
        op = {"weights": case["weights"], "limit": {"count": case["count"], **case["limits"]}}
        item = {"data": {"size": "10KB"}, "output": {"path": "/fixture"}}
        pool = slice(case["pool"]) if isinstance(case["pool"], int) else case["pool"]
        for name, part in (("pool", pool if case["pool"] else None), ("deletes", case["deletes"])):
            if part is None:
                continue
            rows = "".join(f"{key},0,{len(case['objects'][key][-1][1])},0/0\n" for key in names[part])
            (directory / f"staged/{name}.csv").write_text(rows)
            if name == "pool":
                item["input"] = {"file": f"{staged}/pool.csv"}
            else:
                op["delete"] = {"input": {"file": f"{staged}/deletes.csv"}}
        config = {"item": item, "load": {"op": op, "step": {"id": "pair-mixed"}},
                  "storage": {"driver": {"limit": {"concurrency": case["threads"]}}}}
        loads = "".join(f".append({json.dumps(load)})" for load in case["appended"])
        (directory / "scenario.js").write_text(f"MixedLoad.config({json.dumps(config)}){loads}.run();\n")

    def engine(self, native):
        directory = self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        home = directory / "out" if native else Path("/tmp/out")
        self.script(directory, directory / "staged" if native else Path("/tmp/staged"))
        case = self.case
        handler = type("Handler", (self.handler,), {"directory": directory})
        server = self.service(copy.deepcopy(case["objects"]), case["mode"], False, case.get("damage"), handler,
                              self.options.gateway)
        self.server = server
        with server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={SECRET}", "--storage-auth-version=4"]
            script = directory / "scenario.js"
            try:
                code = self.native(home, script, args) if native else self.java(directory, script, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        log = directory / "out/log"
        steps = sorted(path for path in log.iterdir() if path.name.startswith("pair-")) if log.exists() else []
        places = {str(home): "HOME", "/tmp/staged": "STAGED", str(directory / "staged"): "STAGED"}
        self.log = "".join(log.read_text() for step in steps if (log := step / "errors.log").exists())
        found = {"failed": code != 0, **self.asked(server)}
        if not case["fails"]:
            found["steps"] = {step.name: self.step(step, places) for step in steps}
        if "params" not in case and not case["fails"]:
            self.balance(server, found)
        for name, step in found.get("steps", {}).items() if native else ():
            if "-cleanup-" in name:  # A DELETE step of v5 does not account for its operations.
                step["files"] = [name for name in step["files"] if not name.startswith("operation.lifecycle.")]
                step.pop("operation.lifecycle.csv header"), step.pop("operation.lifecycle.csv operations")
        return found

    def balance(self, server, found):
        """The numbers of a step have to fit together, whatever they are."""
        step, case = found["steps"]["pair-mixed"], self.case
        done = {row["OpType"]: (int(row["CountSucc"]), int(row["CountFail"])) for row in step["metrics.total.csv"]}
        created, deleted = done.get("CREATE", (0, 0)), done.get("DELETE", (0, 0))
        assert sum(map(sum, done.values())) == case["count"], done
        assert len(server.objects) == len(case["objects"]) + created[0] - deleted[0], (done, len(server.objects))
        assert step.get("put-remaining.csv rows", 0) == created[0], (done, step)
        if case["chance"]:
            del found["left"], step["put-remaining.csv rows"]
            for row in step["metrics.total.csv"]:
                del row["CountSucc"], row["Size"]

    def asked(self, server):
        """What the server saw, without the names and the order that chance decides."""
        kinds = collections.Counter(kind for kind, *_ in server.log)
        paths = {kind: [path for k, path, _ in server.log if k == kind] for kind in ("GET", "HEAD", "DELETE", "PUT")}
        given = set(self.case["objects"])
        found = {"versions": sorted({(kind, version) for kind, _, version in server.log}),
                 "read others": sorted(set(paths["GET"] + paths["HEAD"]) - given) if given else [],
                 "left": len(server.objects)}
        if "params" in self.case:
            created = paths["PUT"]
            # Only the seeds are read, and the mix deletes its own objects, the oldest first.
            found |= {"read others": sorted(set(paths["GET"] + paths["HEAD"]) - set(created[:20])),
                      "kinds": sorted(kinds), "left": len(server.objects) > 0}
            return found
        queue = sorted(given)[self.case["deletes"] or slice(0, 0)] + paths["PUT"]
        found["given deleted"] = sorted(set(paths["DELETE"]) & given)
        if self.case["threads"] == 1:
            found["in order"] = paths["DELETE"] == queue[:len(paths["DELETE"])]
        shared = "PUT" not in kinds or "DELETE" not in kinds or (self.case["deletes"] and "shares" in self.name)
        found["kinds"] = dict(kinds) if shared or not kinds["DELETE"] else sorted(kinds)
        return found

    def step(self, step, places):
        """The files of a step without what any two runs differ in."""
        timed = "params" in self.case
        # Only native steps account for every operation in a file of its own.
        found = {"files": sorted(path.name for path in step.iterdir() if path.name != "custody.json" and
                                 (self.case["nodes"] == 1 or ".node-" not in path.name))}
        table = lambda name: list(csv.DictReader((step / name).read_text().splitlines()))
        for name in ("metrics.csv", "metrics.total.csv", "metrics.steady.total.csv", "operation.lifecycle.csv"):
            if not (step / name).exists():
                continue
            text = (step / name).read_text().splitlines()
            found[f"{name} header"] = text[0]
            rows = table(name)
            found[f"{name} operations"] = list(dict.fromkeys(row.get("OpType") for row in rows))
            if name == "metrics.csv":  # v5 has no fixed order here.
                found[f"{name} operations"].sort()
            if name == "metrics.total.csv":
                kept = ("OpType", "Concurrency", "NodeCount", "CountFail") + (() if timed else ("CountSucc", "Size"))
                found[name] = [{key: row[key] for key in kept} for row in rows]
        if (step / "result.xml").exists():
            text = (step / "result.xml").read_text()
            found["result.xml"] = re.findall(r"<(\w+)", text), re.findall(r'operation="(\w+)"', text)
        if (step / "put-remaining.csv").exists():
            rows = [row.split(",") for row in (step / "put-remaining.csv").read_text().splitlines()]
            # v5 hands the object to the DELETE queue first, and while that builds the request its name has no path.
            named = [row for row in rows if "/" in row[0] or "native" in step.parts]
            found["put-remaining.csv"] = sorted({(len(row), row[0].split("/")[1], *row[2:]) for row in named})
            if not timed:
                found["put-remaining.csv rows"] = len(rows)
        for name in ("messages.log", "errors.log"):
            # The first node of v5 is the controller too, and has only one log.
            logs = [step / name.replace(".log", ".node-000.log")] if self.case["nodes"] > 1 else []
            lines = [line for log in (*logs, step / name) if log.exists() for line in log.read_text().splitlines()]
            lines = [line for line in lines if "Mixed" in line and not any(text in line for text in GENERIC)]
            found[name] = [self.line(line.split(" | ", 4), places, timed or self.case["chance"]) for line in lines]
        return found

    def line(self, row, places, varies):
        text = " | ".join(row[1:3] + row[4:])
        for place, name in places.items():
            text = text.replace(place, name)
        # Each node of v5 reads a copy, and native workers get their share from the controller.
        text = re.sub(r"(items from) (/tmp/spt/\d+|STAGED/\w+\.csv|HOME/\S+|the controller)$", r"\1 FILE", text)
        return re.sub(r"all \d+ items", "all N items", text) if varies else text


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != bool(pair.case["fails"]):
        found.append(f"Java: expected {'a' if pair.case['fails'] else 'no'} failure")
    if pair.case["fails"]:
        reason = re.search(r"MixedLoad[: ][^)]*", native_output)
        given = pair.case["fails"] if isinstance(pair.case["fails"], str) else reason and reason[0]
        if not reason or given not in java_output:
            found.append(f"the native reason is not that of v5: {reason and reason[0]!r}")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
