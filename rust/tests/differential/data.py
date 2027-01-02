"""Compare what v5 and the native binary do to the data of objects, and whether each can verify the objects of the other.

Both engines run the same script against the server of `tests/data.py`, which
changes its objects as the requests say. Where chance chooses the cells of an
object, only their number has to agree. After that, each engine reads the objects
that the other one has left, with the item list of the other one, and has to
find nothing wrong.
"""

import collections
import copy
import csv
import importlib.util
import json
import threading
from pathlib import Path

import verification

# Another module of `tests` has this name too.
spec = importlib.util.spec_from_file_location("mixes", Path(__file__).with_name("mixed.py"))
mixes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixes)

import data  # noqa: E402
import integrity  # noqa: E402

CASES = {}


def step(op, n=None, *, count=0, random=None, fixed=None, verify=False, again=False, renew=False):
    """A step on the objects that the step before it has listed, or on `n` new ones."""
    ranges = ({"random": random} if random else {}) | ({"fixed": fixed} if fixed else {})
    recycle = {"mode": True} | ({"content": {"update": True}} if renew else {}) if again else {}
    about = {"data": ({"ranges": ranges} if ranges else {}) | ({"verify": True} if verify else {})}
    return {"load": {"op": {"type": op} | ({"limit": {"count": n or count}} if n or count else {}) | ({"recycle": recycle} if again else {})},
            "item": about}


def case(name, *steps, done, chance=False, nodes=1, size="10000B", more=None, damage=None, source=False, threads=4, java=None):
    """`done` has the successes and failures of each step. By `chance`, the two engines leave other data. `java` has those
    of v5 if its item list does not say what the objects have. Then only the objects of the native binary are right."""
    CASES[name] = {"steps": steps, "done": done, "chance": chance, "nodes": nodes, "size": size, "data": more or {}, "damage": damage,
                   "source": source, "threads": threads, "java": java}


NEW, CHECK = step("create", 20), step("read", verify=True)
FINE = (20, 0)
case("fixed-ranges", NEW, step("update", fixed=["0-99", "5000-5999", "-10"]), CHECK, done=[FINE] * 3)
case("one-fixed-range", NEW, step("update", fixed=["9000-"]), CHECK, done=[FINE] * 3)
case("units", NEW, step("update", fixed=["1KB-2KB"]), step("read", fixed=["1KB-2KB"], verify=True), done=[FINE] * 3)
case("longer", NEW, step("update", fixed=["-100-"]), CHECK, step("update", fixed=["-1KB-"]), CHECK, done=[FINE] * 5)
case("whole-objects", NEW, step("update"), CHECK, done=[FINE] * 3)
case("small-objects", NEW, step("update"), CHECK, done=[FINE] * 3, size="1B")
case("random-cells", NEW, step("update", random=3), CHECK, done=[FINE] * 3, chance=True)
case("all-cells", NEW, step("update", random=14), CHECK, done=[FINE] * 3)
case("more-layers", NEW, step("update", random=9), step("update", random=9), step("update", random=9), CHECK, done=[FINE] * 5, chance=True)
# v5 writes the data of one layer, and lists the cells that had another one before.
case("whole-objects-after-cells", NEW, step("update", random=5), step("update"), CHECK, done=[FINE] * 4, java=[FINE] * 3 + [(0, 20)])
case("repeated-cells", NEW, step("update", count=300, random=4, again=True), CHECK, done=[FINE, (300, 0), FINE], chance=True)
# v5 lists the content that each object would have got next, and with that every operation.
case("new-content", step("create", 200, again=True, renew=True), done=[(200, 0)], java=[(200, 0)])
case("new-content-of-updates", NEW, step("update", count=200, again=True, renew=True), CHECK, done=[FINE, (200, 0), FINE],
     java=[FINE, (200, 0), (0, 200)])
case("fixed-reads", NEW, step("read", fixed=["5000-5999", "0-99", "-10"]), step("read", fixed=["256-"], verify=True),
     done=[FINE] * 3)
# v5 takes what separates the ranges in an answer for data of the object.
case("verified-parts", NEW, step("read", fixed=["0-99", "5000-5999"], verify=True), step("read", random=4, verify=True),
     done=[FINE] * 3, java=[FINE, (0, 20), (0, 20)])
case("random-reads", NEW, step("update", random=5), step("read", random=4), step("read", random=1, verify=True), done=[FINE] * 4, chance=True)
case("damage", NEW, CHECK, step("read"), done=[FINE, (17, 3), FINE],
     damage=lambda n, path, data, meta: (b"x" + data[1:], meta) if n in (2, 9, 20) else None)
case("other-data", NEW, step("update", random=3), CHECK, done=[FINE] * 3, chance=True, more={"input": {"seed": "12345abcde"}})
case("small-layers", NEW, step("update", random=3), CHECK, done=[FINE] * 3, chance=True, more={"input": {"layer": {"size": "1KB"}}})
case("data-of-a-file", NEW, step("update", fixed=["100-4999"]), step("update", random=3), CHECK, done=[FINE] * 4, chance=True, source=True)
case("compressible-data", NEW, step("update", random=6), CHECK, done=[FINE] * 3, chance=True, more={"input": {"compressibility": 0.5}})
# The layers of a file have no zeros of their own.
case("compressible-data-of-a-file", NEW, step("update", random=6), step("update", random=12), CHECK, done=[FINE] * 4, chance=True, source=True,
     more={"input": {"compressibility": 0.5}})
case("workers", NEW, step("update", random=6), CHECK, done=[FINE] * 3, chance=True, nodes=2)


def lists(path):
    with path.open(newline="") as f:
        return sorted(csv.reader(f))


class Pair(mixes.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def go_through(self, native, place, steps, objects, old=None, damage=None):
        """Run these steps. The first one can have an `old` list."""
        case, directory = self.case, self.work / place
        staged = directory / "staged"
        staged.mkdir(parents=True)
        if old:
            (staged / "old.csv").write_text(old)
        more = copy.deepcopy(case["data"])
        if case["source"]:
            # The same for everybody.
            (staged / "source").write_bytes(bytes(i * i % 251 for i in range(3000)))
            more.setdefault("input", {})["file"] = "STAGED/source"
        script, before = "", "STAGED/old.csv" if old else None
        for i, settings in enumerate(steps):
            settings = copy.deepcopy(settings)
            settings["load"]["step"] = {"id": f"pair-{i}"}
            item = settings["item"]
            item["data"] = more | {"size": case["size"]} | item["data"]
            if before:
                item["input"] = {"file": before}
            if settings["load"]["op"]["type"] != "read":
                before = f"OUT/list{i}.csv"
                item["output"] = {"file": before} | ({"path": "/fixture"} if settings["load"]["op"]["type"] == "create" else {})
            settings["storage"] = {"driver": {"limit": {"concurrency": case["threads"]}}}
            script += f"Load.config({json.dumps(settings)}).run();\n"
        there = staged if native else Path("/tmp/staged")
        home = directory / "out" if native else Path("/tmp/out")
        source = directory / "scenario.js"
        source.write_text(script.replace("STAGED", str(there)).replace("OUT", str(home)))
        server = integrity.Server(copy.deepcopy(objects), "", False, damage, data.Storage, self.options.gateway)
        server.sorts = native
        with server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={integrity.SECRET}", "--storage-auth-version=4", "--item-naming-type=serial",
                    "--item-naming-seed=5", "--item-naming-radix=10"]
            try:
                code = self.native(home, source, args) if native else self.java(directory, source, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        found = {"failed": code != 0, "done": [], "bytes": []}
        for i in range(len(steps)):
            with (directory / f"out/log/pair-{i}/metrics.total.csv").open(newline="") as f:
                (row,) = csv.DictReader(f)
            found["done"].append((int(row["CountSucc"]), int(row["CountFail"])))
            found["bytes"].append(int(row["Size"]))
        made = {path.name: lists(path) for path in sorted((directory / "out").glob("list*.csv"))}
        return found, made, server

    def engine(self, native):
        place = "native" if native else "java"
        found, made, server = self.go_through(native, place, self.case["steps"], {}, damage=self.case["damage"])
        expected = self.case["done"] if native else self.case["java"] or self.case["done"]
        assert found["done"] == expected, (place, found, self.output[-2000:])
        # An engine cannot know which cells another one has chosen.
        cells = lambda text, size: len(text.split(","))
        requests = [(kind, path, text) for kind, path, text in server.log if kind in ("UPDATE", "RANGES")]
        sizes = {path: len(versions[-1][1]) for path, versions in server.objects.items()}
        for kind, path, text in requests:
            data.spans(text.removeprefix("bytes="), sizes[path])
        by_chance = self.case["chance"]
        # v5 also counts what separates the ranges.
        parts = [len(step["item"]["data"].get("ranges", {}).get("fixed", [])) for step in self.case["steps"]]
        found["bytes"] = [None if n > 1 and step["load"]["op"]["type"] == "read" else size
                          for n, step, size in zip(parts, self.case["steps"], found["bytes"])]
        found["requests"] = sorted((kind, path, cells(text, 0) if by_chance else text) for kind, path, text in requests)
        found["sent"] = dict(collections.Counter(kind for kind, *_ in server.log))
        found["lists"] = {name: [row[:3] + ([] if by_chance else row[3:]) for row in rows] for name, rows in made.items()}
        if any(step["load"]["op"].get("recycle") for step in self.case["steps"]):
            # v5 takes the objects in the order in which they come back.
            found["requests"] = sorted((kind, size) for kind, _, size in found["requests"])
        if by_chance:
            del found["bytes"]
        else:
            found["objects"] = {path: integrity.sha(versions[-1][1]) for path, versions in server.objects.items()}
        self.left[place] = server.objects, "".join(",".join(row) + "\n" for row in made[max(made)])
        return found

    def verify(self, native, other):
        """Read what the other engine has left."""
        objects, old = self.left[other]
        found, _, _ = self.go_through(native, f"{other}-read", [CHECK], objects, old=old)
        n = len(old.splitlines())
        return [] if found["done"] == [(n, 0)] else [f"the objects of {other}: {found['done']} of {n}"]


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    pair.left = {}
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    found = [text for _, text in verification.differences(java, native)] if not pair.case["java"] else []
    for by_native, other in ((True, "java"), (False, "native")):
        wrong = pair.verify(by_native, other) if other == "native" or not pair.case["java"] else []
        found += wrong + ([pair.output[-3000:]] if wrong and options.verbose else [])
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
