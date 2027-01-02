"""Compare standalone deletes of v5 and the native binary.

Both engines run the same script against the server of `tests/deletes.py`,
which gives both the same wrong answers. They have to send the same requests
and to leave the same evidence, row by row. Only times may differ, and where a
limit ends a step early, chance decides the numbers.
"""

import collections
import copy
import csv
import importlib.util
import json
import re
import shutil
import time
from pathlib import Path

import verification

spec = importlib.util.spec_from_file_location("staged", Path(__file__).with_name("stages.py"))
staged = importlib.util.module_from_spec(spec)
spec.loader.exec_module(staged)

import deletes  # noqa: E402  (this file is not found, because the path to the other one comes first)
from deletes import AFTER, BEFORE, BOTH, budget, held, refuse, told  # noqa: E402

CASES = {}
# v5 gives its workers 100 ms for their first counters, and sends nothing if one of them is later.
LATE = "failed-object counters are unavailable from a participant"


def case(name, objects, batch, damage=None, gone=(), code=0, refused=False, chance=False, threads=2, nodes=1, limits=None,
         budget=budget(100), op=None, **settings):
    """The list also names the objects that are `gone`."""
    CASES[name] = {"listed": objects, "objects": {path: held for path, held in objects.items() if path not in gone},
                   "batch": batch, "damage": damage, "code": code, "fails": refused, "chance": chance, "threads": threads,
                   "nodes": nodes, "limits": limits, "budget": budget, "op": op or {}, "settings": settings, "mode": ""}


SIX, SEVEN, MANY = held(6), held(7), held(2000)
BUCKETS = held(4, "/fixture/o") | held(2, "/other/o") | held(3, "/third/o")
VERSIONS = {f"/fixture/v{i}": [(f"id-{i}-{n}", b"x" * n, {}) for n in range(1, 4)] for i in range(4)}
KEYS = ["a&b<c>\"d'", "é/ü", "trailing ", " leading", "a,b", "a\"b", "+%2B", "a?b#c", "tab\there", "-", "x//y", "😀"]
ODD = {f"/fixture/{key}": [("", b"x", {})] for key in KEYS}


def no(op, n, path, version):
    return ("InternalError", "") if op == "POST" else 403 if op == "DELETE" else None


def wrong(change):
    """In the last answer, because v5 can have more requests on their way when it stops."""
    return lambda op, n, entries, version: change(entries) if op == "ANSWER" and n == 2 else None


def draining(op, n, path, version):
    """Only the first of four requests fails, after the last one of a second has begun and before the others end."""
    if op == "DELETE":
        time.sleep(1.8 if n == 1 else 2.8)
    return 403 if op == "DELETE" and n == 1 else None


def head(kind):
    return lambda op, n, path, version: kind if op == "HEAD" and path.endswith("1") else None


case("complete", SEVEN, 3, **BOTH)
case("one-by-one", SEVEN, 1, **BOTH)
case("one-request", SEVEN, 1000, **AFTER)
case("no-looks", SEVEN, 3)
case("partial", SEVEN, 3, refuse("4"), **BOTH)
case("refused-one-by-one", SEVEN, 1, lambda op, n, path, version: 403 if op == "DELETE" and path[-1] == "5" else None, **AFTER)
case("over-budget", SIX, 3, refuse("4"), code=1, threads=1, budget=budget(), **AFTER)
case("over-a-percentage", SIX, 3, refuse("4"), code=1, threads=1, budget=budget(percent=15), **AFTER)
case("all-refused", SEVEN, 3, no, code=1, **AFTER)
case("absent-before", SEVEN, 3, gone=("/fixture/a b/o0002",), code=1, **BOTH)
case("absent-without-a-look", SEVEN, 3, gone=("/fixture/a b/o0002",), **AFTER)
case("unresolved-before", SEVEN, 3, head(500), code=1, **BEFORE)
case("missing-answer", SIX, 3, wrong(lambda entries: entries[1:]), code=1, threads=1, **AFTER)
case("double-answer", SIX, 3, wrong(lambda entries: [*entries, entries[0]]), code=1, threads=1, **AFTER)
case("other-answer", SIX, 3, wrong(lambda entries: [("Deleted", "other", ""), *entries[1:]]), code=1, threads=1, **AFTER)
case("no-xml", SIX, 3, wrong(lambda entries: b"no"), code=1, threads=1, **AFTER)
case("status-503", SEVEN, 3, told(503), threads=1, **AFTER)
case("cut", SEVEN, 3, told("cut"), threads=1, **AFTER)
case("kept", SEVEN, 3, lambda op, n, path, version: "kept" if op == "POST" and path[-1] == "1" else None, code=1, **AFTER)
case("unresolved-after", SEVEN, 3, head(500), code=1, **AFTER)
case("within-a-percentage", MANY, 10, refuse("03"), budget=budget(percent=50), **AFTER)
case("over-a-percentage-in-the-drain", MANY, 1, draining, code=1, threads=4, budget=budget(percent=50, grace=1),
     limits={"time": "1s"}, chance=True)
case("timed", MANY, 1, lambda op, *_: "slow" if op == "DELETE" else None, limits={"time": "2s"}, chance=True)
case("timed-batches", MANY, 10, lambda op, *_: "slow" if op == "ANSWER" else None, limits={"time": "2s"}, chance=True)
case("exhausted", SEVEN, 1, limits={"time": "5s"}, code=1)
case("count", held(20), 3, op={"limit": {"count": 2}}, threads=1)
case("buckets-in-turn", BUCKETS, 1, threads=1)
case("buckets-apart", BUCKETS, 3, threads=1)
case("versions", VERSIONS, 5, **BOTH)
case("versions-one-by-one", VERSIONS, 1, **BOTH)
case("odd-keys", ODD, 5, **BOTH)
case("odd-keys-one-by-one", ODD, 1, **BOTH)
case("not-for-xml", held(5, "/fixture/o") | {"/fixture/o0001\x01": [("", b"x", {})]}, 2, threads=1, **AFTER)
case("workers", SEVEN, 3, nodes=2, **BOTH)
case("workers-one-by-one", SEVEN, 1, nodes=2, **BOTH)
case("workers-partial", SEVEN, 2, refuse("4"), nodes=2, **BOTH)
case("workers-over-budget", SIX, 3, refuse("5"), code=1, budget=budget(), nodes=2, **AFTER)
case("workers-all-refused", SEVEN, 3, no, code=1, nodes=2, **AFTER)
case("workers-absent-before", SEVEN, 3, gone=("/fixture/a b/o0002",), code=1, nodes=2, **BOTH)
case("workers-kept", SEVEN, 3, lambda op, n, path, version: "kept" if op == "POST" and path[-1] == "1" else None, code=1, nodes=2, **AFTER)
case("workers-without-objects", held(1), 3, nodes=2, **BOTH)
case("workers-in-many-buckets", BUCKETS, 1, threads=1, nodes=2)
case("workers-with-versions", VERSIONS, 5, nodes=2, **BOTH)
case("workers-timed", MANY, 10, lambda op, *_: "slow" if op == "ANSWER" else None, limits={"time": "2s"}, chance=True, nodes=2)
case("workers-exhausted", SEVEN, 1, limits={"time": "5s"}, code=1, chance=True, nodes=2)
case("empty-batch", SEVEN, 0, refused=True)
case("too-many-in-a-batch", SEVEN, 1001, refused=True)
case("other-order", SEVEN, 3, refused=True, selectionOrder="random")
case("time-without-a-limit", SEVEN, 3, refused=True, duration=True)
case("time-and-count", SEVEN, 3, refused=True, limits={"time": "1s"}, op={"limit": {"count": 1}})
case("again-and-again", SEVEN, 3, refused=True, op={"recycle": {"mode": True}})
case("no-time-to-look", SEVEN, 3, refused=True, preValidation=True, verificationTimeoutMillis=0)
case("other-budget", SEVEN, 3, refused=True, budget=budget() | {"mode": "some"})


class Pair(staged.Pair):
    handler = deletes.Storage

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def java(self, directory, script, args):
        for left in reversed(range(10)):
            code = super().java(directory, script, args)
            # It can also end with 0 although it has logged that the step has failed, which is rare.
            good = LATE not in self.output and bool(code) == bool(self.case["code"] or self.case["fails"])
            if good or not left:
                return code
            # Begin again with everything.
            shutil.rmtree(directory / "out")
            with self.server.lock:
                self.server.objects = copy.deepcopy(self.case["objects"])
                self.server.log.clear(), self.server.count.clear(), self.server.stored.clear()

    def script(self, directory, place):
        case = self.case
        path = deletes.inventory(directory / "list", case["listed"])
        for file in path, path.with_name("verify-input.complete.json"):
            shutil.copy(file, directory / "staged")
        config = deletes.config(f"{place}/verify-input.csv", case["batch"], budget=case["budget"], limits=case["limits"],
                                threads=case["threads"], op=case["op"], step="pair-delete", **case["settings"])
        (directory / "scenario.js").write_text(f"DeleteLoad.config({json.dumps(config)}).run();\n")

    def balance(self, server, found):
        """Every request that the server saw is in the evidence, with its objects."""
        step = found["steps"]["pair-delete"]
        rows = step.pop("objects")
        requests = collections.defaultdict(list)
        for row in rows:
            if row["outcome"] != "unattempted":
                name = f"/{row['bucket']}/{row['key']}", row["version_id"]
                requests[row["request_id"]].append(name)
        known = sorted(map(sorted, requests.values()))
        sent = sorted(sorted(targets) for kind, targets, _ in server.log if kind in ("DELETE", "POST"))
        assert all(request in known for request in sent) and len(known) - len(sent) in (0, 1), (known, sent)
        found["unsent"] = len(known) - len(sent)

    def asked(self, server):
        if self.case["fails"]:
            return {"log": list(server.log)}
        if self.case["chance"]:
            return {}
        requests = [(kind, sorted(targets)) for kind, targets, _ in server.log if kind in ("DELETE", "POST")]
        lanes = self.case["threads"] * self.case["nodes"]
        return {"requests": requests if lanes == 1 else sorted(requests), "left": sorted(server.objects),
                "looks": server.count["HEAD"] > 0}

    def step(self, step, places):
        chance = self.case["chance"]
        files = [path.name for path in step.iterdir()]
        # v5 creates errors.log with its first line.
        own = {"custody.json", "errors.log"}
        found = {"files": sorted(name for name in files if name not in own and "lifecycle" not in name
                                 and (".node-" not in name or name.startswith(("delete.", "items."))))}
        table = lambda name: list(csv.DictReader((step / name).read_text().splitlines()))
        names = json.loads((step / "delete.complete.json").read_text())["contributors"] if "delete.complete.json" in files else []
        for name in files:
            if not name.startswith(("delete.", "items")) or not name.endswith(".csv"):
                continue
            header = (step / name).read_text().split("\n")[0]
            rows = table(name)
            if name == "delete.objects.csv":
                found["objects"] = rows
            if chance and not name.startswith("delete.metrics"):
                rows = []
            for row in rows:
                for key in ("start_us", "duration_us", "latency_us"):
                    if key in row:
                        row[key] = int(row[key]) > 0
                if "node" in row and self.case["nodes"] > 1:
                    # v5 has its own name for itself in the file of each worker.
                    row["node"] = name if ".node-" in name else names.index(row["node"])
                for key in row if chance else ():
                    if key.startswith(("requests_", "objects_", "batch_")):
                        row[key] = "N"
            # Which request ends first is chance. In v5, one that it cannot send can come before the one it began with.
            chosen = self.case["threads"] > 1 or self.name == "not-for-xml"
            free = name.startswith(("delete.requests.node", "delete.objects.node")) and chosen
            found[name] = header, sorted(map(str, rows)) if free else rows
        if "delete.complete.json" in files:
            complete = json.loads((step / "delete.complete.json").read_text())
            for name in complete["sha256"]:
                # v5 puts more spaces into a completion record.
                if name in ("delete.requests.csv", "verify-input.complete.json") or (chance and name != "verify-input.csv"):
                    complete["sha256"][name] = ""
            if chance:
                complete = {key: value for key, value in complete.items() if not key.endswith("_rows")}
            if self.case["nodes"] > 1:
                complete["contributors"] = len(names)
            found["delete.complete.json"] = list(complete), list(complete["sha256"]), complete
        found["verify-input.csv"] = (step / "verify-input.csv").read_text()
        found["verify-input.complete.json"] = json.loads((step / "verify-input.complete.json").read_text())
        if "metrics.total.csv" in files:
            kept = ["OpType", "Concurrency", "NodeCount", "Size"] + ([] if chance else ["CountSucc", "CountFail"])
            found["metrics.total.csv"] = [{key: row[key] for key in kept} for row in table("metrics.total.csv")]
        lines = (step / "messages.log").read_text().splitlines()
        lines = [line.split(" | ", 4) for line in lines if "tandalone DELETE" in line]
        found["messages.log"] = [self.text(row) for row in lines]
        return found

    def text(self, row):
        text = re.sub(r"(after|in|scheduled=|drain=) ?\d+ (pass|ms)", r"\1 N \2", " | ".join([row[1], row[4]]))
        return re.sub(r"objects=[1-9]\d*", "objects=N", text) if self.case["chance"] else text


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    fails = bool(pair.case["fails"] or pair.case["code"])
    if java["failed"] != fails:
        found.append(f"Java: expected {'a' if fails else 'no'} failure")
    if fails:
        reason = re.search(r"Standalone DELETE [^)]*|load-op-delete-[^)]*|must be fixed[^)]*", native_output)
        if not reason or reason[0].split("(")[0].strip() not in java_output:
            found.append(f"the native reason is not that of v5: {reason and reason[0]!r}")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
