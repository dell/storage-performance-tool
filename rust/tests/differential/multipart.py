"""Compare how v5 and the native binary store and read objects in parts.

Both engines run the same script against the server of `tests/multipart.py`,
which puts each object together from its parts. They have to send the same
requests with the same headers, leave the same objects, and agree in the totals
and in the logs about uploads.
"""

import collections
import csv
import hashlib
import importlib.util
import json
import re
from pathlib import Path

import verification  # Puts the directory of the next one before this one.

import multipart  # isort: skip

spec = importlib.util.spec_from_file_location("steps", Path(__file__).with_name("stages.py"))
steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steps)
load = steps.load

# They are never the same, or say how the request is sent and not what it asks for.
OWN = ("authorization", "connection", "date", "host", "x-amz-date", "x-amz-content-sha256")
SERIAL = ("--item-naming-type=serial", "--item-naming-radix=10", "--item-naming-seed=5")
OLD, LEFT = {"file": "STAGED/old.csv"}, {"file": "OUT/left.csv"}
# Without these, v5 does other things at the same time.
LIMIT = "--storage-driver-limit-multipart-{}={}".format
WRITTEN = load("create", 30, output=LEFT)
MIXED = {"load": {"op": {"type": "create", "weights": {"get": 40, "put": 40, "delete": 10, "stat": 10}, "limit": {"count": 200}}}, "item": {"input": OLD}}
CASES = {}


def case(name, loads, rows, *args, size="100KB", part="30KB", objects=(), damage=None, versioned=False, kind=None, chance=False,
         nodes=1, left=0, code=0, limits=None, metadata=False):
    """`rows` has the successes of each load. Without any, both engines have to refuse the step. `objects` are the sizes
    of those on the server, and `left` is the number of uploads that nobody ends."""
    loads = loads if isinstance(loads, list) else [loads]
    first = loads[0]["load"]["op"]["type"].capitalize()
    known = {f"/fixture/o{i:03}": [("v0" if versioned else "", bytes(i % 251 for i in range(size)), {})]
             for i, size in enumerate(objects)}
    CASES[name] = {"kind": kind or ("Pipeline" if len(loads) > 1 else first), "loads": loads, "rows": rows, "args": args,
                   "size": size, "part": part, "objects": known, "damage": damage, "versioned": versioned, "chance": chance,
                   "nodes": nodes, "left": left, "code": code, "threads": 4, "queue": 0, "manifest": False, "mode": "listed",
                   "metadata": metadata, "limits": limits or {}, "fails": rows is None}


def sometimes(kind, answer, of=3, times=1, parts=(None, 2)):
    """Each object whose number is a multiple of `of` gets this answer that often."""
    def damage(seen):
        def wrong(found, _, path, part):
            number = int("".join(filter(str.isdigit, path)) or 0)
            if found != kind or number % of or part not in parts:
                return None
            seen[path] += 1
            return answer if seen[path] <= times else None
        return wrong
    return damage


create = load("create", 30)
case("parts", create, [30], *SERIAL)
case("a-multiple", create, [30], *SERIAL, size="90KB")
case("just-larger", create, [30], *SERIAL, size="30721")
case("as-large-as-a-part", create, [30], *SERIAL, size="30KB")
case("no-threshold", create, [30], *SERIAL, part=0)
case("negative-threshold", create, None, *SERIAL, part=-1)
case("one-object-at-a-time", create, [30], *SERIAL, LIMIT("objects", 1))
case("one-part-at-a-time", create, [30], *SERIAL, LIMIT("parts", 1))
case("less-than-the-threads", create, [30], *SERIAL, LIMIT("parts", 1), LIMIT("objects", 2))
case("more-than-the-threads", create, [30], *SERIAL, LIMIT("parts", 3), LIMIT("objects", 3))
for name in "crc32", "sha256":
    case(f"checksum-{name}", create, [30], *SERIAL, *multipart.checksum(name))
case("a-part-again", create, [30], *SERIAL, damage=sometimes("PART", 503))
case("a-part-without-a-tag", create, [30], *SERIAL, damage=sometimes("PART", "no-tag"))
case("a-part-that-never-works", create, [20], *SERIAL, damage=sometimes("PART", 503, times=99))
case("no-upload", create, [20], *SERIAL, damage=sometimes("INIT", 503, times=99))
case("no-name-for-an-upload", create, [20], *SERIAL, damage=sometimes("INIT", "no-id", times=99), left=10)
case("no-object", create, [20], *SERIAL, damage=sometimes("COMPLETE", 503, times=99))
case("an-error-with-status-200", create, [20], *SERIAL, damage=sometimes("COMPLETE", "refused", times=99))
SIZES = [0, 1, 30719, 30720, 30721, 61440, 100000] * 4
case("read", load("read", input=OLD), [28], objects=SIZES)
case("read-and-list", load("read", input=OLD, output=LEFT), [28], objects=SIZES)
SECOND = {"parts": ((30720, 61439, ""),)}
case("a-range-again", load("read", input=OLD), [30], objects=[100000] * 30, damage=sometimes("RANGE", 503, **SECOND))
case("a-range-that-never-works", load("read", input=OLD), [20], objects=[100000] * 30, damage=sometimes("RANGE", 503, times=99, **SECOND))
case("pipeline", [create, load("read"), load("delete")], [30] * 3, *SERIAL)
case("pipeline-with-failures", [create, load("read"), load("delete")], [20] * 3, *SERIAL, damage=sometimes("COMPLETE", 503, times=99))
case("weighted", [load("create", 40, 50), load("read", 0, 50, input=OLD)], [40, 20], objects=[100000] * 20, kind="Weighted")
case("mixed", MIXED, [None] * 4, objects=[100000] * 20, kind="Mixed", chance=True)
# v5 cannot read a version in parts. It asks for an object whose name has the version.
case("versions", load("create", 30, output=LEFT), [30], *SERIAL, "--storage-object-versioning=true", versioned=True)
case("metadata", WRITTEN, [30], *SERIAL, versioned=True, metadata=True)
case("metadata-with-failures", WRITTEN, [20], *SERIAL, metadata=True, damage=sometimes("COMPLETE", 503, times=99))
case("workers", create, [30], *SERIAL, nodes=2)
case("workers-read", load("read", input=OLD), [28], objects=SIZES, nodes=2)
case("parts-and-ranges", load("read", input=OLD) | {"load": {"op": {"type": "read", "read": {"range": {"size": "1KB"}}}}}, None, objects=[5000])


class Server(multipart.Server):
    def __init__(self, *args):
        super().__init__(*args)
        self.seen = []
        self.trouble = self.trouble and self.trouble(collections.Counter())


class Storage(multipart.Storage):
    # v5 sends the name of an upload as it is.
    upload = "u{}-x"

    def noted(self, kind, path, part=None):
        # v5 does not say that a request without content has none.
        headers = {(name.lower(), value) for name, value in self.headers.items() if name.lower() not in OWN}
        with self.server.lock:
            self.server.seen.append((kind, path, part, sorted(headers - {("content-length", "0")})))
        return super().noted(kind, path, part)


class Pair(steps.Pair):
    handler, service = Storage, Server

    def __init__(self, given, name, work):
        self.options, self.name, self.work, self.case = given, name, work, CASES[name]
        work.mkdir()

    def target(self, server):
        server.versioned = self.case["versioned"]
        return [*super().target(server), *self.case["args"]]

    def script(self, directory, staged):
        super().script(directory, staged)
        script = directory / "scenario.js"
        data = {"size": self.case["size"], "ranges": {"threshold": self.case["part"]}}
        text = script.read_text()
        assert text.count('{"size": "10KB"}') == 1, text
        text = text.replace('{"size": "10KB"}', json.dumps(data))
        # v5 refuses this setting as an option, which it then also has for operations without any metadata.
        mode = '"storage": {"integrity": {"mode": "metadata"}, ' if self.case["metadata"] else '"storage": {'
        script.write_text(text.replace('"storage": {', mode))

    def asked(self, server):
        about = ("INIT", "PART", "COMPLETE", "ABORT", "RANGE")
        kinds = collections.Counter(kind for kind, *_ in server.log)
        assert len(server.uploads) == self.case["left"], server.uploads.keys()
        found = {"kinds": sorted(kinds) if self.case["chance"] else dict(kinds), "left": len(server.objects)}
        if self.case["chance"] or self.case["kind"] == "Weighted":
            return found
        objects = {path: [(version and "its own", hashlib.sha256(data).hexdigest(), meta) for version, data, meta in held]
                   for path, held in server.objects.items()}
        # Which version an object gets is a matter of the order, and the server has only the right one for each.
        named = lambda kind, part: (*part[:2], bool(part[2])) if kind == "RANGE" else part
        requests = sorted((kind, path, str(named(kind, part)), str(headers)) for kind, path, part, headers in server.seen)
        assert {kind for kind, *_ in requests} <= set(about), requests
        return found | {"objects": objects, "requests": requests}

    def balance(self, server, found):
        if self.case["metadata"]:
            left = self.out / "left.csv"
            with left.open(newline="") as f:
                found["manifest"] = sorted((*row[:3], row[3] and "its own") for row in csv.reader(f))
            left.unlink()
        if self.case["kind"] != "Mixed":
            return super().balance(server, found)
        del found["left"]
        for step in found["steps"].values():
            for row in step["metrics.total.csv"]:
                assert int(row["CountSucc"]) > 5, row
                del row["CountSucc"], row["Size"]
            del step["put-remaining.csv rows"]

    def step(self, step, places):
        found = super().step(step, places)
        # Only v5 needs a file to pass notices on, and has files for the only node of a step with metadata.
        found["files"] = [name for name in found["files"] if name != "bucket.versioning.log" and ".node-" not in name]
        logs = ["parts.upload.csv"] if self.case["nodes"] == 1 else []
        for name in logs:
            if (step / name).exists() and not self.case["chance"]:
                with (step / name).open(newline="") as f:
                    rows = list(csv.DictReader(f))
                ended = {row["UploadId"] for row in rows if row["Phase"] == "COMPLETE"}
                # v5 has no row for the end of an upload that could not be completed.
                late = [row for row in rows if row["Phase"] == "ABORT" and row["UploadId"] in ended]
                assert not late or "native" in step.parts, late
                rows = [row for row in rows if row not in late]
                # v5 forgets the path of an object that a later load has got already. The names of a weighted step are random.
                named = lambda path: "" if self.case["kind"] == "Weighted" else path.rpartition("/")[2] if len(self.case["loads"]) > 1 else path
                # The server counts its versions in the order of the completions.
                plain = lambda path: re.sub(r"~v\d+\.", "~v.", named(path))
                found[name] = sorted((row["Phase"], plain(row["ItemPath"]), row["PartNumber"], row["Bytes"]) for row in rows)
        if (step / "multipart.lifecycle.csv").exists():
            with (step / "multipart.lifecycle.csv").open(newline="") as f:
                # v5 has a name of its own for each status.
                found["fates"] = sorted([(name, value.partition(": ")[0]) for name, value in row.items() if name not in
                                         ("timestamp", "node", "upload_id")] for row in csv.DictReader(f))
        # The first node of v5 is the controller too, and has only one log.
        logs = [step / name for name in ("messages.node-000.log", "messages.log", "errors.log")]
        lines = [line.split(" | ") for log in logs if log.exists() for line in log.read_text().splitlines()]
        # v5 warns of every batch size but 1, and says nothing about reads, whose number of objects it does not limit.
        creates = any(load["load"]["op"]["type"] == "create" for load in self.case["loads"])
        found["told"] = sorted({(line[1].strip(), re.sub(r"^\S+: ", "", line[-1])) for line in lines
                                if "MPU" in line[-1] and "batch size" not in line[-1] and creates})
        return found


def compare(given, name, top):
    pair = Pair(given, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != (pair.case["fails"] or pair.case["code"] != 0):
        found.append(f"Java: failed {java['failed']}")
    if found and given.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
