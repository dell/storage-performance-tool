"""Compare what v5 and the native binary add to their requests.

Both engines run the same script against the server of `tests/options.py`, which
checks every signature and keeps tags and versions. They have to send the same
requests about objects, with the same queries, headers and payloads, and leave
the same files with the same rows.

v5 looks at a bucket when it first uses it, and can do so more than once. So
requests about buckets are compared without their number.
"""

import csv
import hashlib
import importlib.util
import re
from pathlib import Path
from urllib.parse import parse_qsl

import verification  # Puts the directory of the next one before this one.

import options  # isort: skip

spec = importlib.util.spec_from_file_location("steps", Path(__file__).with_name("stages.py"))
steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steps)
load = steps.load

# They are never the same, or say how the request is sent and not what it asks for.
OWN = ("authorization", "connection", "date", "host", "x-amz-date")
SERIAL = ("--item-naming-type=serial", "--item-naming-radix=10", "--item-naming-seed=5")
OLD, LEFT = {"file": "STAGED/old.csv"}, {"file": "OUT/left.csv"}
CASES = {}


def case(name, loads, rows, *args, objects=0, versioning=None, replies=(), fails=None, nodes=1, version=4, kind=None, files=None):
    """`objects` is their number, or what the server has. Both engines give the reason `fails` if they refuse the step."""
    objects = steps.mixes.stored(objects) if isinstance(objects, int) else objects
    CASES[name] = {"kind": kind or ("Pipeline" if len(loads) > 1 else loads[0]["load"]["op"]["type"].capitalize()),
                   "loads": loads, "rows": rows, "objects": objects, "limits": {}, "chance": False, "has": (versioning, replies),
                   "fails": fails, "nodes": nodes, "threads": 4, "queue": 0, "manifest": False,
                   "args": args, "version": version, "staged": files or {}}


def setting(**values):
    return [f"--storage-{name.replace('_', '-')}={value}" for name, value in values.items()]


TAGS = ["--storage-object-tagging-enabled=true", "--storage-object-tagging-tags-first=1",
        "--storage-object-tagging-tags-second=a b", "--storage-object-tagging-tags-a-third=x"]
VERSIONS = "--storage-object-versioning=true"

for version in 2, 4:
    case(f"headers-v{version}", [load("create", 40), load("read"), load("delete")], [40] * 3, *SERIAL, version=version, *[
        f"--storage-net-http-headers-{name}={value}" for name, value in
        {"x-amz-acl": "private", "X-Own": "some, value", "Content-Type": "text/plain", "User-Agent": "mine/1.0"}.items()])
    case(f"arguments-v{version}", [load("create", 40), load("read"), load("delete")], [40] * 3, *SERIAL, version=version, *[
        f"--storage-net-http-uri-args-{name}={value}" for name, value in {"tid": "0012", "b": "x%2Fz"}.items()])
    case(f"update-tags-v{version}", [load("update", input=OLD)], [40], *TAGS, objects=40, version=version)
    case(f"versions-v{version}", [load("create", 40), load("read"), load("delete")], [40] * 3, VERSIONS, *SERIAL,
         versioning="Enabled", version=version)
# One request after the other, as v5 can use a value twice. Headers with the same text share its values.
for version in 2, 4:
    case(f"expressions-v{version}", [load("create", 40)], [40], *SERIAL, version=version, *[
        f"--storage-net-http-{name}={value}" for name, value in {
            "headers-x-amz-meta-n": "no ${this.last() + 1}%{0}", "headers-X-%{'own'}-${'a'}": "${int64:xorShift(this.last())}%{7}",
            "headers-X-1": "<${this.last() * 2}%{1}>", "headers-X-2": "<${this.last() * 2}%{1}>", "headers-Content-Type": "text/${'plain'}",
            "headers-X-Empty": "<${1 mod this.last()}%{1}>", "uri-args-n": "${this.last() + 1}", "uri-args-b": "x%2F${'z'}",
        }.items()])
    CASES[f"expressions-v{version}"]["threads"] = 1
unknown = options.VERSIONING.format("<Status>On hold</Status>").encode()
for name, (versioning, replies) in {"never": (None, ()), "suspended": ("Suspended", ()), "unknown": (unknown, ()),
                                    "unreadable": (b"<Error/>", ()), "closed": (None, {("GET", "fixture?versioning"): 403}),
                                    "fixed": (None, {("PUT", "fixture?versioning"): 403})}.items():
    case(f"bucket-{name}", [load("create", 20)], [20], VERSIONS, *SERIAL, versioning=versioning, replies=replies)
for name in options.CHECKSUMS:
    case(f"checksum-{name}", [load("create", 20)], [20], *SERIAL, *options.checksum(name))
case("read-tags", [load("read", input=OLD)], [40], *TAGS, objects=40)
case("delete-tags", [load("delete", input=OLD)], [40], *TAGS, objects=40)
case("stat", [load("stat", input=OLD)], [40], objects=40)
# The list names a version that is not the latest one.
TWICE = {f"/fixture/o{n}": [("old", b"old", {}), ("new", b"a new one", {})] for n in range(40)}
LISTED = {"listed": "bucket,key,size,version_id\n" + "".join(f"{path[1:].replace('/', ',')},3,old\n" for path in sorted(TWICE))}
for name, more in ("", []), ("-exactly", [VERSIONS]):
    for op in "read", "stat":
        case(f"{op}-manifest{name}", [load(op, input={"file": "STAGED/listed.csv"})], [40], *more, objects=TWICE, files=LISTED,
             versioning="Enabled")
case("metadata-only", [load("read", input=OLD)], [40], options.HEAD, objects=40)


class Pair(steps.Pair):
    handler, service = options.Storage, options.Server

    def __init__(self, given, name, work):
        self.options, self.name, self.work, self.case = given, name, work, CASES[name]
        work.mkdir()

    def target(self, server):
        return [*super().target(server), *self.case["args"]]

    def script(self, directory, staged):
        super().script(directory, staged)
        for name, text in self.case["staged"].items():
            (directory / f"staged/{name}.csv").write_text(text)

    def engine(self, native):
        versioning, replies = self.case["has"]
        self.case["mode"] = options.Has(replies=replies, versioning=versioning)
        return super().engine(native)

    def native(self, home, script, args):
        return super().native(home, script, [*args, f"--storage-auth-version={self.case['version']}"])

    def java(self, directory, script, args):
        return super().java(directory, script, [*args, f"--storage-auth-version={self.case['version']}"])

    def asked(self, server):
        # v5 does not say that a request without content has none. The numbers of versions follow the order of the
        # requests, and the server has only the right one for each object.
        empty = ("content-length", "0")
        # v5 has the tags in the order of the settings. The server has checked the digest of the document, which that
        # about the versions of a bucket does not have in v5.
        digested = lambda seen: tagged(seen) or "versioning" in seen.target
        tagged = lambda seen: "tagging" in seen.target and seen.method == "PUT"
        about = lambda seen: (seen.method, options.unquote(seen.target.partition("?")[0]),
                              sorted((name, "its own" if name == "versionId" else value) for name, value in
                                     parse_qsl(seen.target.partition("?")[2], keep_blank_values=True)), seen.user,
                              # Which of these two comes first is up to a hash map in v5.
                              sorted({(re.sub("^x-[12]$", "x-1-2", name.lower()), value) for name, value in seen.headers.items() if name.lower() not in
                                      (*OWN, *(["content-md5"] if digested(seen) else []))} - {empty}),
                              sorted(seen.data.split(b"\n")) if tagged(seen) else hashlib.sha256(seen.data or b"").hexdigest())
        entries = list(map(about, server.seen))
        return {"requests": sorted(entry for entry in entries if entry[1].count("/") > 1),
                "about buckets": sorted({str(entry) for entry in entries if entry[1].count("/") == 1}),
                "left": sorted(server.objects), "tags": {path: sorted(tags.split(b"\n")) for path, tags in server.tags.items()}, "versioned": server.versioned}

    def step(self, step, places):
        found = super().step(step, places)
        lines = [line.split(" | ") for name in ("messages.log", "errors.log") for line in (step / name).read_text().splitlines()]
        words = "ersioning", "Checksum", "Tagging", "HEAD requests", "credential pairs"
        # v5 can say the same more than once.
        # v5 adds the reason to a status.
        found["told"] = sorted({(line[1].strip(), re.sub(r"(returned \d{3})[ \w]*", r"\1", line[-1].removeprefix(f"{step.name}: "))) for line in lines
                                if any(word in line[-1] for word in words)})
        # Only v5 needs a file to pass notices on.
        found["files"] = [name for name in found["files"] if name != "bucket.versioning.log"]
        return found


def compare(given, name, top):
    pair = Pair(given, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    for name, step in java.get("steps", {}).items():
        # v5 writes this only for some operations, so there is nothing to compare for others.
        if "operation.lifecycle.csv" not in step["files"] and name in native["steps"]:
            other = native["steps"][name]
            other["files"] = [file for file in other["files"] if not file.startswith("operation.lifecycle.")]
            for key in [key for key in other if key not in step]:
                assert key == "contexts" or key.startswith("operation.lifecycle."), key
                del other[key]
    found = [text for _, text in verification.differences(java, native)]
    fails = pair.case["fails"]
    if java["failed"] != bool(fails):
        found.append(f"Java: expected {'a' if fails else 'no'} failure")
    found += [f"{who}: the reason is not {fails!r}" for who, output in (("Java", java_output), ("native", native_output))
              if fails and fails not in output]
    if found and given.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
