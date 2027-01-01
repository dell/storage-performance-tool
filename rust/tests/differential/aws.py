"""Compare steps of v5 and the native binary whose requests an AWS SDK sends.

Both engines run the same script with `storage.driver.type=s3-aws` against the
servers of the other comparisons. They have to leave the same objects, files and
rows. The requests are those of two SDKs, so only what SPT asks of them has to
agree: the objects, their versions and tags, and which checksum they have.

v5 asks for the size of an object before it reads it, and then for ranges. The
client of its SDK also sends the payload in chunks, with the checksum behind it.
"""

import collections
import importlib.util
from pathlib import Path
from urllib.parse import parse_qsl, unquote

import verification


def other(name):
    """Another comparison, without its cases."""
    spec = importlib.util.spec_from_file_location(f"other_{name}", Path(__file__).with_name(f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.CASES.clear()
    return module


requests, parts = other("options"), other("multipart")
options, load = requests.options, requests.load
CASES, SERIAL, OLD, LEFT = requests.CASES, requests.SERIAL, requests.OLD, requests.LEFT
SDK = "--storage-driver-type=s3-aws"


def case(name, loads, rows, *args, missing=0, **settings):
    """`missing` is how many of the listed objects the server does not have."""
    requests.case(name, loads, rows, SDK, *args, **settings)
    CASES[name]["missing"] = missing


case("create-read-delete", [load("create", 40), load("read"), load("delete")], [40] * 3, *SERIAL)
case("read-and-list", [load("read", input=OLD, output=LEFT)], [40], objects=40)
case("stat", [load("stat", input=OLD)], [40], objects=40)
case("delete", [load("delete", input=OLD, output=LEFT)], [40], objects=40)
case("tags", [load("create", 40)], [40], *SERIAL, *requests.TAGS)
for name in options.CHECKSUMS:
    case(f"checksum-{name}", [load("create", 20)], [20], *SERIAL, *options.checksum(name))
for op in "read", "stat":
    case(f"{op}-manifest", [load(op, input={"file": "STAGED/listed.csv"})], [40], objects=requests.TWICE, files=requests.LISTED,
         versioning="Enabled")
case("workers", [load("create", 41)], [41], *SERIAL, nodes=2)
for op in "stat", "read":
    case(f"{op}-of-nothing", [load(op, input=OLD)], [20], objects=20, missing=7)
for name, value in {"connectionTimeoutMs": 0, "socketTimeoutMs": 1999, "requestTimeoutMs": -1, "stopTimeoutMs": -1}.items():
    case(f"bad-{name}", [load("create", 20)], None, f"--storage-crt-{name}={value}", fails=f"storage.crt.{name} must be ")

# The SDK divides these objects itself.
LONG = "--storage-crt-minimumPartSizeBytes=8388608"
parts.case("long", load("create", 4), [4], SDK, *SERIAL, LONG, size="20MB", part=0)
parts.case("long-pipeline", [load("create", 4), load("read"), load("delete")], [4] * 3, SDK, *SERIAL, LONG, size="20MB", part=0)
# These parts are requests of the step.
parts.case("parts", load("create", 30), [30], SDK, *SERIAL)
parts.case("parts-crc32", load("create", 30), [30], SDK, *SERIAL, *options.checksum("crc32"))
parts.case("no-object", load("create", 30), [20], SDK, *SERIAL, damage=parts.sometimes("COMPLETE", 403, times=99))
parts.case("read-in-parts", load("read", input=OLD, output=LEFT), [28], SDK, objects=parts.SIZES)


def dechunked(body):
    """The payload of a body in the format `aws-chunked`, and its trailers."""
    data, trailers = b"", {}
    while True:
        line, _, body = body.partition(b"\r\n")
        size = int(line.partition(b";")[0], 16)
        if not size:
            break
        data, body = data + body[:size], body[size + 2:]
    for line in body.split(b"\r\n"):
        name, _, value = line.partition(b":")
        if name:
            trailers[name.decode().lower()] = value.decode().strip()
    return data, trailers


class Chunked:
    def receive(self):
        data, headers = super().receive()
        if "aws-chunked" in (self.headers["Content-Encoding"] or ""):
            data, trailers = dechunked(data)
            assert len(data) == int(self.headers["x-amz-decoded-content-length"]), self.headers.items()
            for name, value in trailers.items():
                self.headers[name] = value
            if hasattr(self, "seen"):
                self.seen.data = data
        return data, headers

    def do_HEAD(self):
        held = self.server.objects.get(self.target()[0])
        if not held:
            if hasattr(self, "seen"):
                self.seen.missing = True
            return super().do_HEAD()
        # The client of v5 asks for ranges up to this size.
        self.reply(200, headers=[("ETag", f'"{options.hashed("md5")(held[-1][1])}"')], length=len(held[-1][1]))

    def deliver(self, data, headers):
        wanted = self.headers["Range"]
        if not wanted:
            return super().deliver(data, headers)
        first, last = map(int, wanted.removeprefix("bytes=").split("-"))
        part = data[first:last + 1]
        self.reply(206, part, [*headers, ("Content-Range", f"bytes {first}-{first + len(part) - 1}/{len(data)}")])


class Storage(Chunked, options.Storage):
    pass


class StorageOfParts(Chunked, parts.Storage):
    def reply(self, status, data=b"", headers=(), length=None):
        # The client of v5 refuses a range without a tag.
        super().reply(status, data, [*headers, ("ETag", '"x"')] if status == 206 else headers, length)

    def do_POST(self):
        # v5 removes the quotes of some tags.
        self.exact = "aws-sdk-java" not in self.headers["User-Agent"]
        super().do_POST()

    def do_PUT(self):
        self.exact = "aws-sdk-java" not in self.headers["User-Agent"]
        super().do_PUT()


class Pair(requests.Pair):
    handler = Storage

    def script(self, directory, staged):
        super().script(directory, staged)
        with (directory / "staged/old.csv").open("a") as f:
            f.writelines(f"/fixture/none{n},0,5000,0/0\n" for n in range(self.case["missing"]))

    def asked(self, server):
        ops = {load["load"]["op"]["type"] for load in self.case["loads"]}
        known = {header.lower(): expected for header, expected in options.CHECKSUMS.values()}
        found = []
        for seen in server.seen:
            path, _, query = seen.target.partition("?")
            # The client of v5 asks for the size of an object, and then does not read one that is not there.
            asks = seen.method == "HEAD" and "stat" not in ops and not hasattr(seen, "missing")
            if path.count("/") < 2 or path.endswith("/") or asks:
                continue
            sums = {name.lower(): value for name, value in seen.headers.items() if name.lower() in known}
            # v5 also has one for the nothing that it sends for an exact version.
            assert all(known[name](seen.data or b"") == value for name, value in sums.items()), (seen.headers.items(), sums)
            tags = sorted(parse_qsl(seen.headers["x-amz-tagging"] or "", keep_blank_values=True))
            named = sorted(pair for pair in parse_qsl(query) if pair[0] != "x-id")
            method = "GET" if seen.method == "HEAD" and "stat" not in ops else seen.method
            found.append((method, unquote(path), named, sorted(sums) if seen.method == "PUT" else [], tags, seen.user))
        contents = {path: [data for _, data, _ in held] for path, held in server.objects.items()}
        return {"requests": sorted(found), "left": contents}

    def step(self, step, places):
        return without_libraries(super().step(step, places))


class PairOfParts(parts.Pair):
    handler = StorageOfParts

    def asked(self, server):
        found = super().asked(server)
        found["requests"] = [(kind, path, part) for kind, path, part, _ in found["requests"]]
        # v5 reads in ranges what the step does not divide. The size of a step has all bytes of both.
        ranges = collections.Counter(path for kind, path, _ in found["requests"] if kind == "RANGE" and self.case["part"])
        found["requests"] = [request for request in found["requests"] if request[0] != "RANGE" or ranges[request[1]] > 1]
        found["kinds"] = {kind: n for kind, n in found["kinds"].items() if kind not in ("GET", "GET AT", "RANGE", "SENT")}
        return found

    def step(self, step, places):
        return without_libraries(super().step(step, places))


def without_libraries(found):
    # Only those of v5 have a log of their own. Only the native binary has one of uploads and names the checksum
    # with this driver.
    found["files"] = [name for name in found["files"] if name not in ("3rdparty.log", "parts.upload.csv")]
    found.pop("parts.upload.csv", None)
    found["told"] = [(level, text) for level, text in found["told"] if not text.startswith("Checksum algorithm: ")]
    return found


requests.Pair, parts.Pair = Pair, PairOfParts


def compare(given, name, top):
    return (requests if name in CASES else parts).compare(given, name, top)


if __name__ == "__main__":
    verification.main(CASES | parts.CASES, compare, __doc__)
