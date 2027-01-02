"""Steps that add something to their requests, run by the unmodified binary against a loopback S3 server.

The server derives the signature that each request needs from what it has
received, by its own code, and the checksum of each object.
"""

import csv
import base64
import hashlib
import hmac
import itertools
import json
import re
import time
import zlib
from collections import Counter
from types import SimpleNamespace
from urllib.parse import parse_qsl, quote, unquote

import buckets
import integrity
import mixed
import ranges
import rdma_integrity
import stages
from integrity import SECRET, fleet, stored
from rdma_integrity import prepare

# Queries that are a part of the resource for version 2.
RESOURCES = ("delete", "tagging", "uploadId", "uploads", "versionId", "versioning", "versions", "partNumber", "acl",
             "response-content-type")


def crc(polynomial, bits, data):
    """One of the reflected CRCs, whose first and last values are inverted."""
    ones = value = (1 << bits) - 1
    for byte in data:
        value ^= byte
        for _ in range(8):
            value = value >> 1 ^ (polynomial if value & 1 else 0)
    return base64.b64encode((value ^ ones).to_bytes(bits // 8, "big")).decode()


def hashed(name):
    return lambda data: base64.b64encode(hashlib.new(name, data).digest()).decode()


CHECKSUMS = {"md5": ("Content-MD5", hashed("md5")),
             "crc32": ("x-amz-checksum-crc32", lambda data: base64.b64encode(zlib.crc32(data).to_bytes(4, "big")).decode()),
             "crc32c": ("x-amz-checksum-crc32c", lambda data: crc(0x82F63B78, 32, data)),
             "sha1": ("x-amz-checksum-sha1", hashed("sha1")),
             "sha256": ("x-amz-checksum-sha256", hashed("sha256")),
             "crc64-nvme": ("x-amz-checksum-crc64nvme", lambda data: crc(0x9A6C9329AC4BC9B5, 64, data))}


def signature(request, secret, user):
    """The Authorization of a request from `user`, which has signed what it says."""
    headers, secret = request.headers, secret.encode()
    path, _, query = request.sent.partition("?")
    amazon = {name.lower(): value.strip() for name, value in headers.items() if name.lower().startswith("x-amz-")}
    if headers["Authorization"].startswith("AWS "):
        pairs = [(name, value) for name, value in parse_qsl(query, keep_blank_values=True) if name in RESOURCES]
        path += "?" * bool(pairs) + "&".join(name + f"={value}" * bool(value) for name, value in sorted(pairs))
        text = "\n".join([request.command, headers["Content-MD5"] or "", headers["Content-Type"] or "", headers["Date"],
                          *(f"{name}:{value}" for name, value in sorted(amazon.items())), path])
        return f"AWS {user}:" + base64.b64encode(hmac.new(secret, text.encode(), hashlib.sha1).digest()).decode()
    scope, signed = re.search(r"Credential=[^/]+/([^,]+), *SignedHeaders=([^,]+)", headers["Authorization"]).groups()
    assert {"host", *amazon, *({"content-md5", "content-type"} & {name.lower() for name in headers})} <= set(signed.split(";")), signed
    encoded = lambda text: quote(unquote(text), safe="-._~")
    pairs = sorted(tuple(map(encoded, part.partition("=")[::2])) for part in query.split("&") if part)
    lines = [f"{name}:{' '.join(headers[name].split())}\n" for name in signed.split(";")]
    text = "\n".join([request.command, path, "&".join(map("=".join, pairs)), "".join(lines), signed, headers["x-amz-content-sha256"]])
    text = "\n".join(["AWS4-HMAC-SHA256", headers["x-amz-date"], scope, integrity.sha(text.encode("latin-1"))])
    key = b"AWS4" + secret
    for part in [*scope.split("/"), text]:
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return f"AWS4-HMAC-SHA256 Credential={user}/{scope}, SignedHeaders={signed}, Signature={key.hex()}"


class Has(buckets.Has):
    """`Has(["ab"], {"user": "secret"}, "Enabled")` has the secret of each further user, and what the service says about
    the versions of a bucket: the status, None if there never was one, or the whole answer. Its versions have `names`."""

    def __init__(self, there=("fixture",), replies=(), versioning=None, names="v{}.+="):  # Lists have none with a slash.
        super().__init__(there, replies)
        self.versioning, self.names = versioning, names


VERSIONING = '<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">{}</VersioningConfiguration>'


class Storage(buckets.Storage):
    """It also keeps the tags of each object and the versioning of its buckets, which is the same for all of them."""

    def parse_request(self):
        if not super().parse_request():
            return False
        # Who has signed it is a matter of the case.
        given = self.headers["Authorization"]
        user = given and re.search(r"(?:AWS |Credential=)([^:/]+)", given).group(1)
        if user:
            secret = self.server.mode.get(user, SECRET)
            expected = signature(self, secret, user)
            assert given == expected, (self.command, self.path, given, expected)
        self.seen = SimpleNamespace(method=self.command, target=self.path, headers=self.headers, user=user, data=None)
        with self.server.lock:
            self.server.seen.append(self.seen)
        return True

    def receive(self):
        self.seen.data, headers = super().receive()
        return self.seen.data, headers

    def about(self, name):
        """Whether the request has this subresource."""
        return name in dict(parse_qsl(self.path.partition("?")[2], keep_blank_values=True))

    def versioning(self):
        """A request about the versioning of a bucket."""
        name, server = self.target()[0][1:], self.server
        state = server.mode.versioning
        status = server.mode.get((self.command, f"{name}?versioning"))
        with server.lock:
            server.count[f"{self.command} VERSIONING"] += 1
            number = server.count[f"{self.command} VERSIONING"]
        status = status(number) if callable(status) else status
        if self.command == "PUT":
            body = self.receive()[0]
            assert body == VERSIONING.format("<Status>Enabled</Status>").encode(), body
            # v5 has none.
            assert self.headers["Content-MD5"] in (None, hashed("md5")(body)), self.headers.items()
            if status == "lost":
                self.close_connection = True
                return None
            if not status:
                with server.lock:
                    server.mode.versioning, server.versioned = "Enabled", True
        elif isinstance(state, bytes):
            return self.reply(200, state)
        return self.reply(status or 200, VERSIONING.format(f"<Status>{state}</Status>" if state else "").encode())

    def tagging(self):
        (path, version), server = self.target(), self.server
        body = self.receive()[0] if self.command == "PUT" else None
        with server.lock:
            there = path in server.objects
            if body is not None and there:
                assert self.headers["Content-MD5"] == hashed("md5")(body), self.headers.items()
                server.tags[path] = body
            tags = server.tags.pop(path, b"") if self.command == "DELETE" else server.tags.get(path, b"")
        named = [("x-amz-version-id", version or server.objects[path][-1][0])] if there and server.versioned else []
        self.reply(404 if not there else 204 if self.command == "DELETE" else 200, tags if self.command == "GET" and there else b"", named)

    def do_GET(self):
        self.tagging() if self.about("tagging") else self.versioning() if self.about("versioning") else super().do_GET()

    def do_PUT(self):
        self.tagging() if self.about("tagging") else self.versioning() if self.about("versioning") else super().do_PUT()

    def do_DELETE(self):
        self.tagging() if self.about("tagging") else super().do_DELETE()

    def signed(self):
        """All of the headers that a PUT has to sign, which was checked already."""
        return [name.lower() for name in self.headers]


class Ranged(Storage, ranges.Storage):
    def reply(self, status, data=b"", headers=(), length=None):
        if status == 206:
            path, version = self.target()
            headers = [*headers, ("x-amz-version-id", version or self.server.objects[path][-1][0])]
        super().reply(status, data, headers, length)


class Wrong(Storage):
    """It says that it has sent the version `new` whatever was asked for."""

    def deliver(self, data, headers):
        super().deliver(data, [("x-amz-version-id", "new")])


class WrongRange(Ranged):
    """Likewise, for ranged reads."""

    def target(self):
        return super().target()[0], "new"


class Names(Storage):
    """All its answers name these versions."""

    named = ("new",)

    def reply(self, status, data=b"", headers=(), length=None):
        headers = [header for header in headers if header[0] != "x-amz-version-id"]
        super().reply(status, data, headers + [("x-amz-version-id", name) for name in self.named], length)


class NamesTwo(Names):
    named = ("new", "old")


class Astray(Storage):
    """Its refusals are about the version `new`."""

    def reply(self, status, data=b"", headers=(), length=None):
        super().reply(status, data, [*headers, *[("x-amz-version-id", "new")] * (status >= 400)], length)


class Late(Storage):
    """The answer about the first object that it gets comes long after the others."""

    def reply(self, status, data=b"", headers=(), length=None):
        if ("x-amz-version-id", "v1.+=") in headers:
            time.sleep(1)
        super().reply(status, data, headers, length)


class Server(integrity.Server):
    def __init__(self, *args):
        super().__init__(*args)
        self.seen, self.tags = [], {}
        self.versioned, self.version = self.mode.versioning == "Enabled", self.mode.names


class Run(buckets.Run):
    service, storage = Server, Storage

    def __init__(self, *args, mode=None, **settings):
        super().__init__(*args, mode=Has() if mode is None else mode, **settings)
        self.seen, self.tags = self.server.seen, self.server.tags

    def about(self, *methods, objects=True):
        """The requests about objects, or else those about buckets."""
        return [seen for seen in self.seen if (not methods or seen.method in methods)
                and ("/" in seen.target.partition("?")[0][1:]) == objects]

    def named(self, *methods):
        """The objects that the requests were for, with the version that they named."""
        found = []
        for seen in self.about(*methods):
            path, _, query = seen.target.partition("?")
            version = dict(parse_qsl(query)).get("versionId")
            found.append(unquote(path) + (f"~{version}" if version else ""))
        return sorted(found)

    def versioning(self):
        """The requests about the versions in buckets."""
        return [(seen.method, seen.target[1:].partition("?")[0]) for seen in self.about(objects=False) if "versioning" in seen.target]

    def lines(self, text, step=-1, name="messages.log"):
        log = (self.steps[step] / name).read_text().splitlines()
        return [line.split(" | ")[-1].partition(": ")[2] for line in log if text in line]


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, n, *args, version=4, path="/fixture", size="1KB"):
    return ["engine", f"--load-op-type={op}", "--load-step-id=linear", "--run-id=77", f"--load-op-limit-count={n}",
            f"--item-output-path={path}", f"--item-data-size={size}", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args, f"--storage-auth-version={version}"]


def checksum(name):
    return ["--storage-checksum-enabled=true", f"--storage-checksum-algorithm={name}"]


HEAD = "--storage-net-http-read-metadata-only=true"


@case
def headers_go_with_every_request(run, work):
    given = {"x-amz-acl": "private", "X-Amz-Storage-Class": "a  B", "X-Own": "some, value", "Content-Type": "text/plain",
             "User-Agent": "mine/1.0"}
    args = [f"--storage-net-http-headers-{name}={value}" for name, value in given.items()]
    pipeline = [stages.load("create", 20), stages.load("read"), stages.load("delete")]
    for version in 2, 4:
        for command, methods in ((engine("create", 20, *args, version=version), {"PUT": 20}),
                                 ([*stages.script(work, "Pipeline", pipeline), *args], {"PUT": 20, "GET": 20, "DELETE": 20})):
            r = run(command, mode=Has(there=()))
            assert r.code == 0 and Counter(seen.method for seen in r.about()) == methods, r.output
            # Also with those about the bucket.
            assert [seen.method for seen in r.about(objects=False)] == ["HEAD", "PUT"], r.seen
            for seen in r.seen:
                assert {name: seen.headers[name] for name in given} == given, seen.headers.items()
                assert len(seen.headers.get_all("Content-Type")) == len(seen.headers.get_all("User-Agent")) == 1
        # Nobody has to guess which spaces are signed.
        r = run(engine("create", 3, "--storage-net-http-headers-Content-Type=text/plain;  charset=\tutf-8", version=version))
        assert r.code == 0 and {seen.headers["Content-Type"] for seen in r.seen} == {"text/plain; charset= utf-8"}, r.output


@case
def arguments_go_with_objects_and_buckets(run, work):
    objects = stored(20)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    args = ["--storage-net-http-uri-args-tid=0012", "--storage-net-http-uri-args-b.c=x/y%2Fz~"]
    for version in 2, 4:
        for op, method, more in ("create", "PUT", []), ("read", "GET", [items]), ("delete", "DELETE", [items]):
            r = run(engine(op, 20, *args, *more, version=version), objects={} if op == "create" else objects)
            assert r.code == 0 and len(r.about(method)) == 20, r.output
            assert {seen.target.partition("?")[2] for seen in r.seen} == {"b.c=x/y%2Fz~&tid=0012"}, r.seen
        # Version 2 signs those that name something else than the object itself.
        named = [f"--storage-net-http-uri-args-{given}" for given in ("response-content-type=a%2Fb", "acl=1", "z=1")]
        r = run(engine("read", 20, *named, items, version=version), objects=objects)
        assert r.code == 0 and {seen.target.partition("?")[2] for seen in r.about("GET")} == {"acl=1&response-content-type=a%2Fb&z=1"}, r.seen
    r = run(["delete", "-n", "20", "-o", "1KB", "-t", "2", "--delete-batch-size", "10",
             "--engine-override", "storage.net.http.uri.args.b.c%20~=01"])
    targets = Counter((seen.method, seen.target.partition("?")[2]) for seen in r.seen if seen.method in ("PUT", "POST"))
    assert r.code == 0 and targets == {("PUT", "b.c%20~=01"): 20, ("POST", "delete="): 2}, (r.output, targets)


@case
def expressions_give_each_request_its_own(run, work):
    count = "${this.last() + 1}%{0}"
    args = [f"--storage-net-http-headers-{name}={value}" for name, value in {
        "x-amz-meta-n": f"no  {count}", "X-%{'own'}": "a${'b'}#{'c'}%{'d'}", "Content-Type": "text/${'plain'}",
        "User-Agent": "mine/${1}", "X-Day": "#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}"}.items()]
    args += [f"--storage-net-http-uri-args-{given}" for given in (f"n={count}", "fixed=1")]
    objects = stored(20)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    for version, more in (2, []), (4, []), (4, ["--storage-net-interfaces=lo"]), (4, ["--storage-net-endpoint-selection=round-robin"]):
        for op, method in ("create", "PUT"), ("read", "GET"):
            r = run(engine(op, 20, *args, *more, *[items] * (op == "read"), version=version), objects=objects if op == "read" else {})
            assert r.code == 0 and len(r.about(method)) == 20, r.output
            # The counter goes on from the requests about the bucket.
            numbers = sorted(int(seen.headers["x-amz-meta-n"].removeprefix("no  ")) for seen in r.seen)
            assert numbers == list(range(1, len(r.seen) + 1)), (more, numbers)
            assert sorted(int(dict(parse_qsl(seen.target.partition("?")[2]))["n"]) for seen in r.seen) == numbers, r.seen
            for seen in r.seen:
                assert (seen.headers["X-own"], seen.headers["Content-Type"], seen.headers["User-Agent"]) == ("abc", "text/plain", "mine/1")
                assert len(seen.headers.get_all("User-Agent")) == 1 and seen.headers["X-Day"].endswith(" GMT"), seen.headers.items()
                assert seen.target.partition("?")[2].startswith("fixed=1&n="), seen.target
            kept = (r.steps[0] / "config.yaml").read_text()
            assert count in kept and "#{date:formatNowRfc1123()}" in kept, kept


@case
def a_request_that_cannot_be_made_has_failed(run, work):
    each = "${this.last() + 1}%{0}"
    for given in "headers-X-{}=any headers-x-5=own", "uri-args-x-{}=any uri-args-x%2D5=own":
        given = [f"--storage-net-http-{text.format(each)}" for text in given.split()]
        for more in [], ["--storage-net-interfaces=lo"]:
            r = run(engine("create", 10, *given, *more))
            assert r.code == 0 and (len(r.about("PUT")), r.total("CountSucc"), r.total("CountFail")) == (9, 9, 1), (r.output, r.seen)
            text = (r.steps[0] / "errors.log").read_text()
            assert "a header or argument with an expression is there twice" in text, text
    # The third request would turn on versioning, after those that look at the bucket.
    given = [f"--storage-net-http-headers-X-{each}=any", "--storage-net-http-headers-X-3=own"]
    r = run(engine("create", 5, *given, VERSIONS), mode=Has())
    text = (r.steps[0] / "errors.log").read_text()
    assert r.code == 0 and [method for method, _ in r.versioning()] == ["GET"] and len(r.about("PUT")) == 5, (r.output, r.seen)
    assert "could not enable versioning (a header or argument with an expression cannot be sent)" in text, text


@case
def each_object_has_its_checksum(run, work):
    for name, (header, expected) in CHECKSUMS.items():
        for version in 2, 4:
            r = run(engine("create", 12, *checksum(name), version=version, size="10KB"))
            assert r.code == 0 and len(r.about("PUT")) == 12 and r.lines("Checksum") == [f"Checksum algorithm: {name}"], r.output
            for seen in r.about("PUT"):
                assert seen.headers[header] == expected(seen.data), (name, seen.headers.items())
            assert not any(header in seen.headers for seen in r.about(objects=False)), r.seen
    r = run(engine("create", 1, *checksum("sha256"), size="0"))
    assert r.code == 0 and r.about("PUT")[0].headers["x-amz-checksum-sha256"] == hashed("sha256")(b""), r.output


@case
def only_writes_have_checksums(run, work):
    objects = stored(20)
    items = mixed.listing(work, objects, objects, "items")
    r = run(mixed.script(work, {"get": 40, "stat": 10, "put": 40, "delete": 10}, {}, "--load-op-limit-count=100", *checksum("crc32c"),
                         pool=items, output="/fixture/new"), objects=objects)
    header, expected = CHECKSUMS["crc32c"]
    assert r.code == 0 and r.about("PUT") and r.about("GET"), r.output
    for seen in r.about():
        assert seen.headers[header] == (expected(seen.data) if seen.method == "PUT" else None), seen.headers.items()


@case
def other_routes_send_the_same(run, work):
    """Over RDMA the payload is not in the request, and its checksum is still that of the object."""
    own = ["--storage-net-http-headers-x-amz-acl=private", "--storage-net-http-uri-args-a=b"]
    for route in ["--storage-net-interfaces=lo"], [*rdma_integrity.ENGINE, rdma_integrity.ONE]:
        for name, (header, expected) in CHECKSUMS.items():
            for more in [], ["--storage-integrity-mode=metadata"]:
                r = run(engine("create", 10, *route, *own, *checksum(name), *more, size="20KB"))
                assert r.code == 0 and len(r.about("PUT")) == 10, r.output
                assert r.count["token"] == (10 if rdma_integrity.ONE in route else 0), r.count
                for seen in r.about("PUT"):
                    assert seen.headers[header] == expected(seen.data) and len(seen.data) == 20 << 10, (name, seen.headers.items())
                    assert seen.headers["x-amz-acl"] == "private" and seen.target.endswith("?a=b"), seen.target


@case
def the_command_sends_checksums(run, work):
    """Integrity metadata needs the same pass over an object only for SHA-256."""
    notice = "Integrity notice: the selected transport checksum requires an additional payload digest pass"
    for name, (header, expected) in CHECKSUMS.items():
        if name == "md5":
            continue
        for given in ["--checksum", f" {name.upper()}"], []:
            r = run(["write-verify", "-n", "20", "-o", "10KB", "-t", "2", *given], env={"SPT_CHECKSUM": "sha1" if given else name})
            assert r.code == 0 and (notice in r.output) == (name != "sha256"), r.output
            assert all(seen.headers[header] == expected(seen.data) for seen in r.about("PUT")), name
            (passes,) = {row["additional_payload_passes"] for row in r.table("integrity.performance.csv", integrity.PERFORMANCE, 0)}
            assert passes == ("0" if name == "sha256" else "20"), passes
    with fleet(work) as workers:
        r = run(["write", "-n", "30", "-o", "10KB", "--checksum=crc32", *workers.args])
        header, expected = CHECKSUMS["crc32"]
        assert r.code == 0 and len(r.about("PUT")) == 30, r.output
        assert all(seen.headers[header] == expected(seen.data) for seen in r.about("PUT"))
    r = run(["write", "-n", "3", "--checksum", "md5"])
    assert r.code == 2 and "must be one of: crc32, crc32c, sha1, sha256, crc64-nvme" in r.output and not r.seen, r.output


@case
def each_path_has_its_user(run, work):
    work.mkdir(exist_ok=True)
    users = work / "users.csv"
    users.write_text("/fixture/a,one,first,secret\nfixture/a/b,two,second\n\n/fixture/c d,three,third\n")
    secrets = {"one": "first,secret", "two": "second", "three": "third"}
    auth = f"--storage-auth-file={users}"
    has = lambda: Has(replies=secrets)
    for version in 2, 4:
        for path, user in {"/fixture/a": "one", "/fixture/a/b/x": "two", "/fixture/c d": "three", "/fixture/e": None}.items():
            r = run(engine("create", 10, auth, version=version, path=path), mode=has())
            assert r.code == 0 and {seen.user for seen in r.about("PUT")} == {user}, r.output
            # Somebody who has a part of the bucket can look at it.
            assert [seen.user for seen in r.about(objects=False)] == ["one"], r.seen
            assert r.lines("credential pairs") == [f'Loaded 3 credential pairs from the file "{users}"'], r.output
            assert not any(secret in r.output for secret in secrets.values())
    # Nobody else is needed.
    r = run(engine("create", 10, auth, "--storage-auth-uid=", "--storage-auth-secret=", path="/fixture/a/b"), mode=has())
    assert r.code == 0 and {seen.user for seen in r.about("PUT")} == {"two"}, r.output
    objects = {path: held for path, held in zip(["/fixture/a/1", "/fixture/a/b/2", "/fixture/a/3", "/fixture/4"], stored(4).values())}
    items = mixed.listing(work, objects, objects, "items")
    r = run(engine("read", 4, auth, f"--item-input-file={items}"), objects=objects, mode=has())
    assert r.code == 0 and Counter(seen.user for seen in r.about("GET")) == {"one": 2, "two": 1, None: 1}, r.output


@case
def a_read_can_leave_the_content(run, work):
    objects = stored(20)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    for version in 2, 4:
        r = run(engine("read", 20, HEAD, items, version=version), objects=objects)
        assert r.code == 0 and Counter(seen.method for seen in r.about()) == {"HEAD": 20}, r.output
        assert r.total("Size") == 0 and r.total("CountSucc") == 20 and r.lines("HEAD requests"), r.output
    r = run(["read", "--seed-objects", "20", "-n", "40", "-o", "1KB", "-t", "2", "--read-phase-pause-seconds", "1", "--cleanup",
             "--engine-override", "storage.net.http.read.metadata.only=true"])
    assert r.code == 0 and Counter(seen.method for seen in r.about()) == {"PUT": 20, "HEAD": 40, "DELETE": 20}, r.output


@case
def what_has_no_effect_is_said(run, work):
    for text, *args in (
            ("storage.auth.token is not sent by S3 drivers, a header x-amz-security-token is", "--storage-auth-token=hidden-token"),
            ("storage.namespace is not sent by S3 drivers", "--storage-namespace=tenant"),
            ("storage.object.fsAccess has no effect on S3 drivers", "--storage-object-fsAccess=true")):
        r = run(engine("create", 5, *args))
        assert r.code == 0 and text in " ".join(r.lines("")) and "hidden-token" not in r.output, r.output


def tagging(**tags):
    return ["--storage-object-tagging-enabled=true", *(f"--storage-object-tagging-tags-{name}={value}" for name, value in tags.items())]


@case
def a_step_can_work_with_tags(run, work):
    objects = stored(20)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    document = (b'<?xml version="1.0" encoding="UTF-8"?>\n<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/">\n\t<TagSet>\n'
                b"\t\t<Tag><Key>a</Key><Value>x &amp; y</Value></Tag>\n\t\t<Tag><Key>b.c</Key><Value>2</Value></Tag>\n\t</TagSet>\n</Tagging>\n")
    given = tagging(**{"b.c": 2, "a": "x &amp; y"})
    for version in 2, 4:
        for op, method, repeat in ("update", "PUT", 1), ("read", "GET", 1), ("delete", "DELETE", 1), ("update", "PUT", 3), ("delete", "DELETE", 3):
            more = ["--load-op-recycle-mode=true"] if repeat > 1 else []
            r = run(engine(op, 20 * repeat, *given, *more, items, version=version), objects=objects)
            assert r.code == 0 and Counter(seen.method for seen in r.about()) == {method: 20 * repeat}, r.output
            assert {seen.target.partition("?")[2] for seen in r.about()} == {"tagging="} and len(r.objects) == 20, r.seen
            assert r.named() == sorted([*objects] * repeat), r.named()
            assert r.tags == ({path: document for path in objects} if op == "update" else {}), r.tags
            assert (r.total("CountSucc"), r.total("Size")) == (20 * repeat, 0), r.output
            assert f",{op.upper()}," in (r.steps[-1] / "metrics.total.csv").read_text(), op
            assert r.lines("Tagging") == ["S3 Object Tagging Mode Enabled"], r.lines("")
    with fleet(work) as workers:
        r = run(engine("update", 20, *given, items, *workers.args), objects=objects)
        assert r.code == 0 and len(r.tags) == 20, r.output
    # Tags are not an object.
    gone = stored(20) | {"/fixture/gone": []}
    items = f"--item-input-file={mixed.listing(work, {path: [('', b'', {})] for path in gone}, gone, 'gone')}"
    r = run(engine("update", 21, *given, items), objects=objects)
    assert r.code == 0 and (r.total("CountSucc"), r.total("CountFail")) == (20, 1) and len(r.objects) == 20, r.output


@case
def tags_need_a_step_of_their_own(run, work):
    objects = stored(3)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    for text, op, *args in (
            ("object tagging is not supported for CREATE", "create"),
            ("object tagging is not supported for STAT", "stat", items),
            ("needs reads without load.op.read.range", "read", items, "--load-op-read-range-size=10"),
            *(("needs storage.integrity.mode=none", op, items, f"--storage-integrity-mode={mode}",
               *(["--storage-integrity-input-provenance=external"] if op == "read" else []))
              for op in ("read", "delete") for mode in ("metadata", "METADATA")),
            ("needs storage.driver.type=s3", "read", items, *rdma_integrity.ENGINE, rdma_integrity.ONE),
            ("storage.object.tagging.tags.bad cannot be in an XML document", "update", items, *tagging(bad="a<b"))):
        r = run(engine(op, 3, *tagging(a=1), *args), objects=objects)
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)
    r = run(mixed.script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=10", *tagging(a=1), pool=items.partition("=")[2]),
            objects=objects)
    assert r.code == 1 and "object tagging is not supported for mixed steps" in r.output and not r.seen, r.output


VERSIONS = "--storage-object-versioning=true"


@case
def names_follow_the_versions_of_objects(run, work):
    loads = [stages.load("create", 30), stages.load("read"), stages.load("stat"), stages.load("delete")]
    for version in 2, 4:
        r = run([*stages.script(work, "Pipeline", loads, VERSIONS), f"--storage-auth-version={version}"], mode=Has(versioning="Enabled"))
        names = r.named("GET")
        assert r.code == 0 and len(set(names)) == 30 and all(re.search(r"~v\d+\.\+=$", name) for name in names), (r.output, names)
        assert r.named("HEAD") == r.named("DELETE") == names and not r.objects, (r.named("HEAD"), r.named("DELETE"))
        assert r.named("PUT") == sorted(name.partition("~")[0] for name in names), r.named("PUT")
    # A list has them too, for a later run.
    left = work.with_name(f"{work.name}-left.csv")
    for op, route in itertools.product(("create", "read"), ([], ["--storage-net-interfaces=lo"])):
        left.unlink(missing_ok=True)
        if op == "create":
            r = run(engine("create", 30, VERSIONS, *route, f"--item-output-file={left}"), mode=Has(versioning="Enabled"))
            made = {path: list(held) for path, held in r.objects.items()}
            expected = sorted(f"{path}~{held[-1][0]}" for path, held in made.items())
        else:
            old = {path: [*held, ("newer", b"x", {})] for path, held in made.items()}
            r = run(engine("read", 30, VERSIONS, *route, f"--item-input-file={listed}", f"--item-output-file={left}"),
                    objects=old, mode=Has(versioning="Enabled"))
            assert r.named("GET") == expected and r.total("Size") == 30 << 10, (r.output, r.named("GET"))
        names = sorted(line.split(",")[0] for line in left.read_text().splitlines())
        assert r.code == 0 and names == expected, (r.output, names)
        listed = work.with_name("listed.csv")
        listed.write_bytes(left.read_bytes())
    with fleet(work) as workers:
        r = run(engine("delete", 30, VERSIONS, f"--item-input-file={listed}", *workers.args), objects=old, mode=Has(versioning="Enabled"))
        assert r.code == 0 and r.named("DELETE") == expected, (r.output, r.named("DELETE"))
        assert {path: held[-1][0] for path, held in r.objects.items()} == dict.fromkeys(made, "newer"), r.objects
    # Without the setting, it is a part of the key as any other.
    r = run(engine("read", 30, f"--item-input-file={listed}"), objects={name: made[name.partition("~")[0]] for name in expected})
    assert r.code == 0 and {seen.target.partition("?")[2] for seen in r.about("GET")} == {""}, r.output


@case
def each_operation_is_on_the_listed_version(run, work):
    work.mkdir(exist_ok=True)
    objects = {path: [("old~1", b"x" * 1024, {}), ("new", b"y" * 1024, {})] for path in stored(10)}
    expected = sorted(f"{path}~old~1" for path in objects)
    manifest = work / "manifest.csv"
    manifest.write_text("bucket,key,size,version_id\n" + "".join(f"fixture,{path[9:]},1024,old~1\n" for path in objects))
    has = lambda: Has(versioning="Enabled")
    for op, method, *args in (("read", "GET", VERSIONS), ("stat", "HEAD", VERSIONS), ("delete", "DELETE", VERSIONS),
                              ("update", "PUT", *tagging(a=1)), ("read", "GET", *tagging()), ("delete", "DELETE", *tagging())):
        for route in [], ["--storage-net-interfaces=lo"]:
            r = run(engine(op, 10, *args, *route, f"--item-input-file={manifest}"), objects=objects, mode=has())
            assert r.code == 0 and r.named() == r.named(method) == expected, (op, args, r.output, r.named())
            left = [[held[0] for held in versions] for versions in r.objects.values()]
            assert left == [["new"] if args == [VERSIONS] and op == "delete" else ["old~1", "new"]] * 10, (op, left)
    r = run(engine("read", 10, VERSIONS, f"--item-input-file={manifest}", "--load-op-read-range-size=100"), objects=objects, mode=has(),
            storage=Ranged)
    assert r.code == 0 and r.named("GET") == expected and r.total("Size") == 1000, (r.output, r.named("GET"))
    r = run(mixed.script(work, {"get": 50, "stat": 50}, {}, "--load-op-limit-count=100", VERSIONS, pool=manifest), objects=objects, mode=has())
    assert r.code == 0 and {*r.named("GET")} | {*r.named("HEAD")} <= {*expected} and len(r.named()) == 100, (r.output, r.named())
    assert r.named("GET") and r.named("HEAD"), r.named()
    # An item list could not have these.
    r = run(engine("read", 10, VERSIONS, f"--item-input-file={manifest}", f"--item-output-file={work}.csv"), objects=objects, mode=has())
    assert r.code == 2 and "an item.output.file cannot list such objects" in r.output and not r.about(), r.output
    with fleet(work) as workers:
        r = run(engine("read", 10, VERSIONS, f"--item-input-file={manifest}", f"--item-output-file={work}.csv", *workers.args),
                objects=objects, mode=has())
        assert r.code and "an item.output.file cannot list such objects" in r.output and not r.seen, r.output
        assert not work.with_name(f"{work.name}.csv").exists()
    # Other steps use the last one, and only a DELETE has the one of its manifest.
    for op, names in ("read", [*objects]), ("delete", expected):
        r = run(engine(op, 10, f"--item-input-file={manifest}"), objects=objects, mode=has())
        assert r.code == 0 and r.named() == sorted(names), (r.output, r.named())


@case
def new_objects_do_not_get_the_versions_of_a_list(run, work):
    work.mkdir(exist_ok=True)
    names = [f"o{i}" for i in range(10)]
    manifest, items = work / "manifest.csv", work / "items.csv"
    manifest.write_text("bucket,key,size,version_id\n" + "".join(f"fixture,{name},1024,other\n" for name in names))
    items.write_text("".join(f"{name}~other,{i},1024,0/0\n" for i, name in enumerate(names)))
    for given in manifest, items:
        loads = [stages.load("create", input=stages.file(given)), stages.load("read"), stages.load("delete")]
        r = run([*stages.script(work, "Pipeline", loads, VERSIONS, item={"output": {"path": "/fixture"}})], mode=Has(versioning="Enabled"))
        assert r.code == 0 and r.named("PUT") == sorted(f"/fixture/{name}" for name in names), (given, r.output, r.named("PUT"))
        assert r.named("GET") == r.named("DELETE") and not r.objects, (r.named("GET"), r.named("DELETE"))
        assert {name.partition("~")[0] for name in r.named("GET")} == {*r.named("PUT")} and "other" not in str(r.named("GET")), r.named("GET")


@case
def each_load_knows_what_the_one_before_it_has_found(run, work):
    work.mkdir(exist_ok=True)
    names = [f"/fixture/k{i}" for i in range(30)]
    objects = {name: [(f"v{i}", b"x" * 16, {})] for i, name in enumerate(names)}
    items, left = mixed.listing(work, objects, names, "items"), work / "left.csv"
    # The answers about tags name no version, and this load takes the objects in another order.
    first = stages.load("read", input=stages.file(items))
    first["load"] |= {"batch": {"size": 10}}
    first["load"]["op"] |= {"shuffle": True}
    first["storage"] = {"object": {"tagging": {"enabled": True}}}
    expected = sorted(f"{name}~v{i}" for i, name in enumerate(names))
    for route in [], ["--storage-net-interfaces=lo"]:
        r = run(stages.script(work, "Pipeline", [first, stages.load("read"), stages.load("delete")], VERSIONS, *route),
                objects=objects, mode=Has(versioning="Enabled"))
        assert r.code == 0 and r.named("DELETE") == expected, (r.output, r.named("DELETE"))
    r = run(stages.script(work, "Pipeline", [first, stages.load("read"), stages.load("noop", output=stages.file(left))], VERSIONS),
            objects=objects, mode=Has(versioning="Enabled"))
    assert r.code == 0 and sorted(stages.listed(left)) == expected, (r.output, r.named())


@case
def a_load_without_requests_has_looked_at_no_bucket(run, work):
    work.mkdir(exist_ok=True)
    objects = {"/fixture/k": [("old", b"x" * 16, {})]}
    items = work / "items.csv"
    items.write_text("/fixture/k~old,0,16,0/0\n/missing/k~old,0,16,0/0\n")
    first = stages.load("noop", input=stages.file(items))
    with fleet(work, 2) as workers:
        for route in [], workers.args:
            r = run(stages.script(work, "Pipeline", [first, stages.load("noop"), stages.load("delete")], VERSIONS, *route), objects=objects, mode=Has())
            assert r.code == 1 and 'target bucket "missing" does not exist' in r.output, r.output
            assert not r.versioning() and not r.about(), (r.versioning(), r.about())
            r = run(stages.script(work, "Pipeline", [first, stages.load("delete")], VERSIONS, *route), objects=objects, mode=Has(["fixture", "missing"]))
            assert r.code == 0 and r.named("DELETE") == ["/fixture/k~old", "/missing/k~old"], (r.output, r.named())


@case
def no_operation_goes_to_another_version(run, work):
    work.mkdir(exist_ok=True)
    manifest, left = work / "manifest.csv", work / "left.csv"
    header, versions = "bucket,key,size,version_id\n", {"storage": {"object": {"versioning": True}}}
    old = {"/fixture/k": [("old~1", b"x" * 16, {})]}
    manifest.write_text(header + "fixture,k,16,old~1\n")
    create, read, delete = stages.load("create", 1, input=stages.file(manifest)), stages.load("read"), stages.load("delete")
    pipeline = lambda *loads, **item: stages.script(work, "Pipeline", loads, item={"output": {"path": "/fixture"} | item})
    has = lambda: Has(versioning="Enabled")
    routes = [], ["--storage-net-interfaces=lo"]
    # The object has got another version, which only the step with the setting knows.
    for route in routes:
        r = run([*pipeline(create, read, delete), *route], objects=old, mode=has())
        assert r.code == 0 and r.named() == ["/fixture/k"] * 3, (r.output, r.named())
        left.unlink(missing_ok=True)
        r = run([*pipeline(create, read, file=str(left)), VERSIONS, *route], objects=old, mode=has())
        assert r.code == 0 and r.named("GET") == ["/fixture/k~v1.+="], (r.output, r.named())
        assert left.read_text().startswith("/fixture/k~v1.+=,"), left.read_text()
    # Without any request, the version stays.
    noop = stages.load("noop")
    left.unlink(missing_ok=True)
    r = run([*pipeline(create, noop, file=str(left)), VERSIONS], objects=old, mode=has())
    assert r.code == 0 and left.read_text().startswith("/fixture/k~v1.+=,"), (r.output, left.read_text())
    left.write_text("/fixture/k~old,0,16,0/0\n")
    named = {"/fixture/k": [("old", b"x" * 16, {})], "/fixture/k~old": [("null", b"y" * 16, {})]}
    listed = stages.load("noop", input=stages.file(left))
    for args, target in ([], "k~old"), ([VERSIONS], "k?versionId=old"):
        r = run([*pipeline(listed, delete), *args], objects=named, mode=has())
        assert r.code == 0 and [seen.target for seen in r.about()] == [f"/fixture/{target}"], (r.output, r.named())
    for loads in (create, delete | versions), (create | versions, delete), (create | versions, noop), (listed, delete | versions):
        r = run(pipeline(*loads), objects=old, mode=has())
        assert r.code == 1 and "every load of a pipeline needs the same storage.object.versioning" in r.output and not r.seen, r.output
    # A service that sends another one has failed.
    first = stages.load("read", input=stages.file(manifest))
    for route in routes:
        r = run([*pipeline(first, delete), VERSIONS, *route], objects=old, mode=has(), storage=Wrong)
        said = (r.steps[-1] / "errors.log").read_text()
        assert r.code == 1 and r.named() == ["/fixture/k~old~1"] and "another version of the object" in said, (r.output, said, r.named())
    # The answer to a ranged read names the version too.
    two = {"/fixture/k~1": [("null", b"x" * 16, {}), ("new", b"y" * 16, {})]}
    manifest.write_text(header + "fixture,k~1,16,\n")
    size = ["--load-op-read-range-size=4", "--load-op-read-range-offset=0"]
    for route in routes:
        left.unlink(missing_ok=True)
        r = run(engine("read", 1, VERSIONS, *size, *route, f"--item-input-file={manifest}", f"--item-output-file={left}"),
                objects=two, mode=has(), storage=Ranged)
        assert r.code == 0 and left.read_text().startswith("/fixture/k~1~new,"), (r.output, left.read_text())
    manifest.write_text(header + "fixture,k~1,16,null\n")
    r = run(engine("read", 1, VERSIONS, *size, f"--item-input-file={manifest}"), objects=two, mode=has(), storage=WrongRange)
    (row,) = ranges.Run.evidence(r)
    assert r.code == 1 and (row["response_validation_failures"], row["transport_failures"]) == (1, 0), (r.output, row)
    manifest.write_text(header + "fixture,k~1,16,\n")
    ranged = first | {"load": first["load"] | {"op": first["load"]["op"] | {"read": {"range": {"size": 4, "offset": 0}}}}}
    r = run([*pipeline(ranged, delete), VERSIONS], objects=two, mode=has(), storage=Ranged)
    assert r.code == 0 and r.named("DELETE") == ["/fixture/k~1~new"], (r.output, r.named())


@case
def an_answer_about_another_version_is_a_failure(run, work):
    work.mkdir(exist_ok=True)
    manifest = work / "manifest.csv"
    manifest.write_text("bucket,key,size,version_id\nfixture,k,16,old\n")
    given, objects = f"--item-input-file={manifest}", {"/fixture/k": [("old", b"x" * 16, {})]}
    lo = "--storage-net-interfaces=lo"
    batch = lambda *args: ["delete", "--items-file", str(manifest), "--delete-batch-size", "1", "--verification-timeout", "1s", *args]
    steps = [engine(op, 1, *more, *tagging(a=1), given) for op in ("update", "read", "delete") for more in ([], [lo])]
    steps += [engine("delete", 1, *more, given) for more in ([], [lo], [VERSIONS])]
    # Whether the step works with versions or not.
    for args in steps:
        for storage in Names, NamesTwo:
            r = run(args, objects=objects, mode=Has(versioning="Enabled"), storage=storage)
            assert r.steps, r.output
            said = (r.steps[-1] / "errors.log").read_text()
            assert r.code == 1 and len(r.about()) == 1 and "another version of the object" in said, (args, r.output, said)
        r = run(args, objects=objects, mode=Has(versioning="Enabled"))
        assert r.code == 0 and "versionId=old" in r.about()[0].target, (args, r.output, r.about())
    # Without one, the answer can be about any version, but only one.
    plain = mixed.listing(work, objects, objects, "plain")
    for storage, good in (Names, True), (NamesTwo, False):
        r = run(engine("read", 1, *tagging(a=1), f"--item-input-file={plain}"), objects=objects, mode=Has(versioning="Enabled"), storage=storage)
        assert (r.code == 0) == good and (good or "unusable name" in (r.steps[-1] / "errors.log").read_text()), (r.output, r.about())
    both = objects | {"/fixture/p": [("new", b"x" * 16, {})]}
    pool = mixed.listing(work, both, ["/fixture/p"], "pool")
    for route in [], [lo]:
        r = run(mixed.script(work, {"delete": 99, "stat": 1}, {}, "--load-op-limit-count=40", *route, pool=pool, deletes=manifest),
                objects=both, mode=Has(versioning="Enabled"), storage=Names)
        said = (r.steps[-1] / "errors.log").read_text()
        assert r.named("DELETE") == ["/fixture/k~old"] and "1 storage operations failed" in said and "another version" in said, (r.output, said)
    # No budget allows that, and nothing else is deleted after it.
    rows = lambda r, name: list(csv.DictReader((r.steps[-1] / name).read_text().splitlines()))
    more = objects | {f"/fixture/l{i}": [("new", b"x" * 16, {})] for i in range(9)}
    several = work / "several.csv"
    several.write_text(manifest.read_text() + "".join(f"fixture,l{i},16,new\n" for i in range(9)))
    for route in [], ["--interfaces=lo"]:
        r = run(batch("-t", "1", "--items-file", str(several), *route), objects=more, mode=Has(versioning="Enabled"), storage=Names)
        assert r.code == 1 and "another version of the object" in (r.steps[-1] / "errors.log").read_text(), r.output
        (wrong,), (request,) = [row for row in rows(r, "delete.objects.csv") if row["request_id"]], rows(r, "delete.requests.csv")
        assert wrong["key"] == "k" and wrong["error_classification"] == "protocol" and "another version" in wrong["error"], (wrong, r.output)
        assert len(r.named("DELETE")) == 1 and int(request["duration_us"]) > 0, (r.named(), request)
        # Whatever the status is.
        r = run(batch("-t", "1", "--items-file", str(several), *route), objects=more, mode=Has(versioning="Enabled"), storage=Astray,
                damage=lambda method, number, path, version: 403 if method == "DELETE" and version == "old" else None)
        assert r.code == 1 and "another version of the object" in (r.steps[-1] / "errors.log").read_text(), r.output
        assert len(r.named("DELETE")) == 1, r.named()
    # That another version is not there does not prove that the selected one is gone.
    r = run(batch("--validate-inventory"), objects=objects, mode=Has(versioning="Enabled"), storage=Astray)
    (left,) = rows(r, "delete.verification.csv")
    assert r.code == 1 and (left["pre_presence"], left["post_presence"]) == ("present", "unresolved"), (r.output, left)
    r = run(batch("--validate-inventory"), objects=objects, mode=Has(versioning="Enabled"))
    assert r.code == 0, r.output
    # It does not prove that the selected one is there either.
    r = run(batch("--validate-inventory"), objects=objects, mode=Has(versioning="Enabled"), storage=Names)
    said = (r.steps[-1] / "messages.log").read_text()
    assert r.code == 1 and "pre-validation failed for 1" in r.output and "another version of the object" in said and not r.named("DELETE"), (
        r.output, said, r.named())
    # Nor is it evidence.
    for storage in Names, NamesTwo:
        for route in [], [lo]:
            left = work / f"{storage.__name__}{len(route)}.csv"
            r = run(engine("delete", 1, VERSIONS, "--storage-integrity-mode=metadata", "--storage-integrity-input-provenance=external",
                           given, f"--item-output-file={left}", *route), objects=objects, mode=Has(versioning="Enabled"), storage=storage)
            said = (r.steps[-1] / "errors.log").read_text()
            assert r.code == 1 and "another version of the object" in said and left.read_text().count("\n") == 1, (r.output, said)
    # Nobody knows which one a new object has.
    r = run(engine("create", 1, VERSIONS), mode=Has(versioning="Enabled"), storage=NamesTwo)
    assert r.code == 1 and "unusable name" in (r.steps[-1] / "errors.log").read_text(), r.output


@case
def a_list_has_the_version_of_the_last_operation(run, work):
    work.mkdir(exist_ok=True)
    items, left = work / "items.csv", work / "left.csv"
    items.write_text("k,0,16,0/0\n")
    for route in [], ["--storage-net-interfaces=lo"]:
        left.unlink(missing_ok=True)
        # The second operation begins later, but before the first one has an answer.
        r = run(engine("create", 2, VERSIONS, "--load-op-recycle-mode=true", "--load-op-limit-rate=4", *route, f"--item-input-file={items}", f"--item-output-file={left}"),
                mode=Has(versioning="Enabled"), storage=Late)
        assert r.code == 0 and left.read_text() == "/fixture/k~v2.+=,0,16,0/0\n", (r.output, left.read_text())


@case
def steps_with_tags_take_versions_from_a_manifest(run, work):
    work.mkdir(exist_ok=True)
    manifest, items, left = work / "manifest.csv", work / "items.csv", work / "left.csv"
    manifest.write_text("bucket,key,size,version_id\nfixture,k,16,old\n")
    items.write_text("/fixture/k~old,0,16,0/0\n")
    objects = {"/fixture/k": [("old", b"x" * 16, {})], "/fixture/k~old": [("new", b"y" * 16, {})]}
    tagged = {"storage": {"object": {"tagging": {"enabled": True}}}}
    tags = lambda given, *args: engine("update", 1, *tagging(a=1), f"--item-input-file={given}", *args)
    target = lambda r: [seen.target for seen in r.about()]
    # As in v5, a list has versions only for steps with versioning.
    for given, args, expected in ((manifest, [], "k?tagging=&versionId=old"), (items, [], "k~old?tagging="),
                                  (items, [VERSIONS], "k?tagging=&versionId=old")):
        r = run(tags(given, *args), objects=objects, mode=Has(versioning="Enabled"))
        assert r.code == 0 and target(r) == [f"/fixture/{expected}"], (r.output, target(r))
    listed = f"--item-output-file={left}"
    for kind in "single", "pipeline":
        given = tags(manifest, listed) if kind == "single" else stages.script(
            work, "Pipeline", [stages.load("read", input=stages.file(manifest)), stages.load("update")], *tagging(a=1), listed)
        r = run(given, objects=objects, mode=Has(versioning="Enabled"))
        assert r.code and "only with storage.object.versioning=true" in r.output and not r.about() and not left.exists(), (kind, r.output)
    # Of weighted loads, the setting of one says nothing about another.
    r = run(stages.script(work, "Weighted", [
        stages.weighted("read", 50, 1, input=stages.file(items)) | {"storage": {"object": {"versioning": True}}},
        stages.weighted("read", 50, 1, input=stages.file(manifest), output=stages.file(left)) | tagged]), objects=objects, mode=Has(versioning="Enabled"))
    assert r.code and "only with storage.object.versioning=true" in r.output and not r.about() and not left.exists(), r.output
    r = run(tags(manifest, listed, VERSIONS), objects=objects, mode=Has(versioning="Enabled"))
    assert r.code == 0 and left.read_text() == "/fixture/k~old,0,16,0/0\n", (r.output, left.read_text())


@case
def a_name_can_look_like_one_with_a_version(run, work):
    left = work.with_name(f"{work.name}-left.csv")
    for state in "Suspended", "Enabled":
        left.unlink(missing_ok=True)
        r = run(engine("create", 10, VERSIONS, "--item-naming-prefix=a~b", f"--item-output-file={left}"), mode=Has(versioning=state))
        names = [line.split(",")[0] for line in left.read_text().splitlines()]
        assert r.code == 0 and all(name.count("~") == 2 and name.endswith("~null") == (state == "Suspended") for name in names), (r.output, names)
        # The service calls it that.
        objects = {path: [(version or "null", data, meta) for version, data, meta in held] for path, held in r.objects.items()}
        r = run(engine("read", 10, VERSIONS, f"--item-input-file={left}"), objects=objects, mode=Has(versioning=state))
        assert r.code == 0 and r.named("GET") == sorted(names) and r.total("CountSucc") == 10, (r.output, r.named("GET"))
    # What a key starts with is no version, whatever path comes before it.
    for state in "Suspended", "Enabled":
        left.unlink(missing_ok=True)
        r = run(engine("create", 10, VERSIONS, "--item-naming-prefix=~k", f"--item-output-file={left}"), mode=Has(versioning=state))
        names = sorted(r.objects)
        assert r.code == 0 and len(names) == 10 and all(name.startswith("/fixture/~k") for name in names), (r.output, names)
        r = run(engine("create", 10, VERSIONS, f"--item-input-file={left}", path="/copy"), mode=Has(versioning=state))
        assert r.code == 0 and sorted(r.objects) == ["/copy" + name for name in names], (r.output, sorted(r.objects))
    bare = work.with_name(f"{work.name}-bare.csv")
    bare.write_text("~k0,0,1024,0/0\nk~v1,0,1024,0/0\n")
    r = run(engine("read", 2, VERSIONS, f"--item-input-file={bare}", "--item-input-path=/fixture/sub", path=""))
    assert sorted(r.named("GET")) == ["/fixture/sub/k~v1", "/fixture/sub/~k0"], (r.output, r.named("GET"))
    # A slash before a key does not make it a bucket.
    bare.write_text("/k~old,0,16,0/0\n")
    objects = {"/fixture/k": [("old", b"x" * 16, {}), ("new", b"y" * 16, {})], "/fixture/k~old": [("new", b"z" * 16, {})]}
    for args, target in ([], "k~old"), ([VERSIONS], "k?versionId=old"):
        r = run(engine("delete", 1, *args, f"--item-input-file={bare}", "--item-input-path=/fixture", path=""),
                objects=objects, mode=Has(versioning="Enabled"))
        assert r.code == 0 and [seen.target for seen in r.about()] == [f"/fixture/{target}"], (r.output, r.about())
    # Nobody could find this one in a list.
    for names in "v~{}", "v/{}", "v,{}":
        work.with_name(f"{work.name}.csv").unlink(missing_ok=True)
        r = run(engine("create", 10, VERSIONS, f"--item-output-file={work}.csv"), mode=Has(versioning="Enabled", names=names))
        assert r.code == 1 and r.total("CountFail") == 10, r.output


@case
def a_mixed_step_deletes_the_versions_that_it_made(run, work):
    r = run(mixed.script(work, {"put": 60, "delete": 40}, {}, "--load-op-limit-count=200", VERSIONS, output="/fixture"),
            mode=Has(versioning="Enabled"))
    deleted = r.named("DELETE")
    assert r.code == 0 and deleted and all("~v" in name for name in deleted), (r.output, deleted)
    assert {name.partition("~")[0] for name in deleted}.isdisjoint(r.objects), deleted
    # Its list has each object that it made, also if it is gone.
    made = mixed.Run.created(r)
    left = {f"{path}~{held[-1][0]}" for path, held in r.objects.items()}
    assert sorted(made) == sorted({*deleted, *left}) and sorted(name.partition("~")[0] for name in made) == r.named("PUT"), made


@case
def a_bucket_can_get_versions(run, work):
    left = "SPT left it alone, and the run goes on un-versioned"
    unread = "could not read the versioning state ({}); SPT sent no request to enable it, and the run goes on un-versioned"
    other = "the versioning status \"{}\" is neither Enabled nor Suspended; " + left
    document = lambda text: VERSIONING.format(f"<Status>{text}</Status>").encode()
    get, put = ("GET", "fixture?versioning"), ("PUT", "fixture?versioning")
    for state, replies, asked, level, text in (
            ("Enabled", (), "GET", "INFO", "versioning is already enabled"),
            (None, (), "GET PUT", "WARN", "versioning enabled by this run (the bucket had never been versioned)"),
            (document(" "), (), "GET PUT", "WARN", "versioning enabled by this run (the bucket had never been versioned)"),
            ("Suspended", (), "GET", "WARN", f"versioning is suspended; {left}"),
            (document("On\n hold"), (), "GET", "WARN", other.format("On hold")),
            (document("x" * 70), (), "GET", "WARN", other.format("x" * 64 + "...")),
            (b"<Error/>", (), "GET", "WARN", unread.format("GET ?versioning returned a body that is not a VersioningConfiguration SPT can read")),
            (None, {get: 403}, "GET", "WARN", unread.format("GET ?versioning returned 403")),
            (None, {put: 403}, "GET PUT", "WARN", "could not enable versioning (PUT ?versioning returned 403); the run goes on un-versioned"),
            (None, {put: 504}, "GET PUT", "WARN",
             "this run may have enabled versioning (PUT ?versioning returned 504; the bucket had never been versioned)"),
            (None, {put: "lost"}, "GET PUT", "WARN",
             "this run may have enabled versioning (the connection failed; the bucket had never been versioned)")):
        for name in VERSIONS, "--storage-net-http-versioning=true":
            r = run(engine("create", 5, name), mode=Has(["fixture"], replies, state))
            about = [method for method, _ in r.versioning()]
            assert r.code == 0 and about == asked.split() and r.total("CountSucc") == 5, (state, about, r.output)
            assert all("Content-MD5" in seen.headers for seen in r.about("PUT", objects=False)), r.seen
            logs = {"INFO": "messages.log", "WARN": "errors.log"}
            assert r.lines("bucket fixture:", name=logs.pop(level)) == [f"bucket fixture: {text}"], (r.lines(""), r.lines("", name="errors.log"))
            assert not r.lines("bucket fixture:", name=logs.popitem()[1]), r.lines("")
    r = run(engine("create", 5), mode=Has())
    assert r.code == 0 and not r.versioning(), r.seen
    # Any load can need them, if it has operations.
    versions = {"storage": {"object": {"versioning": True}}}
    for kind, loads, asked in (("Pipeline", [stages.load("create", 10) | versions, stages.load("read") | versions], True),
                               ("Weighted", [stages.weighted("create", 50, 10), stages.weighted("create", 50, 10) | versions], True),
                               ("Weighted", [stages.weighted("create", 50, 10), stages.weighted("create", 0, 10) | versions], False)):
        r = run(stages.script(work, kind, loads), mode=Has())
        assert r.code == 0 and r.versioning() == [("GET", "fixture"), ("PUT", "fixture")] * asked, (kind, r.output, r.versioning())


@case
def a_change_of_a_bucket_is_in_the_log_if_the_step_ends(run, work):
    def slow(_):
        time.sleep(1.5)
    unknown = ("bucket fixture: this run may have enabled versioning (the step ended before the answer to PUT ?versioning; "
               "the bucket had never been versioned)")
    has = lambda: Has(replies={("PUT", "fixture?versioning"): slow})
    with fleet(work, 2) as workers:
        for args in [], workers.args:
            r = run(engine("create", 50, VERSIONS, *args), mode=has(), stop=lambda server: server.count["PUT VERSIONING"])
            assert r.code == 1 and r.lines("bucket fixture:", name="errors.log") == [unknown] and not r.objects, (
                r.code, r.output, r.lines("", name="errors.log"))
        # Nobody asks again while the step runs.
        refused = Has(replies={("PUT", "fixture?versioning"): lambda n: n <= 2 and 403})
        r = run(engine("create", 50, VERSIONS, *workers.args), mode=refused)
        said, = r.lines("bucket fixture:", name="errors.log")
        assert r.code == 0 and "could not enable versioning" in said and r.count["GET VERSIONING"] == r.count["PUT VERSIONING"] == 2, (
            r.output, said, r.versioning())
        # A worker cannot change it, and the others can.
        for refused in 1, 2:
            mode = Has(replies={("PUT", "fixture?versioning"): lambda n: n == refused and 403})
            r = run(engine("create", 50, VERSIONS, *workers.args), mode=mode)
            said, = r.lines("bucket fixture:", name="errors.log")
            assert r.code == 0 and "versioning enabled by this run" in said, (r.output, said)


@case
def no_bucket_changes_before_all_are_there(run, work):
    loads = [stages.weighted("create", 50, 10), stages.weighted("create", 50, 10)]
    for load, path, provision in zip(loads, ("/a", "/b"), (True, False)):
        load["item"]["output"] = {"path": path}
        load["storage"] = {"targetBucket": {"provision": provision}}
    r = run(stages.script(work, "Weighted", loads, VERSIONS), mode=Has(["a"]))
    assert r.code == 1 and 'target bucket "b" does not exist' in r.output and not r.versioning(), (r.output, r.versioning())
    r = run(stages.script(work, "Weighted", loads, VERSIONS), mode=Has(["b"]))
    # The server has one state for both of them.
    assert r.code == 0 and r.versioning() == [("GET", "a"), ("PUT", "a"), ("GET", "b")], (r.output, r.versioning())
    # A worker has only looked for its own buckets.
    objects = {path: [("v", b"x", {})] for path in ("/a/1", "/b/1")}
    items = mixed.listing(work, objects, objects, "items")
    with fleet(work, 2) as workers:
        for replies, there in ({}, ["a"]), ({}, ["b"]), ({("HEAD", "b"): 403}, ["a", "b"]), ({}, ["a", "b"]):
            r = run(engine("read", 2, VERSIONS, f"--item-input-file={items}", *workers.args), objects=objects, mode=Has(there, replies))
            fine = there == ["a", "b"] and not replies
            assert (r.code == 0) == fine and {name for _, name in r.versioning()} == ({"a", "b"} if fine else set()), (r.output, r.versioning())


@case
def each_bucket_is_named_once(run, work):
    with fleet(work) as workers:
        r = run(engine("create", 60, VERSIONS, "--storage-targetBucket-count=3", *workers.args, path="/ps"),
                mode=Has([f"ps-{i}" for i in range(3)], versioning="Enabled"))
        said = [f"bucket ps-{i}: versioning is already enabled" for i in range(3)]
        assert r.code == 0 and r.lines("versioning is") == said, (r.output, r.lines(""))


@case
def settings_are_checked_before_any_request(run, work):
    work.mkdir(exist_ok=True)
    objects = stored(3)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    bad, header = work / "bad.csv", "--storage-net-http-headers"
    bad.write_text("/fixture,user\n")
    auth = f"--storage-auth-file={bad}"
    for text, args in (
            *((f"storage.net.http.headers.{name} is set by SPT itself", [f"{header}-{name}=1"])
              for name in ("Host", "content-length", "Content-MD5", "Range", "Authorization", "x-amz-date", "x-amz-copy-source", "x-amz-rdma-token",
                           "X-Amz-Meta-SPT-Integrity-Size")),
            ("storage.net.http.headers.User-Agent is too long", [f"{header}-User-Agent={'a' * 513}"]),
            ("storage.net.http.headers.x-amz-checksum-crc32 cannot be combined", [f"{header}-x-amz-checksum-crc32=1", *checksum("sha1")]),
            ("storage.net.http.headers.X-Own has characters that a header cannot have", [f"{header}-X-Own=\u00fc"]),
            ("unsupported configuration expression in storage.net.http.headers.X-Own", [f"{header}-X-Own=#{{date:now()}}"]),
            *(("a configuration expression gives another one in storage-net-http-headers", [f"{header}-X-Own=%{{'{mark}'}}{{1}}"])
              for mark in "$#%"),
            ("a configuration expression gives another one in storage.net.http.headers.X-Own", [f"{header}-X-Own=%{{'$'}}{{1}}-${{1}}"]),
            ("a configuration expression gives another one in storage-net-http-uri-args", ["--storage-net-http-uri-args-a=%{'%'}{1+1}"]),
            ("a header in storage.net.http.headers is set by SPT itself", [f"{header}-X-Amz-Date=${{1}}"]),
            ("unsupported configuration expression in storage.net.http.uri.args", ["--storage-net-http-uri-args-a=${b}"]),
            ("storage.net.http.uri.args has an argument that only SPT itself sends", ["--storage-net-http-uri-args-a=${'1&tagging'}"]),
            ("storage.net.http.uri.args needs percent-encoded names and values", ["--storage-net-http-uri-args-a=b c"]),
            # The evidence would be about another object, or about more than what the request did.
            *(("storage.net.http.uri.args has an argument that only SPT itself sends", [f"--storage-net-http-uri-args-{given}"])
              for given in ("versionId=old", "tagging=", "a=1&uploadId=1")),
            ("expected one of md5, crc32, crc32c, sha1, sha256, crc64-nvme", checksum("crc64nvme")),
            ("cannot read storage.auth.file", ["--storage-auth-file=/nowhere/users"]),
            ("storage.auth.file line 1 needs a path, a user and a secret", [auth]),
            ("cannot be combined with storage.auth.file", [auth, "--storage-targetBucket-count=2"]),
            ("needs the content of objects and storage.net.http.read.metadata.only=false",
             [HEAD, items, "--load-op-type=read", "--load-op-read-range-size=10"]),
            ("storage.integrity.mode=metadata reads the content of objects",
             [HEAD, items, "--load-op-type=read", "--storage-integrity-mode=metadata", "--storage-integrity-input-provenance=external"])):
        r = run(engine("create", 3, *args), objects=objects)
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)
    with fleet(work) as workers:
        r = run(engine("create", 30, auth, *workers.args))
        assert r.code == 2 and "storage.auth.file is unavailable with workers" in r.output and not r.seen, r.output


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
