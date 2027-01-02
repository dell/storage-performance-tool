"""Large objects in parts, stored and read by the unmodified binary against a loopback S3 server.

The server keeps the uploads and notes every request. It puts an object
together only from the parts that the client names, in their order, and no
upload may be left open.
"""

import csv
import hashlib
import json
import socket
import threading
import time
import xml.etree.ElementTree as xml
from collections import Counter
from contextlib import contextmanager
from urllib.parse import parse_qs, urlsplit
from xml.sax.saxutils import escape

import buckets
import integrity
import ranges
import rdma_integrity
import stages
from endpoints import LOOKS, STORE, names
from integrity import describe, fleet, stored
from mixed import listing
from options import CHECKSUMS, VERSIONING, checksum
from rdma_integrity import ENGINE, fake, prepare
from stages import file, listed, load, script, weighted

PARTS, FATES = "parts.upload.csv", "multipart.lifecycle.csv"
PARTS_HEADER = "Phase,ItemPath,UploadId,PartNumber,StartTs,Duration[us],Latency[us],Bytes".split(",")
FATES_HEADER = "timestamp,node,step,driver,bucket,key,upload_id,state,abort_attempted,abort_succeeded,error".split(",")
LO = ["--storage-net-interfaces=lo"]
SPACES = b" " * 9000
HEAD, REFUSED = b"<?xml version='1.0'?>", b"<Error><Code>InternalError</Code></Error>"
# S3 can find out that it cannot complete an upload after it has begun its answer.
REFUSALS = {"refused": HEAD + b"\n   " + REFUSED, "late": SPACES + HEAD + b"\n   " + SPACES + REFUSED,
            "very late": HEAD + SPACES * 8 + REFUSED, "marked": b"\xef\xbb\xbf" + HEAD + b"<!-- > -->" + REFUSED}


class Server(integrity.Server):
    def __init__(self, *args, **settings):
        super().__init__(*args, **settings)
        # What the other servers do with this is for whole objects.
        self.trouble, self.damage = self.damage, None
        self.uploads, self.flying, self.most = {}, Counter(), Counter()
        self.started = self.completed = 0
        self.algorithms = set()
        if self.mode == "listed":
            self.version = "v{}.+="  # Lists have none with a slash.

    def begin(self, *names):
        for name in names:
            self.flying[name] += 1
            kind = name[0]
            self.most[kind] = max(self.most[kind], self.flying[name])

    def end(self, *names):
        for name in names:
            self.flying[name] -= 1


class Storage(ranges.Storage):
    upload = "{}/+ &=~"  # What the service calls the upload with this number.
    exact = True  # The client keeps the quotes of tags, and its parts have a checksum only if it has said so before.

    def arguments(self):
        return parse_qs(urlsplit(self.path).query, keep_blank_values=True)

    @contextmanager
    def noted(self, kind, path, part=None):
        """What is wrong with the request, which is over before the client has an answer."""
        server, names = self.server, [("all",), ("object", path)]
        with server.lock:
            server.count[kind] += 1
            number = server.count[kind]
            server.log.append((kind, path, part, time.monotonic()))
            server.begin(*names)
        try:
            yield server.trouble(kind, number, path, part) if server.trouble else None
        finally:
            with server.lock:
                server.end(*names)

    def refuse(self, wrong):
        """Answer with this status, or close the connection."""
        if wrong == "gone":
            # Nobody gets another connection.
            self.server.socket.shutdown(socket.SHUT_RDWR)
        if wrong in ("cut", "gone"):
            self.close_connection = True
        else:
            self.reply(wrong, b"<Error><Code>Fixture</Code></Error>")

    def checksums(self, data):
        found = [(name, value, own) for name, own in CHECKSUMS.values() if (value := self.headers.get(name))]
        assert all(value == own(data) for _, value, own in found), found
        return [(name, value) for name, value, _ in found]

    def do_POST(self):
        path, query, server = self.target()[0], self.arguments(), self.server
        # The AWS SDK does not say that it sends nothing.
        body = self.rfile.read(int(self.headers["Content-Length"] or 0))
        if "uploads" in query:
            assert set(query) == {"uploads"} and not body, self.path
            meta = {k.lower(): v for k, v in self.headers.items() if k.lower().startswith("x-amz-meta-")}
            assert set(meta) <= set(self.signed()), self.signed()
            with self.noted("INIT", path) as wrong:
                if not isinstance(wrong, int) and wrong not in ("cut", "gone", "denied", "denied late"):
                    with server.lock:
                        server.started += 1
                        name = self.upload.format(server.started)
                        server.begin(("uploads",))
                        algorithm = self.headers.get("x-amz-checksum-algorithm")
                        server.algorithms.add(algorithm)
                        server.uploads[name] = {"path": path, "meta": meta, "parts": {}, "algorithm": algorithm}
            if isinstance(wrong, int) or wrong in ("cut", "gone"):
                return self.refuse(wrong)
            if wrong in ("denied", "denied late"):
                # An ID means nothing there, even if the answer has no end.
                self.close_connection = True
                text = b"<Error><Code>AccessDenied</Code><UploadId>x</UploadId>"
                self.fails(403, text + b"</Error>")
                self.wfile.write(f"HTTP/1.1 403 Forbidden\r\nContent-Length: {len(text) + 9}\r\n\r\n".encode() + text)
                if wrong == "denied late":
                    time.sleep(4)
                return None
            name = {"no-id": "", "blank-id": "<UploadId> </UploadId>"}.get(wrong, f"<UploadId>{escape(name)}</UploadId>")
            root = "InitiateMultipartUploadResult"
            text = f"<?xml version='1.0'?><{root} xmlns='http://s3.amazonaws.com/doc/2006-03-01/'><Key>k</Key>{name}</{root}>"
            if wrong in ("lost", "broken", "held"):
                # The upload is there, but the client does not get all of the answer.
                self.close_connection = True
                if wrong != "lost":
                    # Even the last character is cut.
                    text = text.encode() + "é".encode()[:1]
                    self.wfile.write(f"HTTP/1.1 200 OK\r\nContent-Length: {len(text) + 1}\r\n\r\n".encode() + text)
                if wrong == "held":
                    time.sleep(4)
                return None
            return self.reply(200, text.encode())
        assert set(query) == {"uploadId"}, self.path
        (name,) = query["uploadId"]
        with self.noted("COMPLETE", path) as wrong:
            upload = server.uploads[name]
            assert upload["path"] == path, upload
            version = []
            if wrong in (None, "noted"):
                # That of the AWS SDK has a namespace.
                document, tag = xml.fromstring(body), lambda element: element.tag.rpartition("}")[2]
                assert tag(document) == "CompleteMultipartUpload", body
                named = [{tag(child): child.text for child in part} for part in document]
                expected = [{"PartNumber": str(number), **names} for number, (_, names) in sorted(upload["parts"].items())]
                for names in [] if self.exact else expected + named:
                    names["ETag"] = names["ETag"].strip('"')
                assert named == expected, (named, expected)
                data = b"".join(data for _, (data, _) in sorted(upload["parts"].items()))
                with server.lock:
                    del server.uploads[name]
                    server.end(("uploads",))
                    versions = server.objects.setdefault(path, [])
                    server.completed += 1
                    number = server.version.format(server.completed) if server.versioned else ""
                    versions.append((number, data, upload["meta"]))
                    version = [("x-amz-version-id", number)] if number else []
        if wrong in REFUSALS:
            self.fails(200, REFUSALS[wrong])
            return self.reply(200, REFUSALS[wrong])
        if wrong not in (None, "noted"):
            return self.refuse(wrong)
        # A comment begins at the end of the client's buffer.
        before = HEAD.ljust(65532) + b"<!-- ok -->" if wrong else b""
        self.reply(200, before + b"<CompleteMultipartUploadResult><ETag>x</ETag></CompleteMultipartUploadResult>", version)

    def do_PUT(self):
        query, server = self.arguments(), self.server
        if "partNumber" not in query:
            with server.lock:
                server.count["WHOLE"] += 1
            return super().do_PUT()
        assert set(query) == {"partNumber", "uploadId"}, self.path
        (path, _), (number,), (name,) = self.target(), query["partNumber"], query["uploadId"]
        data, headers = self.receive()
        assert not any(header.lower().startswith("x-amz-meta-") for header in self.headers), self.headers
        number, sums = int(number), self.checksums(data)
        with self.noted("PART", path, number) as wrong:
            tag = f'"{hashlib.md5(data).hexdigest()}"'
            upload = server.uploads[name]
            # MD5 protects only the request, and the upload does not know of it.
            element = {name: f"Checksum{key.upper().replace('-', '')}" for key, (name, _) in CHECKSUMS.items() if key != "md5"}
            named = {element[name]: value for name, value in sums if name in element}
            assert upload["path"] == path and (bool(upload["algorithm"]) == bool(named) or not self.exact), upload
            named = named if upload["algorithm"] else {}
            if wrong in (None, "no-tag"):
                names = {"ETag": tag} | named
                with server.lock:
                    upload["parts"][number] = data, names
        if wrong not in (None, "no-tag", "blank-tag"):
            return self.refuse(wrong)
        tags = {"no-tag": [], "blank-tag": [("ETag", " ")]}.get(wrong, [("ETag", tag)])
        self.reply(200, headers=[*headers, *tags, *sums])

    def do_DELETE(self):
        query, server = self.arguments(), self.server
        if "uploadId" not in query:
            return super().do_DELETE()
        (name,), (path, _) = query["uploadId"], self.target()
        with self.noted("ABORT", path) as wrong:
            if not wrong:
                with server.lock:
                    assert server.uploads.pop(name)["path"] == path
                    server.end(("uploads",))
        if wrong:
            return self.refuse(wrong)
        self.reply(204)

    def do_GET(self):
        if "versioning" in self.arguments():
            return self.reply(200, VERSIONING.format("<Status>Enabled</Status>" if self.server.versioned else "").encode())
        wanted = self.headers.get("Range")
        if wanted is None:
            return super().do_GET()
        first, last = map(int, wanted.removeprefix("bytes=").split("-"))
        path, version = self.target()
        with self.noted("RANGE", path, (first, last, version)) as wrong:
            with self.server.lock:
                found = [v for v in self.server.objects.get(path, []) if not version or v[0] == version]
        if not found:
            return self.refuse(404)
        returned, data, _ = found[-1]
        if wrong and wrong not in ("short", "other"):
            return self.refuse(wrong)
        part = data[first:last + 1]
        if not part:
            return self.refuse(416)
        headers = [("Content-Range", f"bytes {first}-{first + len(part) - 1}/{len(data)}")]
        if returned:
            headers.append(("x-amz-version-id", "other" if wrong == "other" else returned))
        self.reply(206, part[:-1] if wrong == "short" else part, headers)


class Run(stages.Run):
    storage, service = Storage, Server

    def __init__(self, *args, left=0, **settings):
        super().__init__(*args, **settings)
        if left is not None:
            assert len(self.server.uploads) == left, (self.server.uploads.keys(), self.output)
            assert not +self.server.flying - Counter({("uploads",): left}), self.server.flying

    def custody(self, step=-1):
        """What has become of the operations, of which a stop can leave some unfinished."""
        counts = json.loads((self.steps[step] / "custody.json").read_text())
        for count in [counts, *counts.get("loads", [])]:
            if "cut" in count:
                assert count["reconciled"] and count["cut"] == count["unresolved"] > 0, counts
                assert not count["terminally_reconciled"], counts
            else:
                assert count["terminally_reconciled"] and "reconciled" not in count, counts
        return counts

    def about(self, kind):
        return [(path, part) for name, path, part, *_ in self.log if name == kind]

    def parts(self, step=-1, name=PARTS):
        """The rows of the log, which has every upload that has started."""
        rows = self.table(name, PARTS_HEADER, step)
        for row in rows:
            assert (row["PartNumber"] == "-1") == (row["Phase"] != "PART"), row
            assert int(row["Duration[us]"]) > 0 and int(row["Latency[us]"]) <= int(row["Duration[us]"]), row
            assert abs(int(row["StartTs"]) / 1000 - time.time()) < 300, row
        uploads = Counter(row["UploadId"] for row in rows if row["Phase"] == "INIT")
        assert set(uploads.values()) <= {1} and {row["UploadId"] for row in rows} == set(uploads), rows
        return rows

    def open(self, step=-1):
        """Whose uploads the log says may still be open."""
        log = (self.steps[step] / "errors.log").read_text()
        return sorted(line.split(" may still be open: ") for line in log.splitlines() if " may still be open: " in line)

    def fates(self, step=-1, name=FATES):
        rows = self.table(name, FATES_HEADER, step)
        assert len({row["upload_id"] for row in rows}) == len(rows), rows
        return rows

    def done(self, step=-1):
        """The successes, failures and bytes of each load."""
        return [(int(row["CountSucc"]), int(row["CountFail"]), int(row["Size"])) for row in self.rows(step)]

    def paths(self, step=-1):
        """The sums of the requests on NICs, which the engine has compared with its own."""
        with (self.steps[step] / "nic.paths.csv").open(newline="") as f:
            end = [row for row in csv.DictReader(f) if row["row"] == "end"][-1]
        assert end["complete"] == "true", end
        return {key: int(end[key]) for key in ("succeeded", "failed", "unresolved", "bytes")}


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, count, *args, size="100KB", part="30KB"):
    return ["engine", f"--load-op-type={op}", f"--load-op-limit-count={count}", "--load-step-id=parts", "--run-id=77",
            "--storage-driver-limit-concurrency=4", "--output-metrics-average-period=0", "--item-output-path=/fixture",
            f"--item-data-size={size}", f"--item-data-ranges-threshold={part}", *args]


def read(work, objects, *args, part="30KB", names=None):
    items = listing(work, objects, names or sorted(objects), "items")
    return [arg for arg in engine("read", 0, f"--item-input-file={items}", *args, part=part) if "output-path" not in arg]


@case
def an_object_is_stored_in_parts(run, work):
    serial = "--item-naming-type=serial", "--item-naming-seed=5"
    whole = run(engine("create", 30, *serial, part=0))
    assert whole.code == 0 and whole.count["PUT"] == 30 and not whole.count["INIT"], whole.output
    for more in ([], LO, ["--storage-net-endpoint-selection=round-robin"]):
        r = run(engine("create", 30, *serial, *more))
        assert r.code == 0 and r.count["INIT"] == r.count["COMPLETE"] == 30 and r.count["PART"] == 120, (r.output, r.count)
        assert not r.count["PUT"] and not r.count["ABORT"], r.count
        # Nobody can see from an object how it came.
        content = lambda run: [[data for _, data, _ in versions] for _, versions in sorted(run.objects.items())]
        assert content(r) == content(whole) and len(r.objects) == 30
        assert r.done() == [(30, 0, 30 * 102400)], r.rows()
        assert r.custody()["requests"] == {"succeeded": 180, "failed": 0, "payloads": 120}, r.custody()
        rows = r.parts()
        assert Counter(row["Phase"] for row in rows) == {"INIT": 30, "PART": 120, "COMPLETE": 30}, rows
        sizes = Counter((row["PartNumber"], row["Bytes"]) for row in rows if row["Phase"] == "PART")
        assert sizes == {(str(n), "30720" if n < 4 else "10240"): 30 for n in range(1, 5)}, sizes
        notes = (r.steps[0] / "messages.log").read_text()
        assert ("effective MPU scheduling: mpu_enabled=true, service_threads=4, parts_per_object=4, active_mpu_objects=1, "
                "part_window_per_object=4, explicit_object_limit=false, explicit_part_limit=false") in notes, notes
        assert not (r.steps[0] / FATES).exists() and not (r.steps[0] / "errors.log").read_text()
        if more == LO and r.driver == "s3":
            assert r.paths() == {"succeeded": 180, "failed": 0, "unresolved": 0, "bytes": 30 * 102400}


@case
def an_object_is_read_in_parts(run, work):
    objects = stored(20, 100000)
    for more in ([], LO):
        out = work.with_name(work.name + "-out.csv")
        out.unlink(missing_ok=True)
        r = run(read(work, objects, f"--item-output-file={out}", *more), objects=objects)
        assert r.code == 0 and not r.count["GET"] and r.done() == [(20, 0, sum(len(v[0][1]) for v in objects.values()))], r.output
        for path, versions in objects.items():
            spans = sorted(part[:2] for name, part in r.about("RANGE") if name == path)
            size = len(versions[0][1])
            assert spans == [(at, min(at + 30720, size) - 1) for at in range(0, size, 30720)], (path, spans)
        assert sorted(listed(out)) == sorted(objects) and not (r.steps[0] / PARTS).exists()
        with out.open(newline="") as f:
            assert {row[0]: int(row[2]) for row in csv.reader(f)} == {path: len(v[0][1]) for path, v in objects.items()}


@case
def only_larger_objects_have_parts(run, work):
    r = run(engine("create", 40, size="30KB"), damage=lambda *_: 503)
    assert r.code == 0 and r.count["WHOLE"] == 40 and not r.count["INIT"], (r.output, r.count)
    assert r.custody()["requests"] == {"succeeded": 40, "failed": 0, "payloads": 40}, r.custody()
    assert "MPU" not in (r.steps[0] / "messages.log").read_text()
    # A list can have both.
    sizes = {f"/fixture/o{i:03}": [1, 30720, 30721, 0, 100000][i % 5] for i in range(40)}
    objects = {path: [("", b"x" * size, {})] for path, size in sizes.items()}
    for more in ([], LO):
        r = run(read(work, objects, *more), objects=objects)
        large = {path for path, size in sizes.items() if size > 30720}
        assert r.code == 0 and r.count["GET"] == 40 - len(large) and {path for path, _ in r.about("RANGE")} == large, r.output
        assert r.done() == [(40, 0, sum(sizes.values()))] and r.custody()["requests"]["succeeded"] == 24 + 8 * 2 + 8 * 4


@case
def the_limits_bound_what_is_under_way(run, work):
    def slow(kind, *_):
        time.sleep(0.01)
    eight = "--storage-driver-limit-concurrency=8"
    limit = "--storage-driver-limit-multipart-{}".format
    idle = "explicit MPU limits allow at most 6 in-flight parts for 8 service threads; some threads may be idle"
    more = "explicit MPU limits allow up to 12 ready parts for 8 service threads; extra work may increase queue pressure"
    for args, objects, window, warning in (
            ([], 2, 4, ""), ([limit("objects=1")], 1, 4, "explicit MPU limits allow at most 4"),
            ([limit("parts=2")], 4, 2, ""), ([limit("objects=8")], 8, 1, ""),
            ([limit("objects=2"), limit("parts=3")], 2, 3, idle), ([limit("objects=4"), limit("parts=3")], 4, 3, more)):
        r = run(engine("create", 40, eight, *args), damage=slow)
        assert r.code == 0 and r.done()[0][:2] == (40, 0), r.output
        most = r.server.most
        assert most["uploads"] == objects and most["object"] == window and most["all"] <= 8, (args, most)
        notes = (r.steps[0] / "messages.log").read_text()
        assert f"active_mpu_objects={objects}, part_window_per_object={window}, " in notes, notes
        assert (warning in notes) if warning else "explicit MPU limits" not in notes, notes
    # All lanes have something to do, so the last parts of one object and the first ones of the next go together.
    r = run(engine("create", 12, eight, limit("objects=2"), size="240KB"), damage=slow)
    assert r.code == 0 and r.server.most["all"] == 8, (r.output, r.server.most)


@case
def a_part_is_sent_again(run, work):
    """Three times at most, and then the whole object has failed."""
    for more in ([], LO):
        for wrong in (503, 403, "cut", "no-tag", "blank-tag"):
            r = run(engine("create", 9, *more), damage=lambda kind, n, *_: wrong if kind == "PART" and n <= 3 else None)
            assert r.code == 0 and r.done() == [(9, 0, 9 * 102400)], (wrong, r.output)
            assert r.count["PART"] == 39 and r.custody()["requests"]["failed"] == 3, (wrong, r.count)
            errors = (r.steps[0] / "errors.log").read_text()
            assert "3 requests for parts of objects failed and were repeated. The first one failed with: " in errors, errors
            assert ("ETag not found in the multipart part upload response" in errors) == ("tag" in str(wrong)), errors
        bad = set()

        def damage(kind, n, path, part):
            if kind == "PART" and part == 2 and (len(bad) < 2 or path in bad):
                bad.add(path)
                return 500
        r = run(engine("create", 9, *more), damage=damage)
        assert r.code == 0 and r.done()[0][:2] == (7, 2) and len(r.objects) == 7, r.output
        assert r.count["ABORT"] == 2 and {path for path, _ in r.about("ABORT")} == bad and not bad & set(r.objects)
        assert Counter(part for path, part in r.about("PART") if path in bad)[2] == 8, r.about("PART")
        # What came before counts as moved, as in v5.
        assert 7 * 102400 <= r.done()[0][2] <= 9 * 102400 - 2 * 30720, r.done()
        assert Counter(row["Phase"] for row in r.parts())["ABORT"] == 2
        assert "2 storage operations failed. First error: " in (r.steps[0] / "errors.log").read_text()


@case
def an_upload_that_does_not_start_has_failed(run, work):
    for more in ([], LO):
        for wrong in (503, "cut", "denied", "no-id", "blank-id", "lost", "broken"):
            if wrong == "broken" and r.driver != "s3":
                continue  # It asks again, and only the last answer counts.
            strange, known = "id" in str(wrong), 9 if wrong == "broken" else 7
            r = run(engine("create", 9, *more), left=2 if strange or wrong == "lost" else 0,
                    damage=lambda kind, n, *_: wrong if kind == "INIT" and n in (2, 5) else None)
            assert r.code == 0 and r.done() == [(7, 2, 7 * 102400)] and r.count["INIT"] == 9, (wrong, r.output)
            assert r.custody()["requests"]["failed"] == 2, r.custody()
            # One whose ID has arrived after all does not stay open.
            assert r.count["PART"] == 28 and r.count["ABORT"] == known - 7, r.count
            errors = (r.steps[0] / "errors.log").read_text()
            assert errors.count("Upload id not found in the multipart initiation response") == strange, errors
            phases = Counter(row["Phase"] for row in r.parts())
            assert phases["INIT"] == known and phases["ABORT"] == known - 7, phases
            lost = {path for path, _ in r.about("INIT")} - set(r.objects) if wrong not in (503, "denied", "broken") else set()
            assert len(r.open()) == len(lost) and all(any(path in who for who, _ in r.open()) for path in lost), (wrong, errors)
        r = run(engine("create", 5, *more), damage=lambda *_: 403)
        assert r.code == 1 and r.done() == [(0, 5, 0)] and r.count == {"INIT": 5}, (r.output, r.count)
        assert not (r.steps[0] / PARTS).exists()
        # Many lanes look for a connection when the step stops, and each one has its place in the sums.
        for kind in ("INIT", "PART"):
            r = run(engine("create", 500, "--load-op-limit-fail-count=1", "--storage-driver-limit-concurrency=64",
                           "--storage-driver-limit-multipart-objects=64", "--storage-driver-threads=4", *more),
                    damage=lambda name, n, *_: "gone" if name == kind and n == 2 else 500 if n < 2 else None, left=None)
            requests = r.custody()["requests"]
            assert requests["failed"] >= 2 and r.custody()["stop"] == "FailureLimit", (r.output, r.custody())
            if more == LO and r.driver == "s3":
                assert r.paths()["failed"] == requests["failed"], (r.paths(), requests)


@case
def an_upload_that_is_not_completed_is_aborted(run, work):
    for more in ([], LO):
        for wrong in (500, "cut", *REFUSALS):
            r = run(engine("create", 9, *more), damage=lambda kind, n, *_: wrong if kind == "COMPLETE" and n in (1, 2, 7) else None)
            assert r.code == 0 and r.done() == [(6, 3, 9 * 102400)] and len(r.objects) == 6, (wrong, r.output)
            assert r.count["ABORT"] == 3 and r.count["COMPLETE"] == 9, r.count
            phases = Counter(row["Phase"] for row in r.parts())
            assert phases == {"INIT": 9, "PART": 36, "COMPLETE": 9, "ABORT": 3}, phases
            errors = (r.steps[0] / "errors.log").read_text()
            assert errors.count("answered 2xx with S3 error code InternalError") == (wrong in REFUSALS), errors
        r = run(engine("create", 9, *more), damage=lambda kind, *_: "noted" if kind == "COMPLETE" else None)
        assert r.code == 0 and r.done() == [(9, 0, 9 * 102400)] and not r.count["ABORT"], r.output
        # Nobody else knows of an upload whose abort has failed too.
        r = run(engine("create", 3, *more), left=1,
                damage=lambda kind, n, *_: 500 if n == 1 and kind in ("COMPLETE", "ABORT") else None)
        assert r.code == 0 and r.done()[0][:2] == (2, 1), r.output
        (path, _), *_ = r.about("ABORT")
        ((who, why),) = r.open()
        assert who.endswith(f"the upload 1/+ &=~ of {path}") and why == "completion failed: HTTP 500; abort failed: HTTP 500", (who, why)
        # It is gone if nobody knows it.
        r = run(engine("create", 3, "--storage-integrity-mode=metadata", *more), left=1,
                damage=lambda kind, n, *_: {"COMPLETE": 500, "ABORT": 404}.get(kind) if n == 1 else None)
        assert r.code == 0 and r.done()[0][:2] == (2, 1) and not r.open(), r.output
        (row,) = [row for row in r.fates() if row["state"] != "completed"]
        assert row["state"] == "failed_aborted" and row["error"] == "completion failed: HTTP 500; abort failed: HTTP 404", row
        if r.driver != "s3":
            continue
        # Nobody sends a request with a header that cannot be sent. Here that are the last two, after one for the bucket and five others.
        header = "--storage-net-http-headers-X"
        r = run(engine("create", 1, f"{header}-${{this.last() + 1}}%{{0}}=any", f"{header}-7=own", f"{header}-8=own",
                       "--storage-driver-limit-concurrency=1", "--storage-integrity-mode=metadata", *more), left=1)
        assert r.code == 1 and (r.count["INIT"], r.count["PART"], r.count["COMPLETE"], r.count["ABORT"]) == (1, 4, 0, 0), (r.output, r.count)
        assert Counter(row["Phase"] for row in r.parts()) == {"INIT": 1, "PART": 4}, r.parts()
        assert r.custody()["requests"]["failed"] == 2, r.custody()
        ((_, why),), (row,) = r.open(), r.fates()
        assert why.count("is there twice") == 2 and (row["state"], row["abort_attempted"]) == ("failed_orphaned", "false"), (why, row)


@case
def a_read_needs_all_its_parts(run, work):
    objects = stored(9, 100000)
    for more in ([], LO):
        for wrong in (503, "cut", "short"):
            r = run(read(work, objects, *more), objects=objects, damage=lambda kind, n, *_: wrong if n in (2, 9) else None)
            assert r.code == 0 and r.done()[0][:2] == (9, 0) and r.count["RANGE"] == 38, (wrong, r.output, r.count)
        gone = sorted(objects)[3]
        left = {path: v for path, v in objects.items() if path != gone}
        r = run(read(work, objects, *more), objects=left)
        assert r.code == 0 and r.done()[0][:2] == (8, 1), r.output
        # The other parts of it are not worth any request.
        assert len([path for path, _ in r.about("RANGE") if path == gone]) <= 4 * 4, r.about("RANGE")
        # The last byte is missing, or there is another one, so nobody has all of them.
        for change in (lambda data: data[:-1], lambda data: data + b"x"):
            others = {path: [("", change(v[0][1]), {})] for path, v in objects.items()}
            r = run(read(work, objects, *more), objects=others)
            assert r.code == 1 and r.done()[0][:2] == (0, 9), r.output


@case
def a_load_repeats_only_what_it_can_read(run, work):
    objects = stored(9, 100000)
    for i, path in enumerate(objects):
        if i % 3 == 0:
            objects[path] = [("", b"x" * 10, {})]
    gone = sorted(objects)[3:5]
    left = {path: v for path, v in objects.items() if path not in gone}
    again = lambda *args: read(work, objects, "--load-op-recycle-mode=true", *args)
    for more in ([], LO):
        for rate in "0", "60":
            r = run(again("--load-op-limit-count=60", f"--load-op-limit-rate={rate}", *more), objects=left)
            counts = r.custody()
            assert r.code == 0 and counts["accepted"] + counts["failed"] == 60 and 2 <= counts["failed"] <= 8, (r.output, counts)
            r = run(again("--load-step-limit-time=60s", f"--load-op-limit-rate={rate}", *more))
            counts = r.custody()
            assert r.code == 1 and counts["stop"] == "Exhausted" and 9 <= counts["failed"] <= 40, (r.output, counts)


@case
def a_lane_keeps_the_object_that_it_has_chosen(run, work):
    # The first failure comes while another lane waits for an address to read a small object.
    listed = dict(zip(sorted(stored(4)), ([("", b"x" * size, {})] for size in (10, 10, 100, 100))))
    first, second, *large = listed
    there = {second: listed[second], **{path: [("", b"x" * 80, {})] for path in large}}
    def answer(name, n):
        time.sleep(0.35 * (n == 2))
        return ["127.0.0.1"]
    with names(answer) as (server, _):
        for count in 3, 9:
            r = run(read(work, listed, STORE, LOOKS, server, "--load-op-recycle-mode=true", f"--load-op-limit-count={count}",
                         "--storage-driver-limit-concurrency=2", part=30), objects=there)
            # The size of the others is not that of their list, which only a read in parts finds out.
            assert r.code == 0 and {path for kind, path, *_ in r.log if kind == "GET"} <= {first, second}, (r.output, r.log)
            counts = r.custody()
            # The other lane can ask for a large one again before all of its answers are there.
            assert counts["failed"] == 2 if count == 3 else 3 <= counts["failed"] <= 6, (r.output, counts)
            assert r.done()[0][2] == 10 * counts["accepted"], (r.output, counts)


def drawn_out(late=lambda number, seconds: number >= 9):
    """The parts of each object take so long from that one on that no step has time for all of them."""
    begun, slow = [], {}

    def damage(kind, _, path, part):
        begun.append(time.monotonic())
        if slow.setdefault(path, late(len(slow), begun[-1] - begun[0])) and kind in ("PART", "RANGE"):
            time.sleep(0.7)
    return damage


@case
def a_stop_leaves_no_upload_open(run, work):
    """What was sent completely counts, and the rest is aborted without having failed."""
    endless = lambda *args, **settings: [arg for arg in engine("create", 0, *args, **settings)]
    limited = ["--load-step-limit-time=1s", "--storage-driver-limit-concurrency=6", "--storage-driver-limit-multipart-objects=3"]
    for more in ([], LO, ["--storage-net-endpoint-selection=round-robin"]):
        r = run(endless(*limited, *more, size="300KB"), damage=drawn_out())
        counts = r.custody()
        assert r.code == 0 and counts["accepted"] == len(r.objects) >= 9 and counts["failed"] == 0, (r.output, counts)
        assert 0 < counts["cut"] == r.count["ABORT"] <= 3 and counts["stop"] == "Deadline", (counts, r.count)
        assert r.count["INIT"] == counts["accepted"] + counts["cut"] and r.seconds < 6, (counts, r.count)
        assert all(len(v[0][1]) == 300 * 1024 for v in r.objects.values())
        assert "storage operations failed" not in (r.steps[0] / "errors.log").read_text()
        assert "0,0,0\n" not in (r.steps[0] / "operation.lifecycle.csv").read_text().splitlines()[1]
        if more == LO and r.driver == "s3":
            assert r.paths()["unresolved"] == 0
        # All parts are on their way when the time is over.
        r = run(endless("--load-step-limit-time=1s", *more), damage=lambda kind, *_: time.sleep(1.5) if kind == "PART" else None)
        counts = r.custody()
        assert r.code == 0 and counts["accepted"] == 1 == r.count["COMPLETE"] and "cut" not in counts, (r.output, counts)
    # An operator gets the same, and the step has not ended by itself.
    longer = endless(*limited, "--load-step-limit-time=60s", size="300KB")
    r = run(longer, damage=drawn_out(), stop=lambda server: server.count["COMPLETE"] >= 9)
    counts = r.custody()
    assert r.code == 1 and counts["stop"] == "Cancelled" and counts["cut"] == r.count["ABORT"] > 0, (r.output, counts)


@case
def a_read_that_is_cut_has_not_failed(run, work):
    objects = stored(40, 300000)
    for more in ([], LO):
        r = run(read(work, objects, "--load-step-limit-time=1s", "--storage-driver-limit-multipart-objects=2", *more),
                objects=objects, damage=drawn_out())
        counts = r.custody()
        assert r.code == 0 and counts["failed"] == 0 and counts["cut"] == 2 and counts["accepted"] > 2, (r.output, counts)
        assert counts["unattempted"] >= 0 and not r.count["ABORT"]
        # That says nothing about the reads before it.
        two, out = stored(2, 300000), work.with_name(work.name + "-out.csv")
        out.unlink(missing_ok=True)
        seen = set()

        def damage(kind, _, *part):
            # The target is slow once it has sent both of them.
            if kind == "RANGE" and part in seen and len(seen) == 2 * 10:
                time.sleep(0.7)
            seen.add(part)
        r = run(read(work, two, "--load-step-limit-time=1s", "--load-op-recycle-mode=true", f"--item-output-file={out}", *more),
                objects=two, damage=damage)
        counts = r.custody()
        assert r.code == 0 and counts["failed"] == 0 < counts["cut"] and counts["accepted"] >= 2, (r.output, counts)
        assert sorted(listed(out)) == sorted(two) and counts["listed"] == 2, (listed(out), counts)


@case
def what_has_no_answer_in_time_stays_open(run, work):
    """Then somebody has to look after the upload, and the log says so."""
    def damage(kind, n, *_):
        if kind == "COMPLETE" and n == 4:
            time.sleep(4)
    for more in ([], LO):
        r = run(engine("create", 0, "--load-step-limit-time=1s", "--load-op-wait-limit=1", "--storage-driver-limit-multipart-objects=4",
                       "--storage-integrity-mode=metadata", *more), damage=damage)
        counts = json.loads((r.steps[0] / "custody.json").read_text())
        assert r.code == 1 and counts["unresolved"] - counts.get("cut", 0) == 1 and not counts["terminally_reconciled"], (r.output, counts)
        states = Counter((row["state"], row["abort_attempted"]) for row in r.fates())
        assert states["stop_orphaned", "false"] == 1 and len(r.open()) == 1, (states, r.open())
        # Neither has one that is not dropped in time, whose object has failed or was cut all the same.
        for bad, state in ((2, "failed_orphaned"), (0, "stop_orphaned")):
            slow = drawn_out(lambda number, _: number >= 4)
            def stuck(kind, n, path, part):
                if kind == "ABORT":
                    time.sleep(4)
                return 503 if kind == "COMPLETE" and n <= bad else slow(kind, n, path, part)
            r = run(engine("create", 0, "--load-step-limit-time=1s", "--load-op-wait-limit=1", "--storage-driver-limit-multipart-objects=4",
                           "--storage-integrity-mode=metadata", *more, size="300KB"), damage=stuck, left=None)
            counts, fates = r.custody(), r.fates()
            assert r.code == 0 and counts["failed"] == bad and counts["cut"] > 0, (r.output, counts)
            left = [row for row in fates if row["state"] == state]
            assert len(left) == (bad or counts["cut"]) and {(row["abort_attempted"], row["abort_succeeded"]) for row in left} == {("true", "false")}, fates
            assert all(row["error"].endswith("; the step ended before the target had answered the abort") for row in left), left
            assert len(r.open()) == bad + counts["cut"], r.open()


@case
def a_failed_part_decides_at_once(run, work):
    """Another part of the object takes longer than the step, which has to count the failure all the same."""
    for more in ([], LO):
        # The first operations are not always the first objects that get here.
        bad, both = {}, {}

        def damage(kind, n, path, part):
            if kind == "INIT":
                bad[path], both[path] = n <= 2, threading.Event()
            if kind != "PART" or not bad[path]:
                return None
            if part == 1:
                # Without the other part under way, the upload could be aborted in time.
                both[path].wait(5)
                return 503
            both[path].set()
            time.sleep(2.5)
            return "cut"
        for limit, stop, time_ in ((1, "FailureLimit", "20s"), (9, "Deadline", "1s")):
            r = run(engine("create", 3, "--storage-driver-limit-multipart-objects=3", "--storage-driver-limit-multipart-parts=2",
                           f"--load-op-limit-fail-count={limit}", f"--load-step-limit-time={time_}", "--load-op-wait-limit=1",
                           "--storage-integrity-mode=metadata", *more, size="60KB"), damage=damage, left=None)
            counts = r.custody()
            assert counts["failed"] == r.done()[0][1] == 2 and counts["stop"] == stop, (r.output, counts)
            assert counts["requests"]["failed"] == 8, counts
            left = [row for row in r.fates() if row["state"] == "failed_orphaned"]
            assert [(row["abort_attempted"], row["abort_succeeded"]) for row in left] == [("false", "")] * 2, r.fates()
            why = "multipart part failed: HTTP 503; the step ended before the upload could be aborted"
            assert {row["error"] for row in left} == {why} and len(r.open()) == 2, (left, r.open())


@case
def an_id_that_has_arrived_is_known(run, work):
    for more in ([], LO):
        r = run(engine("create", 1, "--load-step-limit-time=1s", "--load-op-wait-limit=1", *more), left=1,
                damage=lambda kind, *_: "held" if kind == "INIT" else None)
        ((who, why),) = r.open()
        assert r.code == 1 and who.split(": ")[-1].startswith("the upload 1/+ &=~ of /fixture/"), (r.output, who)
        assert why == "the step ended before the upload could be aborted", why
        assert [(row["Phase"], row["UploadId"]) for row in r.parts()] == [("INIT", "1/+ &=~")], r.parts()
        r = run(engine("create", 1, "--load-step-limit-time=1s", "--load-op-wait-limit=1", *more),
                damage=lambda kind, *_: "denied late" if kind == "INIT" else None)
        assert r.code == 1 and not r.open() and not (r.steps[0] / PARTS).exists(), (r.output, r.open())


@case
def parts_go_through_several_loads(run, work):
    size = {"data": {"size": "100KB", "ranges": {"threshold": "30KB"}}, "output": {"path": "/fixture"}}
    for more in ([], LO, ["--storage-net-endpoint-selection=round-robin"]):
        r = run(script(work, "Pipeline", [load("create", 40), load("read"), load("delete")], *more, item=size))
        assert r.code == 0 and not r.objects, r.output
        assert r.done() == [(40, 0, 40 * 102400), (40, 0, 40 * 102400), (40, 0, 0)], r.rows()
        assert r.count["PART"] == r.count["RANGE"] == 160 and r.count["DELETE"] == 40, r.count
        each = [count.get("requests", {}).get("payloads") for count in r.custody()["loads"]]
        assert each == [160, 160, None] and r.custody()["requests"]["payloads"] == 320, r.custody()
        places = {}
        for i, (kind, path, *_) in enumerate(r.log):
            places.setdefault((kind, path), []).append(i)
        for (kind, path), at in places.items():
            if kind == "COMPLETE":
                assert at[0] < places["RANGE", path][0] and places["RANGE", path][-1] < places["DELETE", path][0], path
        # An object that is not whole goes nowhere.
        r = run(script(work, "Pipeline", [load("create", 40), load("read")], *more, item=size),
                damage=lambda kind, n, path, part: 503 if kind == "COMPLETE" and n <= 5 or kind == "PART" and n % 3 == 0 else None)
        (made, lost, _), (read, missed, _) = r.done()
        assert r.code == 0 and made + lost == 40 and lost >= 5 and (read, missed) == (made, 0), (r.output, r.done())
        objects = stored(20, 100000)
        items = file(listing(work, objects, sorted(objects), "items"))
        loads = [weighted("read", 30, 60, input=items), weighted("create", 70, 60)]
        loads[0]["load"]["op"]["recycle"] = {"mode": True}
        r = run(script(work, "Weighted", loads, *more, item=size), objects=objects)
        assert r.code == 0 and [done[:2] for done in r.done()] == [(60, 0)] * 2 and r.count["PART"] == 240, r.output
        # Lanes do not get their turns in order, so one object can come once more than another.
        ranges = Counter(path for path, _ in r.about("RANGE"))
        assert sum(ranges.values()) == 240 and len(ranges) == 20 and set(ranges.values()) <= {8, 12, 16}, ranges
        # The time is over for all of them at once.
        r = run(script(work, "Pipeline", [load("create"), load("read")], *more, item=size, limits={"time": "1s"}), damage=drawn_out())
        loads = r.custody()["loads"]
        assert r.code == 0 and all(count["accepted"] > 0 == count["failed"] for count in loads), (r.output, loads)
        assert sum(count.get("cut", 0) for count in loads) == r.custody().get("cut", 0), loads


@case
def a_mixed_step_has_parts_too(run, work):
    import mixed
    objects = stored(30, 10000)
    pool = listing(work, objects, sorted(objects), "pool")
    weights = {"get": 40, "put": 40, "delete": 10, "stat": 10}
    for more in ([], LO):
        r = run(mixed.script(work, weights, {}, "--load-op-limit-count=200", "--item-data-ranges-threshold=3KB", *more, pool=pool),
                objects=objects)
        rows = {row["OpType"]: int(row["CountSucc"]) for row in r.rows()}
        assert r.code == 0 and sum(rows.values()) == 200 and min(rows.values()) > 0, (r.output, rows)
        assert r.count["PART"] == 4 * rows["CREATE"] and r.count["RANGE"] == 4 * rows["READ"], (r.count, rows)
        assert not r.count["GET"] + r.count["PUT"], r.count
        sizes = {row["OpType"]: int(row["Size"]) for row in r.rows()}
        assert sizes["CREATE"] == rows["CREATE"] * 10240 and sizes["DELETE"] == sizes["STAT"] == 0, sizes
        assert r.custody()["requests"]["payloads"] == r.count["PART"] + r.count["RANGE"], r.custody()
        # An answer without any content is no payload.
        if r.driver != "s3":
            continue
        r = run(mixed.script(work, weights, {}, "--load-op-limit-count=200", "--item-data-ranges-threshold=3KB",
                             "--storage-net-http-read-metadata-only=true", *more, pool=pool), objects=objects)
        assert r.code == 0 and not r.count["RANGE"] and r.custody()["requests"]["payloads"] == r.count["PART"] > 0, (r.output, r.custody())
    # What the stop cut off has created nothing, and that is known.
    endless = mixed.script(work, {"put": 99, "delete": 1}, {"time": "1s"}, "--item-data-ranges-threshold=30KB", "--storage-driver-limit-multipart-objects=2",
                           more={"item": {"data": {"size": "300KB"}, "output": {"path": "/fixture"}}})
    r = run(endless, damage=drawn_out())
    says = (r.steps[0] / "messages.log").read_text()
    assert r.code == 0 and r.custody()["cut"] > 0 == r.custody()["failed"], (r.output, r.custody())
    assert " items the step created" in says and "without waiting" not in says, says


@case
def integrity_metadata_covers_all_parts(run, work):
    parted = ["--item-data-ranges-threshold=30KB"]
    for more in ([], LO):
        for versioned in (False, True):
            r = run(integrity.create(work, 20, *parted, *more, size="100KB"), versioned=versioned)
            path = work.with_name(work.name + ".csv")
            assert r.code == 0 and r.count["INIT"] == 20 and r.count["PART"] == 80, (r.output, r.count)
            rows = integrity.committed(path, "create")
            assert rows == sorted(("fixture", key[9:], "102400", version) for key, versions in r.objects.items()
                                  for version, _, _ in versions), rows
            assert all(meta == describe(data) for (_, data, meta), in r.objects.values())
            assert r.performance("write_prehash") == (20, 20 * 102400)
            fates = r.fates()
            assert {(row["state"], row["abort_attempted"], row["error"]) for row in fates} == {("completed", "false", "")}, fates
            assert {("/" + row["bucket"] + "/" + row["key"]) for row in fates} == set(r.objects)
            assert {(row["node"], row["step"], row["driver"]) for row in fates} == {("fixture-node", "create", r.driver)}
            # Only the whole object can prove itself.
            objects = r.objects
            r = run(integrity.read(path, *parted, *more, "--item-data-size=100KB"), objects=objects)
            assert r.code == 0 and r.count["GET"] == 20 and not r.count["RANGE"], (r.output, r.count)
            note = "item.data.ranges.threshold has no effect here, each object is read whole to verify it"
            assert note in (r.steps[0] / "messages.log").read_text() and r.performance("read_verify") == (20, 20 * 102400)
            integrity.discard(path), integrity.discard(path.with_name(path.name + ".out.csv"))
        # As in v5, the digests of the parts are another pass over the objects, also with the algorithm of the metadata.
        for name in ("sha256", "crc32c"):
            for size, passes in (("100KB", 9), ("20KB", 9 if name == "crc32c" else 0)):
                r = run(integrity.create(work, 9, *parted, *checksum(name), *more, size=size))
                (row,) = r.table("integrity.performance.csv", integrity.PERFORMANCE)
                assert r.code == 0 and int(row["additional_payload_passes"]) == passes, (name, size, r.output, row)
                integrity.discard(work.with_name(work.name + ".csv"))
        bad = lambda kind, n, path, part: 500 if kind == "COMPLETE" and n == 2 or kind == "ABORT" and n == 1 else None
        r = run(integrity.create(work, 9, *parted, *more, size="100KB"), damage=bad, left=1)
        path = work.with_name(work.name + ".csv")
        assert r.code == 0 and len(integrity.committed(path, "create")) == 8, r.output
        (row,) = [row for row in r.fates() if row["state"] != "completed"]
        assert (row["state"], row["abort_attempted"], row["abort_succeeded"]) == ("failed_orphaned", "true", "false"), row
        assert row["error"].startswith("completion failed: ") and "; abort failed: " in row["error"], row
        integrity.discard(path)


@case
def every_part_has_its_checksum(run, work):
    """And so has the document that puts the object together, which the server compares."""
    device = fake(Run.options)
    for name in CHECKSUMS:
        for more in ([], LO, ENGINE):
            asked = []
            def look(kind, n, path, part):
                asked.append(kind)
            r = run(engine("create", 5, *checksum(name), *more), damage=look, device=device if more is ENGINE else None)
            assert r.code == 0 and r.done() == [(5, 0, 5 * 102400)] and len(asked) == 30, (name, more, r.output)
            assert r.server.algorithms == {None if name == "md5" else name.upper().replace("-", "")}, r.server.algorithms


@case
def parts_go_over_rdma(run, work):
    device = fake(Run.options)
    serial = "--item-naming-type=serial", "--item-naming-seed=5"
    whole = run(engine("create", 20, *serial, part=0))
    content = lambda run: {path: data for path, ((_, data, _),) in run.objects.items()}
    r = run(engine("create", 20, *serial, *ENGINE))
    assert r.code == 0 and r.count["token"] == r.count["PART"] == 80 and not r.count["ABORT"], (r.output, r.count)
    assert content(r) == content(whole) and len(r.objects) == 20
    requests = r.custody()["requests"]
    assert requests == {"succeeded": 120, "failed": 0, "payloads": 80}, requests
    assert r.events["reg"] == 4, r.events
    assert "rdmaTransferred=80 (bytesAssumed=0), rdmaDeclined=0" in (r.steps[0] / "messages.log").read_text()
    bad = lambda kind, n, *_: {"PART": 503 if n in (3, 9) else None, "COMPLETE": 500 if n == 4 else None}.get(kind)
    r = run(engine("create", 20, *ENGINE), device=device, damage=bad)
    assert r.code == 0 and r.done()[0][:2] == (19, 1) and r.count["PART"] == 82 and r.count["ABORT"] == 1, (r.output, r.count)
    r = run(engine("create", 0, *ENGINE, "--load-step-limit-time=1s", size="300KB"), device=device, damage=drawn_out(lambda number, _: number >= 3))
    assert r.code == 0 and r.custody()["failed"] == 0 and r.custody()["cut"] == r.count["ABORT"] > 0, r.output
    # A stop finds most lanes waiting for the only buffer. Each of these waits is an attempt too, which a controller checks.
    few = ["--storage-rdma-poolBudget=1MB", "--storage-rdma-poolShortfall=warn", "--storage-driver-limit-concurrency=16"]
    slow = lambda kind, *_: time.sleep(0.05) if kind == "PART" else None
    r = run(engine("create", 0, *ENGINE, *few, "--load-step-limit-time=1s", size="40MB", part="1MB"), device=device, damage=slow)
    with (r.steps[0] / "nic.paths.csv").open(newline="") as f:
        rows = {row["row"]: row for row in csv.DictReader(f)}
    waits, attempts = int(rows["nic"]["pool_exhausted"]), int(rows["end"]["attempts"])
    assert r.custody()["failed"] == 0 < waits <= attempts and int(rows["end"]["interrupted"]) > 9, (r.output, rows)
    # Ranges come over HTTP, as in v5.
    objects = stored(20, 100000)
    r = run(read(work, objects, *ENGINE), objects=objects, device=device)
    assert r.code == 0 and r.count["RANGE"] == 80 and not r.count["token"], (r.output, r.count)


class InBuckets(Storage, buckets.Storage):
    pass


@case
def each_bucket_has_its_objects(run, work):
    names = buckets.numbered(3, "fixture")
    for more in ([], LO, ["--storage-net-endpoint-selection=round-robin"]):
        r = run(engine("create", 30, "--storage-targetBucket-count=3", "--item-naming-type=serial", *more),
                storage=InBuckets, mode=buckets.Has(), damage=lambda kind, n, *_: 500 if kind == "COMPLETE" and n == 4 else None)
        (total,), _ = buckets.Run.measured(r, names)
        assert r.code == 0 and sum(buckets.counted(total).values()) == 29, (r.output, total)
        assert sum(buckets.counted(total, "CountFail").values()) == 1, total
        assert buckets.counted(total, "Size") == {name: 1024000 for name in names}, total
        objects = r.objects
        args = [*read(work, objects, "--storage-targetBucket-count=3", *more), "--item-output-path=/fixture"]
        r = run(args, objects=objects, storage=InBuckets, mode=buckets.Has(names))
        (total,), _ = buckets.Run.measured(r, names)
        assert r.code == 0 and sum(buckets.counted(total).values()) == 29 and r.count["RANGE"] == 116, (r.output, total)


@case
def all_parts_are_of_one_version(run, work):
    """Somebody else can write to an object while its parts are read."""
    named = ["--storage-object-versioning=true"]
    out = work.with_name(work.name + "-out.csv")
    for more in ([], LO):
        r = run(engine("create", 12, *named, f"--item-output-file={out}", *more), versioned=True, mode="listed")
        objects = r.objects
        names = [f"{path}~{versions[0][0]}" for path, versions in objects.items()]
        assert r.code == 0 and sorted(row[0] for row in csv.reader(out.open())) == sorted(names), r.output
        out.unlink()
        both = {path: [*versions, ("new", b"x" * 102400, {})] for path, versions in objects.items()}
        items = work.with_name(work.name + "-versions.csv")
        with items.open("w") as f:
            csv.writer(f).writerows([name, "0", "102400", "0/0"] for name in names)
        args = [arg for arg in engine("read", 0, f"--item-input-file={items}", *more) if "output-path" not in arg]
        r = run([*args, *named], objects=both, versioned=True)
        asked = {path: {part[2] for name, part in r.about("RANGE") if name == path} for path in objects}
        assert r.code == 0 and asked == {path: {versions[0][0]} for path, versions in objects.items()}, (r.output, asked)
        # The first answer says which one it is, if nobody else does.
        plain = read(work, both, "--storage-driver-limit-multipart-parts=1", *named, *more)
        r = run(plain, objects=both, versioned=True)
        asked = Counter(part[2] for _, part in r.about("RANGE"))
        assert r.code == 0 and set(asked) == {"", "new"} and asked["new"] > 0, (r.output, asked)
        r = run([*args, *named], objects=both, versioned=True, damage=lambda kind, n, *_: "other" if n == 6 else None)
        assert r.code == 0 and r.done()[0][:2] == (12, 0) and r.count["RANGE"] == 49, (r.output, r.done())
        # Without the setting, nobody asks for versions or lists them, but the parts still belong together.
        for wrong, lost in ((None, 0), ("other", 1)):
            r = run(read(work, both, f"--item-output-file={out}", *more), objects=both, versioned=True,
                    damage=lambda kind, n, *_: wrong if n == 6 else None)
            assert r.code == 0 and r.done()[0][:2] == (12 - lost, lost), (r.output, r.done())
            assert {part[2] for _, part in r.about("RANGE")} == {""} and set(listed(out)) <= set(both), r.about("RANGE")
            out.unlink()


class Replaced(Storage):
    """Somebody else writes to an object just before it is read."""

    def do_GET(self):
        with self.server.lock:
            versions = self.server.objects.get(self.target()[0])
            if versions and versions[-1][0] != "new":
                versions.append(("new", b"x" * 777, {}))
        super().do_GET()


@case
def a_pipeline_reads_the_versions_that_it_made(run, work):
    """Whether they have parts or not."""
    items, out = (work.with_name(work.name + end) for end in ("-made.csv", "-out.csv"))
    sizes = {f"{size}-{i}": size for i in range(6) for size in (1024, 4096)}
    items.write_text("".join(f"{name},0,{size},0/0\n" for name, size in sizes.items()))
    parts = {"data": {"ranges": {"threshold": "2KB"}}, "output": {"path": "/fixture"}}
    for more in ([], LO, ["--storage-net-endpoint-selection=round-robin"]):
        r = run(script(work, "Pipeline", [load("create", input=file(items)), load("read", output=file(out))],
                       "--storage-object-versioning=true", *more, item=parts), versioned=True, mode="listed", storage=Replaced)
        assert r.code == 0 and r.done() == [(12, 0, 6 * 5120)] * 2, (r.output, r.done())
        assert r.count["RANGE"] == 12 and r.count["GET"] == 6, r.count
        made = {path: versions[0][0] for path, versions in r.objects.items()}
        assert sorted(listed(out)) == sorted(f"{path}~{version}" for path, version in made.items()), listed(out)
        out.unlink()


@case
def a_limit_counts_objects(run, work):
    slow = lambda kind, *_: time.sleep(0.01)
    for more in ([], LO):
        r = run(engine("create", 0, "--load-step-limit-time=2s", "--load-op-limit-rate=20", *more))
        counts = r.custody()
        assert r.code == 0 and 20 <= counts["accepted"] + counts.get("cut", 0) <= 41, (r.output, counts)
        r = run(engine("create", 0, "--load-step-limit-size=1MB", *more), damage=slow)
        counts = r.custody()
        assert r.code == 0 and counts["stop"] == "ByteLimit" and 10 <= counts["accepted"] <= 16, (r.output, counts)
        # Parts that are sent again are no failures.
        failures = ["--load-op-limit-fail-count=5"]
        r = run(engine("create", 30, *failures, *more), damage=lambda kind, n, *_: 503 if kind == "PART" and n % 5 == 0 else None)
        assert r.code == 0 and r.done()[0][:2] == (30, 0) and r.custody()["requests"]["failed"] > 20, (r.output, r.custody())
        r = run(engine("create", 0, "--load-step-limit-time=9s", *failures, *more), damage=lambda kind, n, *_: 503 if kind == "COMPLETE" and n % 2 else None)
        counts = r.custody()
        assert r.code == 0 and counts["stop"] == "FailureLimit" and 6 <= counts["failed"] <= 10, (r.output, counts)
        objects = stored(3, 100000)
        r = run(read(work, objects, "--load-op-recycle-mode=true", "--load-op-limit-count=30", *more), objects=objects)
        assert r.code == 0 and r.done()[0][:2] == (30, 0) and r.count["RANGE"] == 120, (r.output, r.count)


@case
def workers_have_logs_of_their_own(run, work):
    with fleet(work) as workers:
        for more in ([], LO):
            r = run(engine("create", 60, *more, *workers.args), damage=lambda kind, n, *_: 500 if kind == "COMPLETE" and n == 4 else None)
            assert r.code == 0 and r.done() == [(59, 1, 60 * 102400)], (r.output, r.rows())
            assert r.custody()["requests"] == {"succeeded": 360, "failed": 1, "payloads": 240}, r.custody()
            every = [r.parts(name=f"parts.upload.node-{i:03}.csv") for i in range(3)]
            assert sum(every, []) == r.parts() and all(len(own) >= 20 * 6 for own in every), [len(own) for own in every]
            assert not list(r.steps[0].glob("multipart.lifecycle*"))
            objects = r.objects
            r = run(read(work, objects, *more, *workers.args), objects=objects)
            assert r.code == 0 and r.done() == [(59, 0, 59 * 102400)] and r.count["RANGE"] == 236, r.output
            assert not list(r.steps[0].glob("parts.upload*"))
            # Some of them may have small objects only.
            for large in (lambda i: i % 3 == 0, lambda i: i < 10):
                objects = {f"/fixture/o{i:03}": [("", b"x" * (100000 if large(i) else 10), {})] for i in range(30)}
                r = run(read(work, objects, *more, *workers.args), objects=objects)
                assert r.code == 0 and r.custody()["requests"] == {"succeeded": 60, "failed": 0, "payloads": 60}, (r.output, r.custody())
            # Every one of them is cut short.
            slow = ["--load-step-limit-time=2s", "--storage-driver-limit-multipart-objects=2"]
            r = run(engine("create", 0, *slow, *more, *workers.args, size="300KB"), damage=drawn_out(lambda _, seconds: seconds > 1))
            counts = r.custody()
            assert r.code == 0 and counts["cut"] == r.count["ABORT"] >= 3 and counts["failed"] == 0, (r.output, counts)
            r = run(integrity.create(work, 30, "--item-data-ranges-threshold=30KB", *more, *workers.args, size="100KB"), versioned=True)
            path = work.with_name(work.name + ".csv")
            assert r.code == 0 and len(integrity.committed(path, "create")) == 30, r.output
            fates = r.fates()
            assert Counter(row["node"] for row in fates) == {node: 10 for node in workers.nodes}, fates
            assert {row["state"] for row in fates} == {"completed"}
            own = [r.fates(name=f"multipart.lifecycle.node-{i:03}.csv") for i in range(3)]
            assert [len(rows) for rows in own] == [10] * 3, own
            integrity.discard(path)
        sizes = {"data": {"size": "100KB", "ranges": {"threshold": "30KB"}}, "output": {"path": "/fixture"}}
        r = run(script(work, "Pipeline", [load("create", 60), load("read"), load("delete")], *workers.args, item=sizes))
        assert r.code == 0 and not r.objects and r.done() == [(60, 0, 60 * 102400)] * 2 + [(60, 0, 0)], (r.output, r.rows())
        # Nobody can say what has become of the uploads of this one.
        r = run(engine("create", 0, "--load-step-limit-time=4s", *workers.args), damage=lambda *_: time.sleep(0.01), left=None,
                stop=lambda server: server.count["COMPLETE"] > 20, act=workers.kill_one)
        assert r.code == 1 and len(list(r.steps[0].glob("parts.upload.node-*.csv"))) == 2, r.output


@case
def the_command_stores_and_reads_parts(run, work):
    size = ["-o", "100KB", "-t", "4", "--part-size"]
    for more in ([], ["--interfaces", "lo"], rdma_integrity.LO):
        r = run(["write", "-n", "20", *size, "30KB", "--mpu-concurrent-objects=2", "--mpu-concurrent-parts=1", *more])
        assert r.code == 0 and r.count["PART"] == 80 and not r.count["PUT"], (r.output, r.count)
        assert r.server.most["uploads"] == 2 and r.server.most["object"] == 1, r.server.most
        pause = "--read-phase-pause-seconds=1"
        r = run(["read", "--seed-objects", "20", "-n", "30", "--cleanup", pause, *size[:-1], *more], env={"SPT_PART_SIZE": "30KB"})
        assert r.code == 0 and r.count["PART"] == 80 and r.count["RANGE"] == 120 and not r.objects, (r.output, r.count)
        # The same objects prove themselves as a whole.
        r = run(["write-verify", "-n", "20", "--cleanup", *size, "30KB", *more], versioned=True)
        assert r.code == 0 and r.count["PART"] == 80 and r.count["GET"] == 20 and not r.objects, (r.output, r.count)
        assert not r.count["RANGE"] and integrity.counts(r.index()) == [20, 20, 20, 0, 0], r.index()
        assert "Integrity notice: each multipart object is fully pre-hashed before multipart initiation." in r.output
    with fleet(work) as workers:
        r = run(["write-verify", "-n", "21", "--cleanup", *size, "30KB", *workers.args], versioned=True)
        assert r.code == 0 and r.count["PART"] == 84 and r.count["DELETE"] == 21 and not r.objects, (r.output, r.count)
        assert Counter(row["node"] for row in r.fates(0)) == {node: 7 for node in workers.nodes}, r.fates(0)
    r = run(["mixed", "-d", "1s", "--seed-objects", "9", *size, "30KB"])
    warning = "Warning: mixed ignores --part-size 30KB: its seed and CREATE operations send single PUTs and its READs whole GETs"
    assert r.code == 0 and warning in r.output and not r.count["INIT"] + r.count["RANGE"], r.output
    r = run(["write", "-n", "5", *size, "100KB"])
    assert r.code == 2 and "--part-size (100KB) must be smaller than --object-size (100KB)" in r.output, r.output


@case
def settings_are_checked_before_any_request(run, work):
    limit = "--storage-driver-limit-multipart-{}".format
    for args, why in (
            ([limit("objects=-1")], "storage.driver.limit.multipart.objects requires a non-negative integer"),
            ([limit("parts=x")], "invalid int for storage-driver-limit-multipart-parts"),
            (["--item-data-ranges-threshold=some"], "item.data.ranges.threshold"),
            (["--item-data-size=100GB", "--item-data-ranges-threshold=1"], "item.data.ranges.threshold is too small"),
            (["--item-data-ranges-threshold=-1"], "item.data.ranges.threshold requires a size"),
            (["--storage-driver-type=fs"], "")):
        r = run(engine("create", 5, *args))
        assert r.code == 2 and why in r.output and not r.count, (args, r.code, r.output)
    objects = stored(3, 100000)
    r = run(read(work, objects, "--load-op-read-range-size=10KB"), objects=objects)
    assert r.code == 2 and "load.op.read.range conflicts with active item.data.ranges" in r.output and not r.count, r.output
    # Whatever has no data in parts says so.
    for args, why in (
            (["--storage-net-http-read-metadata-only=true"], "these reads do not ask for the content of objects"),
            (["--storage-object-tagging-enabled=true"], "these reads do not ask for the content of objects"),
            (["--storage-driver-type=dummy-mock"], "no data goes anywhere")):
        r = run(read(work, objects, *args), objects=objects)
        notes = (r.steps[0] / "messages.log").read_text()
        assert r.code == 0 and f"item.data.ranges.threshold has no effect here, {why}" in notes, (args, r.output, notes)
        assert not r.count["RANGE"], r.count
    r = run(engine("create", 5, part="0"))
    assert r.code == 0 and r.count["PUT"] == 5 and not r.count["INIT"], r.output


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
