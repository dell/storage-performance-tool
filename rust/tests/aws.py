"""Steps whose requests the AWS SDK sends, run by the unmodified binary against a loopback S3 server.

The server derives the signature of each request by its own code. Many cases are those of other suites, as the driver
changes neither what a step does nor its files.
"""

import csv
import functools
import json
import re
import select
import socket
import time
from collections import Counter

import buckets
import deletes
import integrity
import lists
import mixed
import multipart
import options
import stages
from integrity import fleet
from options import CHECKSUMS, checksum, engine
from rdma_integrity import prepare


class Faulty:
    """A server where `wrong(method, number, attempt)` has what happens to an attempt of a request about an object: a
    status, "cut" for a connection that closes, or the seconds until it does."""

    def parse_request(self):
        if not super().parse_request():
            return False
        server, call = self.server, self.headers["amz-sdk-invocation-id"]
        if not call:
            return True
        attempt, most = map(int, re.fullmatch(r"attempt=(\d); max=(\d)", self.headers["amz-sdk-request"]).groups())
        with server.lock:
            number = server.calls.setdefault(call, len(server.calls) + 1)
            server.attempts.append((self.command, number, attempt))
        assert attempt <= most == 3, (attempt, most)
        wrong = server.wrong(self.command, number, attempt)
        if wrong is None:
            return True
        self.rfile.read(int(self.headers["Content-Length"] or 0))
        if isinstance(wrong, int):
            self.reply(wrong, b"<Error><Code>Fixture</Code></Error>")
        else:
            # Or until the client does.
            select.select([self.connection], [], [], 0 if wrong == "cut" else wrong)
            self.close_connection = True
        return False


def by_sdk(suite, wrong=None):
    """How the runs of a suite work with this driver, which knows neither NICs nor turns."""
    class Run(suite.Run):
        driver = "s3-aws"

        def __init__(self, options, work, args, *more, **settings):
            others = "--storage-net-interfaces=", "--storage-net-endpoint-selection="
            args = [arg for arg in args if not arg.startswith(others)]
            if "--interfaces" in args:
                at = args.index("--interfaces")
                del args[at:at + 2]
            super().__init__(options, work, args, *more, **settings)

    if wrong is None:
        return Run

    class Server(Run.service):
        again = True

        def __init__(self, *args):
            super().__init__(*args)
            self.calls, self.attempts, self.wrong = {}, [], wrong

    class Storage(Faulty, Run.storage):
        pass

    Run.service, Run.storage = Server, Storage
    return Run


Run = by_sdk(options)
CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def launch(*args, kind=Run, **settings):
    return kind(*args, **settings)


SERIAL = "--item-naming-type=serial", "--item-naming-seed=5"


def said(run):
    return (run.steps[0] / "messages.log").read_text()


def content(run):
    return {path: [data for _, data, _ in versions] for path, versions in run.objects.items()}


@case
def the_sdk_sends_the_requests_of_a_step(run, work):
    native = run(engine("create", 30, *SERIAL, size="10KB"), kind=options.Run)
    r = run(engine("create", 30, *SERIAL, size="10KB", version=2))
    assert native.code == r.code == 0 and content(r) == content(native) and len(r.objects) == 30, r.output
    assert r.lines("AWS SDK") == ["Using AWS SDK S3 driver (s3-aws)."], r.lines("")
    header, expected = CHECKSUMS["crc32"]
    for seen in r.about("PUT"):
        assert seen.headers["User-Agent"].startswith("aws-sdk-rust/") and seen.headers[header] == expected(seen.data), seen.headers.items()
    objects = r.objects
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    for op, method, size in ("read", "GET", 30 * 10240), ("stat", "HEAD", 0), ("delete", "DELETE", 0):
        r = run(engine(op, 30, items), objects=objects)
        # v5 asks for the size of each object before it reads it.
        assert r.code == 0 and Counter(seen.method for seen in r.about()) == {method: 30}, (r.output, r.seen)
        assert (r.total("CountSucc"), r.total("CountFail"), r.total("Size")) == (30, 0, size), r.output
        assert len(r.objects) == (0 if op == "delete" else 30)
    with fleet(work) as workers:
        r = run(engine("create", 31, *workers.args))
        assert r.code == 0 and r.total("CountSucc") == 31 == len(r.about("PUT")) == len(r.objects), r.output
    for given in ["--s3-driver", "aws"], ["--s3-driver=AWS"]:
        r = run(["write", "-n", "20", "-o", "2KB", "-t", "2", *given], env={"SPT_S3_DRIVER": ""})
        assert r.code == 0 and all("aws-sdk-rust" in seen.headers["User-Agent"] for seen in r.about("PUT")), r.output
        assert len(r.about("PUT")) == 20 and r.lines("AWS SDK"), r.seen


@case
def an_object_has_the_chosen_checksum(run, work):
    for name in CHECKSUMS:
        r = run(engine("create", 12, *checksum(name), size="10KB"))
        assert r.code == 0 and len(r.about("PUT")) == 12, r.output
        if name == "md5":
            # As v5 says. The SDK still adds one of its own.
            assert r.lines("Unsupported checksum algorithm 'md5' for s3-aws driver") and not r.lines("Checksum algorithm"), r.lines("")
        else:
            assert r.lines("Checksum") == [f"Checksum algorithm: {name}"], r.lines("")
        header, expected = CHECKSUMS["crc32" if name == "md5" else name]
        for seen in r.about("PUT"):
            found = {key.lower() for key in seen.headers if key.lower().startswith("x-amz-checksum-")}
            assert found == {header.lower()} and seen.headers[header] == expected(seen.data), (name, seen.headers.items())
        r = run(multipart.engine("create", 3, *checksum(name)), kind=by_sdk(multipart))
        assert r.code == 0 and r.server.algorithms == {"CRC32" if name == "md5" else name.upper().replace("-", "")}, r.server.algorithms


@case
def a_new_object_can_have_tags(run, work):
    tags = ["--storage-object-tagging-enabled=true", "--storage-object-tagging-tags-b.c=2", "--storage-object-tagging-tags-a=x & y"]
    asked = []

    class Tagged(multipart.Storage):
        def parse_request(self):
            good = super().parse_request()
            if good and self.command != "HEAD":
                asked.append((self.command, "uploads" in self.path, self.headers["x-amz-tagging"]))
            return good

    text = "a=x%20%26%20y&b.c=2"
    for args in ["--storage-crt-minimumPartSizeBytes=30000"], ["--item-data-ranges-threshold=30KB"], ["--storage-crt-minimumPartSizeBytes=200000"]:
        asked.clear()
        r = run([*multipart.engine("create", 4, part=0), *tags, *args], kind=by_sdk(multipart), storage=Tagged)
        assert r.code == 0 and "S3-AWS driver tagging enabled with 2 tags" in said(r), (r.output, said(r))
        new = [given for method, starts, given in asked if starts or (method == "PUT" and "200000" in args[0])]
        assert new == [text] * 4 and sum(given is not None for *_, given in asked) == 4, asked
    objects = r.objects
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    r = run(engine("read", 4, *tags, items), objects=objects)
    assert r.code == 0 and r.lines("tags") == ["the s3-aws storage driver gives tags only to new objects (CREATE)"], r.lines("")


@case
def a_long_object_is_an_upload_of_parts(run, work):
    small = "--storage-crt-minimumPartSizeBytes=30000"
    new = lambda n, *args: [arg for arg in multipart.engine("create", n, *args, part=0)]
    whole = run(new(12, *SERIAL), kind=multipart.Run)
    r = run(new(12, *SERIAL, small), kind=by_sdk(multipart))
    assert r.code == 0 and r.done() == [(12, 0, 12 * 102400)] and content(r) == content(whole), r.output
    assert (r.count["INIT"], r.count["PART"], r.count["COMPLETE"], r.count["PUT"]) == (12, 48, 12, 0), r.count
    # These are requests of the SDK and not parts of the step.
    assert not (r.steps[0] / multipart.PARTS).exists() and "requests" not in r.custody(), r.custody()
    r = run(new(3, "--storage-crt-minimumPartSizeBytes=102400"), kind=by_sdk(multipart))
    assert r.code == 0 and r.count["PUT"] == 3 and not r.count["INIT"], r.count
    for kind in "INIT", "PART", "COMPLETE":
        for wrong in (403, *["refused"] * (kind == "COMPLETE")):
            r = run(new(9, small), kind=by_sdk(multipart), damage=lambda what, n, *_: wrong if (what, n) == (kind, 3) else None)
            assert r.code == 0 and r.done() == [(8, 1, 8 * 102400)] and len(r.objects) == 8, (kind, wrong, r.output)
            assert r.count["ABORT"] == (kind != "INIT"), r.count
            errors = (r.steps[0] / "errors.log").read_text()
            assert ("HTTP 403" if wrong == 403 else "did not complete the upload, although its status said so") in errors, errors
    # Nobody waits for the parts when the step stops, and the end of the step aborts what that leaves.
    halt = new(0, small, "--load-step-limit-time=1s", "--storage-crt-stopTimeoutMs=500")
    r = run(halt, kind=by_sdk(multipart, lambda method, *_: 9.0 if method == "PUT" else None))
    assert r.code == 1 and r.count["ABORT"] == r.count["INIT"] == 4 and not r.objects, (r.output, r.count)
    assert "may still be open" not in said(r), said(r)
    r = run(halt, kind=by_sdk(multipart, lambda method, *_: {"PUT": 9.0, "DELETE": 403}.get(method)), left=4)
    assert "4 multipart upload(s) may still be open at the target" in said(r), said(r)


@case
def an_upload_ends_at_its_own_endpoint(run, work):
    """Another one need not know it, and only one of them does not answer."""
    asked = {}

    class Sites(multipart.Storage):
        def host(self):
            return self.headers["Host"].partition(":")[0]

        def noted(self, kind, path, part=None):
            asked.setdefault(path, []).append((kind, self.host()))
            return super().noted(kind, path, part)

        def do_PUT(self):
            if self.host() != "localhost":
                return super().do_PUT()
            self.receive()
            select.select([self.connection], [], [], 9)
            self.close_connection = True

    r = run(multipart.engine("create", 0, "--storage-crt-minimumPartSizeBytes=30000", "--load-step-limit-time=1s",
                             "--storage-crt-stopTimeoutMs=500", "--storage-net-node-addrs=127.0.0.1,localhost", part=0),
            kind=by_sdk(multipart), storage=Sites)
    left = [requests for requests in asked.values() if ("INIT", "localhost") in requests]
    assert r.code == 1 and left == [[("INIT", "localhost"), ("ABORT", "localhost")]] * 2, (r.output, left)
    assert "may still be open" not in said(r), said(r)


@case
def the_end_of_an_upload_is_watched_like_any_request(run, work):
    small = "--storage-crt-minimumPartSizeBytes=30000"
    silent = lambda method, number, attempt: 6.0 if method == "DELETE" and attempt == 1 else None
    r = run(multipart.engine("create", 3, small, "--storage-crt-socketTimeoutMs=2000", part=0), kind=by_sdk(multipart, silent),
            damage=lambda what, n, *_: 403 if (what, n) == ("PART", 1) else None)
    assert r.code == 0 and r.done() == [(2, 1, 2 * 102400)] and r.count["ABORT"] == 1, (r.output, r.count)
    assert "1 attempt(s) ended as their connection moved no data" in said(r) and "sent 1 request(s) again" in said(r), said(r)
    assert "may still be open" not in said(r), said(r)
    # Neither the lane nor the end of the step gets an answer.
    r = run(multipart.engine("create", 1, small, part=0), kind=by_sdk(multipart, lambda method, *_: "cut" if method == "DELETE" else None),
            damage=lambda what, n, *_: 403 if (what, n) == ("PART", 1) else None, left=1)
    assert r.code == 1 and "2 request(s) had no complete answer" in said(r) and "sent 4 request(s) again" in said(r), (r.output, said(r))
    assert "1 multipart upload(s) may still be open at the target" in said(r), said(r)
    # This is not the name of an upload.
    r = run(multipart.engine("create", 4, small, part=0), kind=by_sdk(multipart), left=1,
            damage=lambda what, n, *_: "blank-id" if (what, n) == ("INIT", 2) else None)
    assert r.code == 0 and r.done() == [(3, 1, 3 * 102400)] and not r.count["ABORT"] and r.count["PART"] == 12, (r.output, r.count)
    assert "1 multipart upload(s) may still be open at the target" in said(r), said(r)


@case
def an_upload_has_its_first_byte_with_the_last_answer(run, work):
    """Services begin that answer before they have the object."""
    class Slow(multipart.Storage):
        def end_headers(self):
            super().end_headers()
            if "uploadId" in self.path and self.command == "POST":
                time.sleep(0.5)

    r = run(multipart.engine("create", 1, "--storage-crt-minimumPartSizeBytes=30000", part=0), kind=by_sdk(multipart), storage=Slow)
    (row,) = r.rows()
    duration, ttfb, latency = (float(row[f"{name}Avg[us]"]) for name in ("Duration", "Ttfb", "Latency"))
    assert r.code == 0 and duration > 500_000 and latency <= ttfb < duration - 450_000, row


@case
def the_sdk_sends_a_request_again(run, work):
    def wrong(method, number, attempt):
        return {3: {1: 503, 2: 500}, 5: dict.fromkeys((1, 2, 3), 503), 7: {1: "cut"}, 9: {1: 403}}.get(number, {}).get(attempt)

    r = run(engine("create", 12), kind=by_sdk(options, wrong))
    assert r.code == 0 and (r.total("CountSucc"), r.total("CountFail")) == (10, 2) and len(r.objects) == 10, r.output
    attempts = Counter(number for _, number, _ in r.server.attempts)
    assert attempts == dict.fromkeys(range(1, 13), 1) | {3: 3, 5: 3, 7: 2}, attempts
    errors = (r.steps[0] / "errors.log").read_text()
    assert re.search("2 storage operations failed. First error: HTTP (503|403)", errors), errors
    assert r.lines("sent") == ["the AWS SDK has sent 5 request(s) again, which the results count as part of the first one"], r.lines("")
    # A request that nobody answers at all.
    r = run(engine("create", 4), kind=by_sdk(options, lambda method, number, _: "cut" if number == 2 else None))
    errors = (r.steps[0] / "errors.log").read_text()
    assert r.code == 0 and r.total("CountFail") == 1 and "First error: transport failure" in errors, errors
    assert "1 request(s) had no complete answer, the first one: " in said(r), said(r)


@case
def an_upload_that_nobody_knows_is_told(run, work):
    """The first answer does not arrive, and the SDK starts another upload."""
    for args in ["--storage-crt-minimumPartSizeBytes=30000"], ["--item-data-ranges-threshold=30KB"]:
        for attempts, failed, open_ in ((1,), 0, 1), ((1, 2, 3), 1, 3):
            class Lossy(multipart.Storage):
                def do_POST(self):
                    self.lost = self.headers["amz-sdk-invocation-id"] == self.first() and "uploads" in self.path \
                        and int(self.headers["amz-sdk-request"][8]) in attempts
                    super().do_POST()

                def first(self):
                    with self.server.lock:
                        self.server.again = True
                        return self.server.stored.setdefault("first", self.headers["amz-sdk-invocation-id"])

                def reply(self, *args, **settings):
                    if getattr(self, "lost", False):
                        self.close_connection = True
                    else:
                        super().reply(*args, **settings)

            r = run([*multipart.engine("create", 5, part=0), *args], kind=by_sdk(multipart), storage=Lossy, left=open_)
            errors = (r.steps[0] / "errors.log").read_text()
            assert r.code == 0 and r.done()[0][:2] == (5 - failed, failed), (r.output, r.done())
            # The step itself knows of the last one if it is its own.
            own = failed if "threshold" in args[0] else 0
            assert f"{open_ - own} multipart upload(s) may still be open at the target" in said(r), (args, said(r))
            assert errors.count("whose ID is not known, may still be open") == own, errors

        class Leaves(multipart.Storage):
            def reply(self, *args, **settings):
                # The client gets no other connection to try it again.
                self.leave() if "uploads" in self.path else super().reply(*args, **settings)

        r = run([*multipart.engine("create", 1, part=0), *args], kind=by_sdk(multipart), storage=Leaves, left=1)
        errors = (r.steps[0] / "errors.log").read_text()
        assert r.code == 1 and r.count["INIT"] == 1, (r.output, r.count)
        assert (said(r) + errors).count("may still be open") == 1, (args, said(r), errors)


class Crowded(multipart.Storage):
    """Once the bucket is there, connections to the service neither succeed nor fail."""

    def do_HEAD(self):
        self.close_connection = True
        self.server.shutdown()
        self.server.socket.listen(0)
        self.server.waiting = []
        while True:
            try:
                self.server.waiting.append(socket.create_connection(self.server.server_address, timeout=0.3))
            except TimeoutError:
                break
        super().do_HEAD()


@case
def a_start_without_a_connection_leaves_nothing(run, work):
    class Leaves(multipart.Storage):
        def do_HEAD(self):
            self.leave()
            super().do_HEAD()

    for args in ["--storage-crt-minimumPartSizeBytes=30000"], ["--item-data-ranges-threshold=30KB"]:
        r = run([*multipart.engine("create", 1, part=0), *args], kind=by_sdk(multipart), storage=Leaves)
        errors = (r.steps[0] / "errors.log").read_text()
        assert r.code == 1 and not r.count["INIT"] and "First error: no connection to the service" in errors, (r.output, errors)
        assert "may still be open" not in said(r) + errors, (said(r), errors)
        # A time limit ends the attempts to connect, and so does the end of the step for an upload of the driver itself.
        ends = [["--storage-crt-requestTimeoutMs=700"], ["--load-step-limit-time=1s", "--storage-crt-stopTimeoutMs=300"]]
        for more in ends[:2 if "crt" in args[0] else 1]:
            r = run([*multipart.engine("create", 1, part=0), *args, *more], kind=by_sdk(multipart), storage=Crowded)
            assert r.code == 1 and not r.count["INIT"], (r.output, r.count)
            assert "may still be open" not in said(r) + (r.steps[0] / "errors.log").read_text(), said(r)


@case
def an_abort_without_a_connection_is_not_in_the_log_of_uploads(run, work):
    class Leaves(multipart.Storage):
        def reply(self, *args, **settings):
            super().reply(*args, **settings)
            if self.server.count["PART"] == 4:
                self.leave()

    verified = "write-verify", "--object-count=1", "--object-size=100KB", "--part-size=30KB", "--threads=1"
    r = run([*verified], kind=by_sdk(multipart), storage=Leaves, left=1)
    assert r.code == 1 and r.count["PART"] == 4 and not r.count["COMPLETE"] + r.count["ABORT"], (r.output, r.count)
    log = (r.steps[0] / "parts.upload.csv").read_text()
    (end,) = csv.DictReader((r.steps[0] / "multipart.lifecycle.csv").open(newline=""))
    # The completion can have gone into the connection that was closing.
    assert "ABORT" not in log and end["state"] == "failed_orphaned" and end["abort_attempted"] == "false", (log, end)


@case
def what_the_service_has_refused_is_in_the_log_of_uploads(run, work):
    class Leaves(multipart.Storage):
        def reply(self, status, body=b"", headers=()):
            if status != 503:
                return super().reply(status, body, headers)
            # The client gets no other connection to try it again.
            self.leave()
            return super().reply(status, body, [*headers, ("Connection", "close")])

    verified = "write-verify", "--object-count=1", "--object-size=100KB", "--part-size=30KB", "--threads=1"
    for wrong in {"COMPLETE": 403, "ABORT": 503}, {"COMPLETE": 503}, {"INIT": 503}:
        r = run([*verified], kind=by_sdk(multipart), storage=Leaves, left=int("INIT" not in wrong), damage=lambda kind, *_: wrong.get(kind))
        errors = (r.steps[0] / "errors.log").read_text()
        assert r.code == 1 and all(r.count[kind] == 1 for kind in wrong), (r.output, r.count)
        assert f"First error: HTTP {[*wrong.values()][0]}" in errors, errors
        if "INIT" in wrong:
            assert "may still be open" not in said(r) + errors, (said(r), errors)
            continue
        log = list(csv.DictReader((r.steps[0] / "parts.upload.csv").open(newline="")))
        (end,) = csv.DictReader((r.steps[0] / "multipart.lifecycle.csv").open(newline=""))
        for kind in "COMPLETE", "ABORT":
            assert str(log).count(f"'{kind}'") == r.count[kind], (kind, log, r.count)
        assert end["state"] == "failed_orphaned" and end["abort_attempted"] == str("ABORT" in wrong).lower(), end


@case
def time_limits_are_those_of_v5(run, work):
    silent = lambda *numbers: lambda method, number, attempt: 6.0 if (number, attempt) in numbers else None
    r = run(engine("create", 8, "--storage-crt-socketTimeoutMs=2000"), kind=by_sdk(options, silent((2, 1))))
    assert r.code == 0 and r.total("CountSucc") == 8, r.output
    assert 2 <= float(r.rows()[0]["StepDuration[s]"]) < 4.5, r.rows()
    assert "1 attempt(s) ended as their connection moved no data for storage.crt.socketTimeoutMs=2000" in said(r), said(r)
    r = run(engine("create", 8, "--storage-crt-requestTimeoutMs=700"), kind=by_sdk(options, silent((2, 1))))
    assert r.code == 0 and (r.total("CountSucc"), r.total("CountFail")) == (7, 1), r.output
    assert "1 request(s) ended after storage.crt.requestTimeoutMs=700" in said(r), said(r)
    # A request without content is not taken for one that still has no connection.
    objects = integrity.stored(8)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    r = run(engine("read", 8, items, "--storage-crt-socketTimeoutMs=2000"), kind=by_sdk(options, silent((2, 1))), objects=objects)
    assert r.code == 0 and r.total("CountSucc") == 8 and 2 <= float(r.rows()[0]["StepDuration[s]"]) < 4, (r.output, r.rows())
    assert "1 attempt(s) ended as their connection moved no data" in said(r), said(r)
    for stop, least, most in ("1000", 2, 4), ("0", 5, 9):
        r = run(engine("create", 0, "--load-step-limit-time=1s", f"--storage-crt-stopTimeoutMs={stop}"),
                kind=by_sdk(options, lambda method, number, attempt: 6.0 if number == 2 and attempt == 1 else None))
        assert least <= r.seconds < most and json.loads((r.steps[0] / "custody.json").read_text())["unresolved"] == (stop != "0"), (stop, r.seconds, r.output)


@case
def each_lane_has_an_endpoint(run, work):
    r = run([*engine("create", 40), "--storage-net-node-addrs=127.0.0.1,localhost", "--storage-driver-threads=2"])
    hosts = Counter(seen.headers["Host"].partition(":")[0] for seen in r.about("PUT"))
    assert r.code == 0 and set(hosts) == {"127.0.0.1", "localhost"} and sum(hosts.values()) == 40, (r.output, hosts)


@case
def damaged_content_is_a_failure(run, work):
    class Damaged(options.Storage):
        def deliver(self, data, headers):
            assert self.headers["x-amz-checksum-mode"] == "ENABLED", self.headers.items()
            known = CHECKSUMS["crc32"][1](b"other" if self.path.endswith("3") else data)
            super().deliver(data, [*headers, ("x-amz-checksum-crc32", known)])

    objects = {f"/fixture/k{n}": versions for n, versions in enumerate(integrity.stored(6).values())}
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    r = run(engine("read", 6, items), objects=objects, storage=Damaged)
    assert r.code == 0 and (r.total("CountSucc"), r.total("CountFail")) == (5, 1), r.output
    assert "1 answer(s) had content with another checksum than they said" in said(r), said(r)
    assert "First error: the content of the object has another checksum than its answer says" in (r.steps[0] / "errors.log").read_text()


@case
def the_metadata_of_an_object_has_the_last_word(run, work):
    """The SDK fails as soon as a checksum is wrong. What the object is like is another question."""
    for damaged, code in (b"data", 20), (b"sum", 1):
        class Summed(integrity.Storage):
            def deliver(self, data, headers):
                path, _ = self.target()
                with self.server.lock:
                    bad = self.server.count["GET"] == 1
                right = self.server.objects[path][-1][1]
                if bad and damaged == b"data":
                    data = data[:-1] + bytes([data[-1] ^ 1])
                known = CHECKSUMS["crc32"][1](b"other" if bad and damaged == b"sum" else right)
                super().deliver(data, [*headers, ("x-amz-checksum-crc32", known)])

        r = run(integrity.write_verify(20, "--threads=1"), kind=by_sdk(integrity), handler=Summed)
        rows = r.table("integrity.failures.csv", integrity.FAILURES, 1)
        assert r.code == code and len(rows) == (code == 20), (damaged, r.code, r.output, rows)
        bad = code == 20
        assert integrity.counts(r.index()) == [20, 20, 19, bad, 1], r.index()
        assert "1 answer(s) had content with another checksum" in (r.steps[1] / "messages.log").read_text()


@case
def a_part_of_an_object_does_not_damage_it(run, work):
    """Nobody has asked for a part, which has the checksum of all of the object or its own."""
    for whole in True, False:
        class Short(integrity.Storage):
            def deliver(self, data, headers):
                part = data[:512]
                known = CHECKSUMS["crc32"][1](data if whole else part)
                self.reply(206, part, [*headers, ("Content-Range", f"bytes 0-511/{len(data)}"), ("x-amz-checksum-crc32", known)])

        r = run(integrity.write_verify(3, "--threads=1"), kind=by_sdk(integrity), handler=Short)
        assert r.code == 1 and not r.table("integrity.failures.csv", integrity.FAILURES, 1), (whole, r.code, r.output)
        assert integrity.counts(r.index())[3] == 0 and "HTTP 206" in (r.steps[1] / "errors.log").read_text(), (whole, r.index())


@case
def a_manifest_names_the_versions_to_read(run, work):
    """As in v5, this driver always uses them, and the native client only if the step works with versions."""
    manifest = work.with_name(work.name + "-items.csv")
    manifest.write_text("bucket,key,size,version_id\nfixture,k,3,old\n")
    objects = {"/fixture/k": [("old", b"old", {}), ("new", b"other", {})]}
    exact = "--storage-object-versioning=true"
    for op, more in ("read", []), ("read", [exact]), ("stat", []), ("stat", [exact]), ("delete", []):
        for kind in options.Run, Run:
            old = kind is Run or more or op == "delete"
            named, size = "~old" if old else "", (3 if old else 5) if op == "read" else 0
            r = run(engine(op, 1, f"--item-input-file={manifest}", *more), kind=kind, objects=objects,
                    mode=options.Has(versioning="Enabled") if more else None)
            method = {"read": "GET", "stat": "HEAD", "delete": "DELETE"}[op]
            assert r.code == 0 and r.named(method) == [f"/fixture/k{named}"] and r.total("Size") == size, (op, more, kind, r.named(), r.output)

    class Twice(options.Names):
        named = "new", "new"

    for kind in options.Run, Run:
        items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
        r = run(engine("read", 1, items), kind=kind, objects=objects, storage=Twice)
        assert r.code == 0 and r.total("Size") == 5, r.output


@case
def what_the_driver_does_not_have_is_said(run, work):
    unused = ["--storage-net-http-headers-X-Own=1", "--storage-net-http-uri-args-a=b", "--storage-auth-token=hidden-token",
              "--storage-crt-maxConcurrency=7", "--storage-net-http-headers-User-Agent=mine", "--storage-net-http-headers-Connection=close"]
    r = run(engine("create", 3, *unused))
    text = ("the s3-aws storage driver makes no use of storage.net.http.headers.Connection, storage.net.http.headers.User-Agent, "
            "storage.net.http.headers.X-Own, storage.net.http.uri.args, storage.auth.token, storage.crt.maxConcurrency")
    assert r.code == 0 and text in said(r) and "hidden" not in r.output, r.output
    assert all("X-Own" not in seen.headers and "?" not in seen.target for seen in r.seen), r.seen
    objects = integrity.stored(3)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    new, crt = engine("create", 3), "--storage-crt-"
    for args, text in [
        (engine("update", 3, items, "--item-data-ranges-random=1"), "item.data.ranges is not supported by the s3-aws storage driver"),
        (engine("read", 3, items, "--load-op-read-range-size=4"), "load.op.read.range needs storage.driver.type=s3"),
        (engine("read", 3, items, options.HEAD), "storage.net.http.read.metadata.only=true needs storage.driver.type=s3"),
        ([*new, "--storage-net-ssl-pqcMode=require"], "cannot require storage.net.ssl.pqcMode=require"),
        ([*new, "--storage-auth-secret="], "needs storage.auth.secret, the secret key"),
        ([*new, "--storage-auth-uid="], "needs storage.auth.uid, the access key"),
        ([*new, f"{crt}connectionTimeoutMs=0"], "storage.crt.connectionTimeoutMs must be a positive number of milliseconds, got 0"),
        ([*new, f"{crt}socketTimeoutMs=1999"], "storage.crt.socketTimeoutMs must be 0 (stalled requests are not detected) or at least 2000"),
        ([*new, f"{crt}requestTimeoutMs=-1"], "storage.crt.requestTimeoutMs must be 0 (requests are waited for without bound)"),
        ([*new, f"{crt}stopTimeoutMs=-1"], "storage.crt.stopTimeoutMs must be 0 (requests in flight are not cancelled"),
        ([*new, f"{crt}minimumPartSizeBytes=0"], "storage.crt.minimumPartSizeBytes must be a positive number of bytes"),
        ([*new, *checksum("other")], "Invalid checksum algorithm at storage.checksum.algorithm"),
    ]:
        r = run(args, objects=objects)
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)
    for args, text in [
        (["write", "--range-size", "1KB"], "--range-size"),
        (["write", "--s3-driver", "aws", "--use-rdma"], "--use-rdma conflicts with the selected --s3-driver or SPT_S3_DRIVER"),
    ]:
        r = run(args)
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)


# What needs NICs, RDMA, updates of parts, ranged or metadata-only reads, or the headers and arguments of the native client.
# Some others count on how soon the native client has its answers.
OTHERS = {
    buckets: ["every-way-to-work-measures-the-buckets", "the-last-cuts-change-nothing"],
    deletes: ["a-nic-set-does-the-same", "workers-with-a-nic-set-do-the-same", "rdma-settings-do-not-change-a-delete"],
    integrity: ["a-nic-set-proves-the-same"],
    lists: ["other-routes-list-the-same", "a-dead-path-gets-few-pages", "a-page-without-a-connection-was-not-asked-for",
            "a-lane-that-waits-takes-all-paths"],
    mixed: ["bound-paths-do-the-same", "a-refused-payload-never-reaches-an-object-to-read"],
    multipart: ["parts-go-over-rdma", "the-command-stores-and-reads-parts", "settings-are-checked-before-any-request",
                "every-part-has-its-checksum", "the-limits-bound-what-is-under-way", "a-lane-keeps-the-object-that-it-has-chosen",
                # The SDK shows an answer only when it is complete.
                "an-id-that-has-arrived-is-known"],
    options: ["headers-go-with-every-request", "arguments-go-with-objects-and-buckets", "expressions-give-each-request-its-own",
              "a-request-that-cannot-be-made-has-failed", "each-object-has-its-checksum", "other-routes-send-the-same",
              "each-path-has-its-user", "a-read-can-leave-the-content", "what-has-no-effect-is-said", "a-step-can-work-with-tags",
              "tags-need-a-step-of-their-own", "each-operation-is-on-the-listed-version", "no-operation-goes-to-another-version",
              "an-answer-about-another-version-is-a-failure", "steps-with-tags-take-versions-from-a-manifest",
              "settings-are-checked-before-any-request"],
    stages: ["bound-paths-do-the-same", "a-single-load-leaves-out-what-failed"],
}
for suite in buckets, deletes, integrity, lists, mixed, multipart, options, stages:
    for name in suite.CASES.keys() - set(OTHERS.get(suite, ())):
        CASES[f"{suite.__name__}-{name}"] = functools.partial(
            lambda case, kind, run, work: case(functools.partial(run, kind=kind), work), suite.CASES[name], by_sdk(suite))


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
