"""Whole-object integrity runs of the unmodified binary.

A loopback S3 server keeps versions and metadata, and can damage what it
returns. Every case checks the evidence against what the server really holds.
Cases with workers start a private loopback sshd and need its client too.
"""

import argparse
import concurrent.futures
import csv
import hashlib
import itertools
import json
import os
import random
import resource
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote_to_bytes, urlsplit

from cluster_recovery import descendants, loopback

SECRET = "unpublished-test-key"
# Each `spt run` describes itself in these files.
DESCRIPTION = {"engine.info.json", "spt_run_params.json"}
META = "x-amz-meta-spt-integrity-"
MANIFEST = ["bucket", "key", "size", "version_id"]
FAILURES = ("timestamp,node,step,driver,key,requested_version_id,returned_version_id,request_id,reason,algorithm,"
            "expected_digest,actual_digest,expected_size,actual_size,first_mismatch_offset,attempt").split(",")
PERFORMANCE = ("node,step,driver,phase,algorithm,objects,bytes,hash_worker_seconds,mean_worker_hash_mib_per_second,"
               "time_to_first_request_seconds,additional_payload_passes").split(",")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def flipped(data, i):
    """The data with one other byte."""
    i %= len(data)
    return data[:i] + bytes([data[i] ^ 1]) + data[i + 1:]


def describe(data, **changes):
    """The metadata of a stored object, with some values replaced."""
    values = {"version": "1", "algorithm": "sha256", "digest": sha(data), "size": str(len(data))} | changes
    return {META + key: value for key, value in values.items() if value is not None}


class Storage(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True  # A reply is more than one write.

    def handle(self):
        try:
            super().handle()
        except (ConnectionResetError, BrokenPipeError):
            pass

    def parse_request(self):
        if not super().parse_request():
            return False
        # What was signed. The AWS SDK also names its operation, which changes nothing.
        self.sent = self.path
        path, _, query = self.path.partition("?")
        query = "&".join(part for part in query.split("&") if not part.startswith("x-id="))
        self.path = path + f"?{query}" * bool(query)
        return self.server.driver != "s3-aws" or self.is_new()

    def is_new(self):
        """The AWS SDK sorts arguments only to sign them, and tries twice more after some failures. All of that is one
        request here, which always fails in the same way."""
        path, _, query = self.path.partition("?")
        query = "&".join(sorted(part if "=" in part else part + "=" for part in query.split("&") if part))
        # The same for a bucket, which has a slash at its end here.
        self.path = (path[:-1] if path.count("/") == 2 and path.endswith("/") else path) + f"?{query}" * bool(query)
        self.call, known = self.headers["amz-sdk-invocation-id"], self.server.failures
        if not self.call or self.call not in known or self.server.again:
            known[self.call] = None  # Unless there is an answer.
            return True
        self.rfile.read(int(self.headers["Content-Length"] or 0))
        if known[self.call] is None:
            self.close_connection = True
        else:
            Storage.reply(self, *known[self.call])
        return False

    def fails(self, *reply):
        """Answer every attempt of this request like that."""
        if self.server.driver == "s3-aws":
            self.server.failures[self.call] = reply

    def send_response(self, status, *more):
        if self.server.driver == "s3-aws" and not self.server.failures.get(self.call):
            self.server.failures.pop(self.call, None)
        super().send_response(status, *more)

    def log_message(self, *args):
        pass

    def reply(self, status, data=b"", headers=(), length=None):
        with self.server.lock:
            self.server.requests += 1
            number = self.server.requests
        if status >= 400:
            self.fails(status, data, headers, length)
        self.send_response(status)
        self.send_header("x-amz-request-id", f"request-{number}")
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data) if length is None else length))
        self.end_headers()
        self.wfile.write(data)

    def target(self):
        url = urlsplit(self.path)
        # Not every client escapes UTF-8, and the server class reads bytes.
        path = unquote_to_bytes(url.path.encode("latin-1")).decode()
        return path, parse_qs(url.query, keep_blank_values=True).get("versionId", [""])[0]

    def signed(self):
        return self.headers["Authorization"].split("SignedHeaders=")[1].split(",")[0].split(";")

    def receive(self):
        """The payload of a PUT and the headers of a successful reply."""
        return self.rfile.read(int(self.headers["Content-Length"])), []

    def deliver(self, data, headers):
        """Answer a GET."""
        self.reply(200, data, headers)

    def unframed(self, data, headers):
        """Answer a GET with a body that ends with the connection."""
        self.close_connection = True
        self.send_response(200)
        for name, value in [*headers, ("Connection", "close")]:
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def leave(self):
        """Refuse every other connection from here on."""
        self.close_connection = True
        self.server.socket.close()
        # The accept loop may still hold the socket for one round.
        time.sleep(0.2)

    def do_HEAD(self):
        if self.server.mode == "leaves":
            self.leave()
        self.reply(200, headers=[("Connection", "close")] if self.close_connection else ())

    def do_PUT(self):
        path, _ = self.target()
        data, headers = self.receive()
        meta = {k.lower(): v for k, v in self.headers.items() if k.lower().startswith("x-amz-meta-")}
        assert set(meta) <= set(self.signed()), self.signed()
        server = self.server
        with server.lock:
            server.count["PUT"] += 1
            if server.mode == "refuse-some" and server.count["PUT"] % 3 == 0:
                status = 503
            else:
                status = 200
                versions = server.objects.setdefault(path, [])
                version = server.version.format(server.count["PUT"]) if server.versioned else ""
                versions.append((version, data, meta))
                server.stored[path] = sha(data)
        if server.mode == "slow":
            time.sleep(0.02)
        if status == 200 and version:
            headers.append(("x-amz-version-id", version))
        self.reply(status, headers=headers)

    def do_GET(self):
        path, version = self.target()
        server = self.server
        with server.lock:
            server.count["GET"] += 1
            number = server.count["GET"]
            found = [v for v in server.objects.get(path, [])
                     if not version or v[0] == version or server.mode == "latest"]
        if not found:
            return self.reply(404)
        returned, data, meta = found[-1]
        damage = server.damage and server.damage(number, path, data, dict(meta))
        if damage == "broken":
            # Fewer bytes than announced, then the end of the connection.
            self.close_connection = True
            return self.reply(200, data[:-1], meta.items(), len(data))
        if damage:
            data, meta = damage
        named = {"unnamed": [], "two names": ["other", returned], "then none": ["other", ""],
                 "none first": ["", returned]}.get(server.mode, [returned] if returned else [])
        headers = [*meta.items(), *(("x-amz-version-id", name) for name in named)]
        if server.mode == "unframed":
            return self.unframed(data, headers)
        self.deliver(data, headers)

    def do_DELETE(self):
        path, version = self.target()
        server = self.server
        with server.lock:
            server.count["DELETE"] += 1
            kept = [v for v in server.objects.get(path, []) if version and v[0] != version]
            assert len(kept) < len(server.objects.get(path, [])), (path, version)
            if kept:
                server.objects[path] = kept
            else:
                server.objects.pop(path)
        self.reply(204)


class Server(ThreadingHTTPServer):
    daemon_threads = False
    # Every lane of every worker can connect at the same moment.
    request_queue_size = 256
    failure = None
    # Clients other than the native one may sort the query only for its signature.
    sorts = True
    driver = "s3"
    again = False  # Whether another attempt of a request can have another answer.
    version = "v{}/+="  # What the service calls the version that a PUT with this number leaves.

    def __init__(self, objects, mode, versioned, damage, handler, host="127.0.0.1"):
        super().__init__((host, 0), handler)
        self.lock = threading.Lock()
        self.count, self.requests, self.log = Counter(), 0, []
        self.objects, self.mode, self.versioned, self.damage = objects, mode, versioned, damage
        self.stored = {}  # What was written, whether or not it was deleted later.
        self.failures = {}  # Of requests that come again.

    def handle_error(self, request, client_address):
        self.failure = self.failure or traceback.format_exc()


class Run:
    """One spt process, the objects it left and its files. Its arguments and environment have PORT for that of the server."""

    service, driver = Server, "s3"

    def __init__(self, options, work, args, objects=None, mode="", versioned=False, damage=None, stop=None,
                 act=None, env=None, handler=Storage, relative=False):
        self.work = work
        with self.service(dict(objects or {}), mode, versioned, damage, handler) as server:
            server.driver = self.driver
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            port = server.server_port
            args = [arg.replace("PORT", str(port)) for arg in args]
            if args[0] == "engine":
                command = ["engine", f"--log-dir={work}", f"--storage-driver-type={self.driver}",
                           "--storage-net-node-addrs=127.0.0.1", f"--storage-net-node-port={port}",
                           "--storage-auth-uid=fixture", f"--storage-auth-secret={SECRET}",
                           "--storage-auth-version=4", *args[1:]]
            else:
                # A script says itself where its objects are.
                target = [] if {"--scenario", "-e"} & set(args) else ["-e", f"http://127.0.0.1:{port}"]
                target += ["-b", "fixture"] if not {"--scenario", "-b", "--buckets", "replay"} & set(args) else []
                command = ["run"] if args[0] != "replay" else []
                command += [*args, "--headless", *target, "--log-dir", work.name if relative else str(work)]
            started = time.monotonic()
            process = subprocess.Popen(
                [options.binary, *command], cwd=work.parent if relative else work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                # Python ignores SIGXFSZ. A process that inherits this gets an error like that of a full disk.
                # No run has a terminal.
                restore_signals=act is None, start_new_session=True,
                env={"HOME": str(work), "PATH": os.defpath, "S3_ACCESS_KEY": "fixture",
                     "S3_SECRET_KEY": SECRET, "HOSTNAME": "fixture-node",
                     **({"SPT_S3_DRIVER": "aws"} if self.driver == "s3-aws" else {}),
                     **{name: text.replace("PORT", str(port)) for name, text in (env or {}).items()}})
            try:
                if stop:
                    while not stop(server):
                        assert process.poll() is None, process.stdout.read()
                        assert time.monotonic() - started < 60, "never reached the stop condition"
                        time.sleep(0.01)
                    act(process) if act else process.send_signal(signal.SIGINT)
                self.output = process.communicate(timeout=120)[0].decode()
            finally:
                process.kill()
                server.shutdown()
                thread.join()
            server.server_close()
            assert server.failure is None, server.failure
            self.count, self.objects, self.log, self.server = server.count, server.objects, server.log, server
        self.code, self.pid, self.seconds = process.returncode, process.pid, time.monotonic() - started
        assert SECRET not in self.output
        # The names of the phases of one run have their number.
        self.steps = sorted(path.parent for path in work.glob("log/*/errors.log"))
        for step in self.steps:
            for path in step.iterdir():
                assert not path.is_file() or SECRET not in path.read_text(), path
            assert not list(step.glob(".spt-*")), "staged files were left behind"

        assert not list(work.glob(".spt-*")), "staged files were left behind"
        for path in work.iterdir():
            assert not path.is_file() or SECRET.encode() not in path.read_bytes(), path

    def report(self):
        """Where the summary of a run is."""
        return self.work / f"spt_{self.work.name}_results_summary.txt"

    def extra(self):
        """What lies beside the steps and not in each results directory."""
        return {p.name for p in self.work.iterdir()} - {"log", "index.json", self.report().name, *DESCRIPTION}

    def index(self):
        """The integrity summary, once the listed files are the ones there."""
        index = json.loads((self.work / "index.json").read_text())
        files = {f["name"]: f["size"] for f in index["runFiles"]}
        assert files == {p.name: p.stat().st_size for p in self.work.iterdir()
                         if p.is_file() and p not in (self.work / "index.json", self.report())}, files
        assert index["outputDir"] == str(self.work) and index["generatedAt"].endswith("Z")
        return index["integrity"]

    def custody(self, step=-1):
        counts = json.loads((self.steps[step] / "custody.json").read_text())
        assert counts["terminally_reconciled"], counts
        return counts

    def table(self, name, header, step=-1):
        with (self.steps[step] / name).open(newline="") as f:
            rows = list(csv.reader(f))
        assert rows[0] == header, rows[0]
        assert all(len(row) == len(header) for row in rows)
        return [dict(zip(header, row)) for row in rows[1:]]

    def performance(self, phase, step=-1, driver=None):
        (row,) = self.table("integrity.performance.csv", PERFORMANCE, step)
        assert (row["phase"], row["algorithm"], row["additional_payload_passes"]) == (phase, "sha256", "0")
        assert (row["node"], row["driver"]) == ("fixture-node", driver or self.driver)
        seconds, rate = float(row["hash_worker_seconds"]), float(row["mean_worker_hash_mib_per_second"])
        assert abs(rate * seconds * (1 << 20) / int(row["bytes"]) - 1) < 1e-3, row
        assert (row["time_to_first_request_seconds"] == "") == (phase == "read_verify")
        return int(row["objects"]), int(row["bytes"])

    def total(self, column, step=-1):
        with (self.steps[step] / "metrics.total.csv").open(newline="") as f:
            (row,) = csv.DictReader(f)
        return int(row[column])


def manifest(path):
    text = path.read_bytes()
    rows = list(csv.reader(text.decode().splitlines()))
    assert rows[0] == MANIFEST
    keys = [(b.encode(), k.encode(), v.encode()) for b, k, _, v in rows[1:]]
    assert keys == sorted(set(keys))
    return [tuple(row) for row in rows[1:]]


def committed(path, producer, run=77, kind="engine_step"):
    """The rows of a manifest whose completion record is right."""
    text, rows = path.read_bytes(), manifest(path)
    record = json.loads(path.with_name(path.name.removesuffix(".csv") + ".complete.json").read_text())
    n = len(rows)
    assert record == {
        "version": 2, "status": "complete", "run_id": run, "producer_kind": kind, "producer_id": producer,
        "artifact": path.name, "source_record_count": n, "unique_record_count": n, "selected_record_count": n,
        "excluded_delete_marker_count": 0, "manifest_bytes": len(text), "manifest_sha256": sha(text)}, record
    return rows


def discard(path):
    """Remove a manifest and its completion record."""
    path.unlink(), path.with_name(path.name.removesuffix(".csv") + ".complete.json").unlink()


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, step, *args):
    return ["engine", f"--load-op-type={op}", f"--load-step-id={step}", "--run-id=77",
            "--storage-integrity-mode=metadata", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args]


def create(work, n, *args, size="10KB"):
    return engine("create", "create", f"--load-op-limit-count={n}", "--item-output-path=/fixture",
                  f"--item-data-size={size}", f"--item-output-file={work}.csv", *args)


def read(path, *args, provenance="external", op="read"):
    return engine(op, op, f"--item-input-file={path}", f"--storage-integrity-input-provenance={provenance}",
                  f"--item-output-file={path}.out.csv", *args)


def inventory(work, objects, name="input"):
    """A manifest of stored objects with one version each."""
    path = work.parent / f"{work.name}-{name}.csv"
    rows = sorted((*key[1:].split("/", 1), str(len(data)), version)
                  for key, versions in objects.items() for version, data, _ in versions)
    with path.open("w", newline="") as f:
        csv.writer(f, lineterminator="\n").writerows([MANIFEST, *rows])
    return path


def stored(n, size=5000):
    result = {}
    for i in range(n):
        data = os.urandom(size + i)
        result[f"/fixture/o{i:03}"] = [("", data, describe(data))]
    return result


@case
def create_describes_and_commits_every_object(run, work):
    for versioned in (False, True):
        r = run(create(work, 40, "--storage-integrity-output-requireExactCount=true"), versioned=versioned)
        assert r.code == 0, r.output
        expected = sorted(("fixture", path[9:], "10240", version) for path, versions in r.objects.items()
                          for version, _, _ in versions)
        path = work.with_name(work.name + ".csv")
        assert len(expected) == 40 and committed(path, "create") == expected
        for (_, data, meta), in r.objects.values():
            assert meta == describe(data)
        assert r.performance("write_prehash") == (40, 40 * 10240)
        assert not (r.steps[0] / "integrity.failures.csv").exists()
        discard(path)


@case
def steps_hand_over_versions_until_the_cleanup(run, work):
    first = run(create(work, 30), versioned=True)
    path = work.with_name(work.name + ".csv")
    # A newer version of each object must not matter.
    objects = {k: [*v, ("newer", b"x", {})] for k, v in first.objects.items()}
    args = ["--storage-integrity-input-expectedProducerId=create"]
    r = run(read(path, *args, provenance="Engine_Step"), objects=objects)
    assert r.code == 0 and r.count == {"GET": 30}, r.output
    out = path.with_name(path.name + ".out.csv")
    assert committed(out, "read") == manifest(path)
    assert r.table("integrity.failures.csv", FAILURES) == []
    assert r.performance("read_verify") == (30, 30 * 10240)
    args = ["--storage-integrity-input-expectedProducerId=read"]
    r = run(read(out, *args, provenance="engine_step", op="delete"), objects=objects)
    assert r.code == 0 and r.count == {"DELETE": 30}, r.output
    assert {v[0][0] for v in r.objects.values()} == {"newer"} and len(r.objects) == 30
    assert committed(out.with_name(out.name + ".out.csv"), "delete") == manifest(path)


@case
def a_reply_should_name_the_version(run, work):
    data = os.urandom(300)
    objects = {"/fixture/o": [("old", data, describe(data)), ("new", data[:-1], describe(data[:-1]))]}
    path = work.with_name(work.name + ".csv")
    path.write_text(f"{','.join(MANIFEST)}\nfixture,o,300,old\n")
    for mode, right in [("", 1), ("unnamed", 1), ("two names", 0)]:
        r = run(read(path), objects=objects, mode=mode)
        assert (r.custody()["accepted"], r.custody()["failed"]) == (right, 1 - right), (mode, r.output)
        note = "1 replies did not name the requested object version, so it is unconfirmed"
        assert (note in (r.steps[0] / "messages.log").read_text()) == (mode == "unnamed")
        assert r.total("CountCorrupt") == 0
        out = path.with_name(path.name + ".out.csv")
        assert len(manifest(out)) == right
        discard(out)


@case
def another_version_proves_nothing(run, work):
    first = run(create(work, 12), versioned=True)
    path = work.with_name(work.name + ".csv")
    # The server ignores the version in a GET. What it returns is intact.
    newer = {k: [*v, ("newer", b"x", describe(b"x"))] for k, v in list(first.objects.items())[:4]}
    objects = first.objects | newer
    r = run(read(path), objects=objects, mode="latest")
    assert r.code == 0 and (r.custody()["accepted"], r.custody()["failed"]) == (8, 4), r.output
    assert r.total("CountCorrupt") == 0 and r.table("integrity.failures.csv", FAILURES) == []
    assert "another object version" in (r.steps[0] / "errors.log").read_text()
    verified = committed(path.with_name(path.name + ".out.csv"), "read")
    assert {row[1] for row in verified} == {k[9:] for k in objects if k not in newer}
    # Neither do two versions, and an empty name does not hide the other one.
    for mode in ("two names", "then none", "none first"):
        for route in ([], ["--interfaces", "lo"]):
            r = run(write_verify(8, "--cleanup", *route), versioned=True, mode=mode)
            assert r.code == 1 and len(r.objects) == 8 and not r.count["DELETE"], (mode, route, r.output)
            # The AWS SDK does not read an answer with two of them at all.
            errors = (r.steps[1] / "errors.log").read_text()
            assert {"s3": "another object version"}.get(r.driver, "transport failure") in errors, (mode, route, errors)
    # Not even if the manifest asks for no version.
    objects = {key: [("v1", *held[0][1:])] for key, held in stored(4).items()}
    path = inventory(work, {key: [("", *held[0][1:])] for key, held in objects.items()})
    out = path.with_name(path.name + ".out.csv")
    for mode, right in [("", 4), ("unnamed", 4), ("two names", 0), ("then none", 0), ("none first", 0)]:
        for route in ([], ["--storage-net-interfaces=lo"]):
            r = run(read(path, *route), objects=objects, mode=mode)
            assert r.custody()["accepted"] == right == len(committed(out, "read")), (mode, route, r.output)
            assert r.total("CountCorrupt") == 0
            discard(out)


@case
def every_kind_of_corruption_has_its_reason(run, work):
    objects = stored(12)
    kinds = [
        ("digest_mismatch", lambda d, m: (d[:-1] + bytes([d[-1] ^ 1]), m)),
        ("size_mismatch", lambda d, m: (d + b"more", m)),
        ("size_mismatch", lambda d, m: (d[:-1], m)),
        ("metadata_missing", lambda d, m: (d, {})),
        ("metadata_missing", lambda d, m: (d, {k: v for k, v in m.items() if not k.endswith("digest")})),
        ("metadata_invalid", lambda d, m: (d, describe(d, version="2"))),
        ("metadata_invalid", lambda d, m: (d, describe(d, digest="abc"))),
        ("algorithm_unsupported", lambda d, m: (d, describe(d, algorithm="md5"))),
    ]

    def damage(_, path, data, meta):
        index = int(path[-3:])
        return kinds[index][1](data, meta) if index < len(kinds) else None

    path = inventory(work, objects)
    r = run(read(path), objects=objects, damage=damage)
    assert r.code == 0 and (r.custody()["accepted"], r.custody()["failed"]) == (4, 8), r.output
    assert (r.total("CountFail"), r.total("CountCorrupt")) == (8, 8)
    rows = {row["key"]: row for row in r.table("integrity.failures.csv", FAILURES)}
    assert len(rows) == 8
    for index, (reason, change) in enumerate(kinds):
        row, (_, data, meta) = rows[f"o{index:03}"], objects[f"/fixture/o{index:03}"][0]
        sent = change(data, meta)[0]
        assert row["reason"] == reason, row
        assert (row["node"], row["step"], row["driver"], row["attempt"]) == ("fixture-node", "read", r.driver, "1")
        assert (row["actual_digest"], row["actual_size"]) == (sha(sent), str(len(sent)))
        known = reason in ("digest_mismatch", "size_mismatch")
        assert (row["expected_digest"], row["expected_size"]) == ((sha(data), str(len(data))) if known else ("", ""))
        assert row["request_id"].startswith("request-") and row["timestamp"].endswith("Z")
        assert row["algorithm"] == "sha256" and row["first_mismatch_offset"] == ""
    verified = committed(path.with_name(path.name + ".out.csv"), "read")
    assert [key for _, key, _, _ in verified] == [f"o{i:03}" for i in range(8, 12)]
    assert r.performance("read_verify")[0] == 12
    assert "8 of 12 objects failed verification" in (r.steps[0] / "errors.log").read_text()


@case
def a_broken_transfer_is_not_corruption(run, work):
    objects = stored(10)
    path = inventory(work, objects)
    r = run(read(path), objects=objects, damage=lambda n, *_: "broken" if n % 2 else None)
    assert r.code == 0 and r.custody()["failed"] == 5, r.output
    assert (r.total("CountFail"), r.total("CountCorrupt")) == (5, 0)
    assert r.table("integrity.failures.csv", FAILURES) == []
    assert len(committed(path.with_name(path.name + ".out.csv"), "read")) == 5
    assert r.performance("read_verify")[0] == 5


@case
def only_proven_objects_reach_the_manifest(run, work):
    path = work.with_name(work.name + ".csv")
    r = run(create(work, 30), mode="refuse-some")
    assert r.code == 0 and r.custody()["failed"] == 10, r.output
    assert {f"/fixture/{key}" for _, key, _, _ in committed(path, "create")} == set(r.objects)
    # Hashing counts, whatever happens to the request.
    assert r.performance("write_prehash")[0] == 30
    # An exact count is a promise, so this manifest stays uncommitted.
    discard(path)
    r = run(create(work, 30, "--storage-integrity-output-requireExactCount=true"), mode="refuse-some")
    assert r.code == 1 and "expected 30 created objects, but 20 succeeded" in r.output, r.output
    assert len(manifest(path)) == 20 and not path.with_name(work.name + ".complete.json").exists()
    # An existing file is never replaced.
    before = path.read_bytes()
    r = run(create(work, 5))
    assert r.code == 1 and not r.count["PUT"] and path.read_bytes() == before, r.output


@case
def a_cancelled_step_commits_nothing(run, work):
    path = work.with_name(work.name + ".csv")
    r = run(create(work, 100000), mode="slow", stop=lambda server: server.count["PUT"] > 40)
    assert r.code == 1 and "cancelled" in r.output, r.output
    assert {f"/fixture/{key}" for _, key, _, _ in manifest(path)} <= set(r.objects)
    assert len(manifest(path)) == r.custody()["accepted"] > 0
    assert not path.with_name(work.name + ".complete.json").exists()


@case
def an_empty_selection_is_a_result(run, work):
    path = inventory(work, {})
    r = run(read(path))
    assert r.code == 0 and not r.count, r.output
    assert committed(path.with_name(path.name + ".out.csv"), "read") == []
    assert r.table("integrity.failures.csv", FAILURES) == []
    assert r.table("integrity.performance.csv", PERFORMANCE) == []


@case
def another_size_proves_nothing(run, work):
    objects = stored(4)
    path = inventory(work, objects)
    data = b"an intact object from somebody else"
    for changed in (data, b""):
        r = run(read(path), objects=objects | {"/fixture/o002": [("", changed, describe(changed))]})
        assert r.code == 0 and (r.custody()["accepted"], r.custody()["failed"]) == (3, 1), r.output
        assert r.total("CountCorrupt") == 0 and r.performance("read_verify")[0] == 4
        assert "another size than in its manifest" in (r.steps[0] / "errors.log").read_text()
        out = path.with_name(path.name + ".out.csv")
        assert [row[1] for row in committed(out, "read")] == ["o000", "o001", "o003"]
        discard(out)
    with fleet(work) as workers:
        r = run(read_verify(path, *workers.args), objects=objects | {"/fixture/o002": [("", data, describe(data))]})
        assert r.code == 1 and counts(r.index()) == [4, 4, 3, 0, 1], r.output
        assert sum(workers.hashed(r, "read_verify", 0).values()) == 4


@case
def the_end_of_a_connection_is_not_the_end_of_an_object(run, work):
    objects = stored(6)
    path = inventory(work, objects)
    r = run(read(path), objects=objects, mode="unframed",
            damage=lambda n, path, data, meta: {"1": (data[:-1], meta), "2": (flipped(data, 9), meta),
                                               "3": (data + b"+", meta)}.get(path[-1]))
    assert r.code == 0 and (r.custody()["accepted"], r.custody()["failed"]) == (3, 3), r.output
    assert {row["key"]: row["reason"] for row in r.table("integrity.failures.csv", FAILURES)} == {
        "o002": "digest_mismatch", "o003": "size_mismatch"}


@case
def a_manifest_cannot_change_what_a_cleanup_deletes(run, work):
    prefix = "p" * 960
    objects = {f"/fixture/{prefix}{i:04}": [("", b"1", {})] for i in range(4420)}
    path = inventory(work, objects)
    text = path.read_bytes()
    assert len(text) > 4 << 20

    def redirect(_):
        # In place, as an open file would see it.
        with path.open("r+b") as f:
            f.write(text.replace(b"p4419,", b"p9999,"))
    other = {f"/fixture/{prefix}9999": [("", b"2", {})]}
    r = run(read(path, op="delete"), objects=objects | other, stop=lambda server: server.count["DELETE"] > 0,
            act=redirect)
    assert r.code == 0 and r.objects == other, (r.output, len(r.objects))


@case
def a_replaced_row_is_never_deleted(run, work):
    n, prefix = 260, "p" * 850
    foreign = "/fixture/" + "z" * 850
    replaced = []

    def change(process):
        """Put another object into the manifest as soon as that exists."""
        (step,) = (work.with_name(work.name + "-run") / "log").glob("*-verify")
        while process.poll() is None:
            try:
                with (step / "verified.csv").open("r+b", buffering=0) as f:
                    f.seek(-1400, os.SEEK_END)
                    last = f.read().splitlines(keepends=True)[-1]
                    f.seek(-len(last), os.SEEK_END)
                    f.write(f"fixture,{foreign[9:]},10240,\n".encode())
                    f.truncate()
                return replaced.append(step)
            except FileNotFoundError:
                pass
    directory = work.with_name(work.name + "-run")
    r = run(write_verify(n, "--cleanup", f"--prefix={prefix}", "--threads=16"), directory=directory,
            objects={foreign: [("", b"an earlier file", {})]}, stop=lambda server: server.count["GET"] == n, act=change)
    # The cleanup may have started before, with the right rows. The last check
    # of the run can still find the other one.
    assert replaced and foreign in r.objects and r.count["DELETE"] in (0, n), (r.count, r.output)
    assert r.code == 1 or r.count["DELETE"] == n and r.code == 0, r.output


@case
def requests_that_never_start_leave_valid_evidence(run, work):
    r = run(create(work, 4, "--storage-net-interfaces=lo"), mode="leaves")
    assert r.code == 1 and (r.custody()["accepted"], r.custody()["failed"]) == (0, 4), r.output
    assert r.performance("write_prehash") == (4, 4 * 10240)
    r = run(write_verify(4, "--interfaces", "lo"), mode="leaves")
    assert r.code == 1 and "no write delay" not in r.output and not r.count["GET"], r.output


@case
def unusual_keys_survive(run, work):
    objects = {}
    for key in ["a b", "comma,quote\"", "line\nbreak", "plus+percent%41", "ünï/çode~", "dir//x/", "?q=1&versionId=2"]:
        data = os.urandom(100)
        objects["/fixture/" + key] = [(f"id {len(objects)}\"+/", data, describe(data))]
    path = inventory(work, objects)
    r = run(read(path), objects=objects)
    assert r.code == 0 and r.count == {"GET": 7} and r.custody()["accepted"] == 7, r.output
    out = path.with_name(path.name + ".out.csv")
    r = run(read(out, op="delete"), objects=objects)
    assert r.code == 0 and not r.objects, (r.output, r.objects.keys())


@case
def settings_are_checked_before_any_request(run, work):
    objects = stored(3)
    path = inventory(work, objects)
    producer = "--storage-integrity-input-expectedProducerId=create"
    for args, code, text in [
        (read(path, provenance="none"), 2, "metadata-mode READ requires explicit storage.integrity.input.provenance"),
        (read(path, provenance="none", op="delete"), 2, "metadata-mode DELETE requires explicit"),
        (read(path, provenance="engine_step"), 2, "requires storage.integrity.input.expectedProducerId"),
        (read(path, producer, provenance="engine_step"), 1, "not committed by the expected producer"),
        (read(path, producer, provenance="someone"), 2, "valid values: none, engine_step, cli_stager, external"),
        (read(path, "--load-op-recycle-mode=true"), 2, "recycling is outside integrity metadata"),
        (read(path, "--storage-integrity-output-requireExactCount=true"), 2, "valid only for CREATE"),
        (read(path, "--storage-integrity-selection-requireNonEmpty=true"), 2, "valid only for LIST"),
        (read(path, "--storage-integrity-selection-maxCount=-1"), 2, "must be non-negative"),
        (read(path, "--storage-integrity-algorithm=md5"), 2, "storage.integrity.algorithm has an unsupported value"),
        (read(path, "--storage-integrity-mode=strict"), 2, "valid values: none, metadata"),
        (read(path, "--storage-integrity-mode=none", "--storage-integrity-output-requireExactCount=true"), 2,
         "requires metadata integrity mode"),
        (create(work, 0, "--load-step-limit-time=5s", "--storage-integrity-output-requireExactCount=true"), 2,
         "requires a positive load.op.limit.count"),
        (create(work, 5, f"--item-input-file={path}"), 2, "copy CREATE"),
        (engine("read", "read", "--storage-integrity-input-provenance=external"), 2,
         "requires a finite item input file"),
        (engine("noop", "noop", "--load-op-limit-count=5"), 2, "needs load.op.type create, read, list or delete"),
    ]:
        r = run(args, objects=objects)
        assert r.code == code and text in r.output and not r.count, (args, r.code, r.output)
    # A legacy inventory is not a manifest.
    legacy = path.with_name(path.name + ".legacy.csv")
    legacy.write_text("/fixture/o000,0,5000,0/0\n")
    r = run(read(legacy), objects=objects)
    assert r.code == 1 and "manifest must start with the header" in r.output and not r.count, r.output


SELECTED = "selection_count verification_attempted_count verified_count corrupt_count remaining_count".split()


def counts(summary):
    """The counts that a complete run states, in the order of SELECTED."""
    assert summary["complete"] and summary["selection_counts_valid"], summary
    assert "finalization_error" not in summary, summary
    return [summary[name] for name in SELECTED]


def write_verify(n, *args):
    return ["write-verify", f"--object-count={n}", "--object-size=10KB", "--threads=4", *args]


def read_verify(path, *args):
    return ["read-verify", f"--items-file={path}", "--threads=4", *args]


@case
def a_clean_run_proves_and_then_deletes_its_objects(run, work):
    for versioned in (False, True):
        r = run(write_verify(40, "--cleanup"), versioned=versioned)
        assert r.code == 0 and r.count == {"PUT": 40, "GET": 40, "DELETE": 40} and not r.objects, r.output
        summary = r.index()
        assert counts(summary) == [40, 40, 40, 0, 0]
        assert not (summary["empty_selection"] or summary["verification_deferred"])
        create, verify, delete = (step.name for step in r.steps)
        run_id = json.loads((r.work / "written.complete.json").read_text())["run_id"]
        written = committed(r.work / "written.csv", create, run_id)
        assert len(written) == 40 and committed(r.work / "verified.csv", verify, run_id) == written
        assert manifest(r.work / "verify-remaining.csv") == []
        # Each phase leaves its own files too, with the same content.
        for name in ("written.csv", "written.complete.json"):
            assert (r.steps[0] / name).read_bytes() == (r.work / name).read_bytes()
        digests = summary["digest_performance"]
        assert (digests["objects"], digests["bytes"]) == (80, 80 * 10240)
        assert [(p["phase"], p["objects"]) for p in digests["phases"]] == [("write_prehash", 40), ("read_verify", 40)]
        assert digests["initial_write_delay_seconds_max_node"] > 0 and digests["mean_worker_hash_mib_per_second"] > 0
        rows = (r.work / "integrity.performance.csv").read_text().splitlines()
        parts = [(step / "integrity.performance.csv").read_text().splitlines() for step in r.steps[:2]]
        assert rows == [*parts[0], *parts[1][1:]]
        for line in ("Integrity: selected=40 attempted=40 verified=40 remaining=0 corrupt=0",
                     "Integrity digest work: objects=80 bytes=819200 worker_seconds=",
                     "Integrity initial write delay: maximum_node_seconds=", f"Integrity artifacts: {r.work}"):
            assert line in r.output, (line, r.output)


@case
def corruption_has_its_own_exit_code(run, work):
    damaged = lambda _, path, data, meta: (flipped(data, -1), meta) if int(sha(path.encode()), 16) % 3 == 0 else None
    r = run(write_verify(60, "--cleanup", "--integrity-max-console-failures=2"), damage=damaged)
    bad = len(r.objects)
    assert 0 < bad < 60 and r.code == 20, r.output
    assert f"integrity verification detected {bad} corrupt object(s)\n" in r.output, r.output
    # Only verified objects are deleted.
    assert counts(r.index()) == [60, 60, 60 - bad, bad, bad] and r.count["DELETE"] == 60 - bad
    left = manifest(r.work / "verify-remaining.csv")
    assert {f"/fixture/{key}" for _, key, _, _ in left} == set(r.objects)
    assert r.output.count("Integrity failure: key=") == 2 and "reason=digest_mismatch" in r.output, r.output
    failures = (r.work / "integrity.failures.csv").read_text()
    assert len(failures.splitlines()) == bad + 1
    # The rest can be verified again after a repair.
    again = run(read_verify(r.work / "verify-remaining.csv"), objects=r.objects)
    assert again.code == 0 and counts(again.index()) == [bad, bad, bad, 0, 0], again.output
    # Nothing is left to delete if no object is right.
    r = run(write_verify(8, "--cleanup"), damage=lambda _, path, data, meta: (data, {}))
    assert r.code == 20 and len(r.objects) == 8 and len(r.steps) == 2, r.output
    assert "detected 8 corrupt object(s); run also failed: step failed (0 succeeded, 8 failed)" in r.output, r.output
    assert counts(r.index()) == [8, 8, 0, 8, 8] and r.output.count("reason=metadata_missing") == 8


@case
def unread_objects_stay_unverified(run, work):
    objects = stored(9)
    path = inventory(work, objects)
    objects.pop("/fixture/o004")
    r = run(read_verify(path), objects=objects)
    assert r.code == 1 and "verification verified 8 of 9 selected objects; 1 remain unverified" in r.output, r.output
    assert counts(r.index()) == [9, 9, 8, 0, 1]
    assert [key for _, key, _, _ in manifest(r.work / "verify-remaining.csv")] == ["o004"]


@case
def a_deferred_run_is_verified_later(run, work):
    r = run(write_verify(30), versioned=True, env={"SPT_DEFER_VERIFICATION": "true"})
    assert r.code == 0 and r.count == {"PUT": 30} and len(r.steps) == 1, r.output
    summary = r.index()
    assert counts(summary) == [30, 0, 0, 0, 0] and summary["verification_deferred"]
    assert "verification deferred; selected=30 attempted=0 verified=0" in r.output
    assert "Integrity notice: verification readback is deferred; preserve written.csv" in r.output
    assert not (r.work / "verified.csv").exists()
    # A user may have edited, merged or reordered the manifest.
    header, *rows = (r.work / "written.csv").read_text().splitlines()
    path = work.with_name(work.name + "-edited.csv")
    path.write_bytes("\r\n".join([header, *reversed(rows), *rows[:7]]).encode())
    later = run(read_verify(path), objects=r.objects)
    assert later.code == 0 and later.count == {"GET": 30}, later.output
    summary = later.index()
    assert counts(summary) == [30, 30, 30, 0, 0]
    assert (summary["selection_source_count"], summary["selection_unique_count"]) == (37, 30)
    assert (later.work / "verify-input.csv").read_bytes() == (r.work / "written.csv").read_bytes()
    record = json.loads((later.work / "verify-input.complete.json").read_text())
    assert (record["producer_kind"], record["producer_id"]) == ("cli_stager", "spt-cli-items-stager-v1")
    # As in v5, only an engine has a count of delete markers.
    assert record["version"] == 1 and "excluded_delete_marker_count" not in record, record
    assert [p["phase"] for p in summary["digest_performance"]["phases"]] == ["read_verify"]
    assert "initial_write_delay_seconds_max_node" not in summary["digest_performance"]


@case
def an_empty_manifest_needs_permission(run, work):
    path = inventory(work, {})
    for args, code in [((), 1), (("--allow-empty-selection",), 0)]:
        r = run(read_verify(path, *args))
        assert r.code == code and not r.count, r.output
        assert ("verification selected zero objects; read-verify requires --allow-empty-selection" in r.output) == code
        summary = r.index()
        assert counts(summary) == [0, 0, 0, 0, 0]
        assert summary["empty_selection"] and summary["empty_allowed"] == (code == 0)


@case
def a_cancelled_run_keeps_its_evidence(run, work):
    r = run(write_verify(100000), mode="slow", stop=lambda server: server.count["PUT"] > 40)
    assert r.code == 1 and len(r.steps) == 1 and not r.count["GET"], r.output
    summary = r.index()
    assert not summary["complete"] and "did not commit written.csv" in summary["finalization_error"], summary
    assert "run cancelled; integrity result finalization: step" in r.output, r.output
    assert "Integrity result finalization failed; preserved evidence under" in r.output
    # What was already found to be damaged is still reported.
    objects = stored(300, 100)

    def damage(number, path, data, meta):
        time.sleep(0.02)
        return (data, {}) if number == 5 else None
    r = run(read_verify(inventory(work, objects)), objects=objects, damage=damage,
            stop=lambda server: server.count["GET"] > 40)
    assert r.code == 20 and "detected 1 corrupt object(s); result finalization also failed: step" in r.output, r.output
    assert "run also failed: run cancelled" in r.output and "reason=metadata_missing" in r.output, r.output
    summary = r.index()
    assert (summary["selection_count"], summary["corrupt_count"], summary["complete"]) == (300, 1, False), summary


@case
def refused_writes_are_not_verified(run, work):
    r = run(write_verify(30), mode="refuse-some")
    assert r.code == 0 and r.count["GET"] == 20 and counts(r.index()) == [20, 20, 20, 0, 0], r.output


@case
def unusable_manifests_are_refused_before_any_request(run, work):
    objects = stored(3)
    path = inventory(work, objects)
    text = path.read_text()
    for change, reason in [
        (lambda t: "/fixture/o000,0,5000,0/0\n", "manifest must start with the header"),
        (lambda t: t + "fixture,1f,5000,0/0\n", "record 5 is a row of a saved items.csv"),
        (lambda t: t + "fixture,o000,1,\n", "conflicting sizes"),
        (lambda t: t + "fixture,o009,-1,\n", "invalid size"),
        (lambda t: t + "fixture/o,009,1,\n", "record 5 has a slash in its bucket"),
        (lambda t: t + "..,fixture/o009,1,\n", "record 5 has only dots for its bucket"),
        (lambda t: "", "manifest must start with the header"),
    ]:
        path.write_text(change(text))
        r = run(read_verify(path), objects=objects)
        assert r.code == 1 and reason in r.output and not r.count, r.output
        assert not list(r.work.iterdir()), list(r.work.iterdir())
    r = run(read_verify(path.with_name("missing.csv")), objects=objects)
    assert r.code == 1 and "cannot use the manifest of --items-file: open it" in r.output, r.output
    # Evidence of another run is never mixed or replaced.
    path.write_text(text)
    first = run(read_verify(path), objects=objects)
    assert first.code == 0, first.output
    before = {p: p.read_bytes() for p in first.work.iterdir() if p.is_file()}
    r = run(read_verify(path), objects=objects, directory=first.work)
    assert r.code == 1 and "already has the verify-input.csv of another run" in r.output and not r.count, r.output
    assert before == {p: p.read_bytes() for p in first.work.iterdir() if p.is_file()}
    # A run without any objects leaves nothing but its index.
    index = work.with_name(work.name + "-index")
    index.mkdir()
    (index / "index.json").write_text("{}")
    r = run(write_verify(3), directory=index)
    assert r.code == 1 and "already has the index.json of another run" in r.output and not r.count, r.output
    assert (index / "index.json").read_text() == "{}"


@case
def a_manifest_may_come_from_a_pipe(run, work):
    objects = stored(3)
    text = inventory(work, objects).read_bytes()
    pipe = work.with_name(work.name + ".pipe")
    os.mkfifo(pipe)
    r = run(read_verify(pipe), objects=objects)
    assert r.code == 1 and "manifest must start with the header" in r.output and not r.count, r.output
    # Opened for both, so that nobody waits for the other end.
    end = os.open(pipe, os.O_RDWR)
    started = time.monotonic()
    r = run(read_verify(pipe), objects=objects, stop=lambda _: time.monotonic() > started + 1.5)
    assert r.code == 1 and "cancelled" in r.output and not r.count, r.output
    os.close(end)

    def write():
        with pipe.open("wb", buffering=0) as f:
            for i in range(0, len(text), 20):
                f.write(text[i:i + 20])
                time.sleep(0.1)
    writer = threading.Thread(target=write)
    # Neither end may be gone before the run has opened the pipe.
    guard = os.open(pipe, os.O_RDONLY | os.O_NONBLOCK)
    writer.start()
    r = run(read_verify(pipe), objects=objects)
    writer.join()
    os.close(guard)
    assert r.code == 0 and counts(r.index()) == [3, 3, 3, 0, 0], r.output


@case
def a_full_disk_does_not_hide_corruption(run, work):
    objects = stored(2)
    path = inventory(work, objects)

    def damage(number, path, data, meta):
        if number == 1:
            return data, {}
        time.sleep(1)
    r = run(["read-verify", f"--items-file={path}", "--threads=1"], objects=objects, damage=damage,
            stop=lambda server: server.count["GET"] == 2,
            act=lambda process: resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (0, 0)))
    assert r.code == 20 and "detected 1 corrupt object(s)" in r.output, r.output
    assert "finalization also failed" in r.output and not (r.work / "index.json").exists(), r.output


@case
def lost_or_changed_evidence_does_not_hide_corruption(run, work):
    objects = stored(6)
    path = inventory(work, objects)
    directory = work.with_name(work.name + "-run")

    def damage(number, path, data, meta):
        if number == 6:
            time.sleep(1)
        return (data, {}) if number < 3 else None

    def forge(_):
        """Put other failures in place of those that the run is writing."""
        (step,) = (directory / "log").glob("*-verify")
        rows = [f"t,n,{step.name},s3,o{i},,,r,digest_mismatch,sha256,,,,,,1" for i in range(9)]
        (step / "integrity.failures.csv").unlink()
        (step / "integrity.failures.csv").write_text("\n".join([",".join(FAILURES), *rows, ""]))
    with fleet(work) as workers:
        for args in ([], workers.args):
            # Without any file, the count is still known.
            where = directory if args else work.with_name(work.name + "-first")
            r = run(read_verify(path, "--threads=1", *args), objects=objects, directory=where, damage=damage,
                    stop=lambda server: server.count["GET"] == 6,
                    act=lambda _: (where / "log").rename(where / "gone"))
            assert r.code == 20 and "detected 2 corrupt object(s)" in r.output, r.output
            assert "also failed" in r.output and not r.index()["complete"], r.output
    # The measured number counts, not that of the rows.
    directory = work.with_name(work.name + "-forged")
    r = run(read_verify(path, "--threads=1"), objects=objects, directory=directory, damage=damage,
            stop=lambda server: server.count["GET"] == 6, act=forge)
    assert r.code == 20 and "detected 2 corrupt object(s)" in r.output, r.output
    assert not r.index()["complete"] and r.index()["corrupt_count"] == 2, r.output
    assert "has 9 rows, but CountCorrupt is 2" in r.output and "Integrity failure:" not in r.output, r.output


def frozen(change):
    """Change files at once, however slow this host is."""
    def act(process):
        process.send_signal(signal.SIGSTOP)
        try:
            change(process)
        finally:
            process.send_signal(signal.SIGCONT)
    return act


@case
def evidence_without_an_end_is_refused(run, work):
    """The same moment, and a file that nobody can read to its end."""
    objects = stored(6)
    path = inventory(work, objects)

    def step():
        return next((directory / "log").glob("*-verify"), Path("none"))

    def pipe(_):
        (step() / name).unlink()
        os.mkfifo(step() / name)

    def endless(_):
        (step() / name).unlink()
        (step() / name).symlink_to("/dev/zero")
    with fleet(work) as workers:
        for i, (name, change) in enumerate([
                ("metrics.total.csv", pipe), ("integrity.performance.csv", pipe), ("integrity.failures.csv", endless),
                ("verified.csv", endless), ("verified.csv", pipe)]):
            directory = work.with_name(f"{work.name}-{i}")
            r = run(read_verify(path, *workers.args), objects=objects, directory=directory,
                    stop=lambda _: (step() / "verified.complete.json").exists(), act=frozen(change))
            assert r.code == 1 and not r.index()["complete"] and name in r.output, r.output
            assert "cannot be read" in r.output or "it is not a regular file" in r.output, r.output


@case
def evidence_lost_at_the_end_counts_for_nothing(run, work):
    """The steps are done, but the workers have not shut down yet."""
    objects = stored(6)
    path = inventory(work, objects)

    def step(name):
        return next((work.with_name(f"{work.name}-{name}") / "log").glob("*-verify"), Path("none"))

    def forge(_):
        (step("forged") / "metrics.total.csv").unlink()
        with (step("forged") / "integrity.failures.csv").open("a") as f:
            f.writelines(f"t,n,{step('forged').name},s3,o{i},,,r,digest_mismatch,sha256,,,,,,1\n" for i in range(9))

    def acquit(_):
        totals = step("emptied") / "metrics.total.csv"
        rows = list(csv.DictReader(totals.read_text().splitlines()))
        assert [row["CountCorrupt"] for row in rows] == ["2"], rows
        failures = step("emptied") / "integrity.failures.csv"
        new = [file.with_suffix(".new") for file in (totals, failures)]
        with new[0].open("w", newline="") as f:
            out = csv.DictWriter(f, rows[0], lineterminator="\n")
            out.writeheader()
            out.writerow({**rows[0], "CountCorrupt": "0"})
        new[1].write_text(failures.read_text().splitlines(keepends=True)[0])
        new[0].replace(totals)
        new[1].replace(failures)

    with fleet(work) as workers:
        r = run(write_verify(8, *workers.args), directory=work.with_name(work.name + "-gone"),
                damage=lambda number, *_: "broken" if number == 8 else None,
                stop=lambda _: (step("gone") / "verified.complete.json").exists(),
                act=frozen(lambda _: step("gone").parent.rename(step("gone").parent.with_name("lost"))))
        # One object is not verified, so this run can never end well.
        assert r.code == 1 and r.count["GET"] == 8, r.output
        # A file does not add to what was found.
        r = run(read_verify(path, *workers.args), objects=objects, directory=work.with_name(work.name + "-forged"),
                stop=lambda _: (step("forged") / "verified.complete.json").exists(), act=frozen(forge))
        assert r.code == 1 and "detected" not in r.output and "Integrity failure:" not in r.output, r.output
        assert not r.index()["complete"] and r.index()["corrupt_count"] == 0, r.output
        # Nor does it take anything away, even if all files agree.
        r = run(read_verify(path, *workers.args), objects=objects, directory=work.with_name(work.name + "-emptied"),
                damage=lambda number, path, data, meta: (data, {}) if number < 3 else None,
                stop=lambda _: (step("emptied") / "verified.complete.json").exists(), act=frozen(acquit))
        assert r.code == 20 and "detected 2 corrupt object(s)" in r.output, r.output
        assert "has 0 corrupt object(s), but 2 were found" in r.output, r.output
        assert not r.index()["complete"] and r.index()["corrupt_count"] == 2, r.output


@case
def workers_keep_what_was_selected(run, work):
    """The controller judges them by the file that it divided."""
    objects = stored(9)
    path = inventory(work, objects)

    def replace(_):
        path.unlink()
        os.mkfifo(path)
    with fleet(work) as workers:
        r = run(read(path, *workers.args), objects=objects, damage=lambda *_: time.sleep(0.3),
                stop=lambda server: server.count["GET"] > 0, act=replace)
        assert r.code == 0 and len(committed(path.with_name(path.name + ".out.csv"), "read")) == 9, r.output


@case
def a_smaller_selection_hides_no_object(run, work):
    objects = stored(6)
    path = inventory(work, objects)
    missing = objects.pop("/fixture/o005")
    assert missing

    def forge(process):
        """Name only what is there, with a record that fits."""
        source = directory / "verify-input.csv"
        lines = source.read_text().splitlines(keepends=True)
        text = "".join(lines[:-1]).encode()
        record = source.with_name("verify-input.complete.json")
        changed = json.loads(record.read_text())
        changed |= {name: 5 for name in changed if name.endswith("_record_count")}
        changed |= {"manifest_bytes": len(text), "manifest_sha256": sha(text)}
        for file, content in [(source, text), (record, json.dumps(changed).encode())]:
            file.unlink()
            file.write_bytes(content)

    def block(process):
        """Leave a pipe that nobody ever writes to."""
        for name in ("verify-input.csv", "verify-input.complete.json"):
            (directory / name).unlink()
            os.mkfifo(directory / name)

    def hold(process):
        """Leave a pipe with the right record, which can be read only once."""
        record = directory / "verify-input.complete.json"
        text = record.read_bytes()
        record.unlink()
        os.mkfifo(record)
        pipes.append(os.open(record, os.O_RDONLY | os.O_NONBLOCK))
        record.write_bytes(text)

    def move(process):
        """Do the same behind a link to the directory."""
        moved = directory.with_name(directory.name + "-moved")
        # Otherwise it could make the directory again before the link is there.
        process.send_signal(signal.SIGSTOP)
        directory.rename(moved)
        directory.symlink_to(moved)
        process.send_signal(signal.SIGCONT)
        forge(process)
    replaced, pipes = "completion record was replaced after this run published it", []
    # The last run reads as many objects as the changed files name.
    five = ["--engine-override=load.op.limit.count=5"]
    for args, act, reason in [([], forge, replaced), ([], block, "not a regular file"),
                              ([], hold, "not a regular file"), (five, forge, replaced), (five, move, replaced)]:
        directory = work.with_name(f"{work.name}-{act.__name__}{len(args)}")
        r = run(read_verify(path, "--threads=1", *args), objects=objects, directory=directory, act=act,
                damage=lambda number, *_: time.sleep(1) if number == 5 else None,
                stop=lambda server: server.count["GET"] == 5)
        index = json.loads((directory / "index.json").read_text())
        assert r.code == 1 and not index["integrity"]["complete"] and reason in r.output, r.output
    for pipe in pipes:
        os.close(pipe)


def pause(pid, seconds):
    """The process stands still, and its connections stay."""
    os.kill(pid, signal.SIGSTOP)
    threading.Timer(seconds, os.kill, (pid, signal.SIGCONT)).start()


def link_of(path):
    try:
        return os.readlink(path)
    except FileNotFoundError:
        return ""


class Fleet:
    """Workers under a private sshd. The first one is the entry."""

    def __init__(self, home, server, n):
        self.server, self.stage = server, home / "stage"
        self.nodes = ["entry", *(f"w{i}:1099" for i in range(1, n))]
        self.args = ["--test-hosts=" + ",".join(f"w{i}" for i in range(n)), f"--ssh-config={home}/config",
                     f"--worker-stage-dir={self.stage}"]

    def workers(self):
        # A shell waits for each of them.
        found = [pid for pid in descendants(self.server.pid)
                 if Path(os.readlink(f"/proc/{pid}/exe")).is_relative_to(self.stage)]
        assert len(found) == len(self.nodes), found
        return found

    def kill_one(self, _):
        os.kill(self.workers()[-1], signal.SIGKILL)

    def worker_at(self, port):
        """The one whose connection to the storage has this port."""
        rows = [row.split() for row in Path("/proc/net/tcp").read_text().splitlines()[1:]]
        sockets = {f"socket:[{row[9]}]" for row in rows if int(row[1].split(":")[1], 16) == port}
        ((worker, _),) = [(pid, link) for pid in self.workers() for link in map(link_of, Path(f"/proc/{pid}/fd").iterdir())
                          if link in sockets]
        return worker

    def silence_one(self, seconds):
        """One of them works on, but nobody hears from it."""
        # A connection without a command has the calls to a worker.
        links = [pid for pid in descendants(self.server.pid)
                 if "sshd" in Path(f"/proc/{pid}/comm").read_text() and not [*descendants(pid)]]
        assert len(links) == len(self.nodes), links
        pause(links[-1], seconds)

    def hashed(self, run, phase, step, driver=None):
        """What each worker states about its hashing."""
        rows = run.table("integrity.performance.csv", PERFORMANCE, step)
        assert all((row["phase"], row["driver"]) == (phase, driver or run.driver) for row in rows)
        assert [row["node"] for row in rows] == [node for node in self.nodes if node in {r["node"] for r in rows}]
        return {row["node"]: int(row["objects"]) for row in rows}


# Linux takes the ports of connections from the range above these. So nobody gets one before SPT listens on it.
PORTS = itertools.cycle(random.sample(range(20000, 32000), 2000))


def free_port():
    while True:
        with socket.socket() as place:
            try:
                place.bind(("127.0.0.1", next(PORTS)))
                return place.getsockname()[1]
            except OSError:
                pass


@contextmanager
def fleet(work, n=3, more=""):
    """`more` is part of the environment of each worker."""
    home = work.with_name(work.name + "-ssh")
    (home / "stage").mkdir(parents=True)
    with loopback(home, {"HOME": str(home), "TMPDIR": str(home), "PATH": "/usr/bin:/bin"}, more) as server:
        yield Fleet(home, server, n)
        assert not any((home / "stage").iterdir()), "a worker left files behind"


@case
def workers_prove_the_same_as_one_host(run, work):
    with fleet(work) as workers:
        r = run(write_verify(41, "--cleanup", *workers.args), versioned=True)
    assert r.code == 0 and r.count == {"PUT": 41, "GET": 41, "DELETE": 41} and not r.objects, r.output
    summary = r.index()
    assert counts(summary) == [41, 41, 41, 0, 0]
    run_id = json.loads((r.work / "written.complete.json").read_text())["run_id"]
    written = committed(r.work / "written.csv", r.steps[0].name, run_id)
    assert len(written) == 41 and committed(r.work / "verified.csv", r.steps[1].name, run_id) == written
    for step, phase in enumerate(["write_prehash", "read_verify"]):
        hashed = workers.hashed(r, phase, step)
        assert list(hashed) == workers.nodes and sorted(hashed.values()) == [13, 14, 14], hashed
    # What each worker sent stays beside the merged files.
    for step, name in [(0, "written"), (1, "verified")]:
        parts = [r.steps[step] / f"{name}.node-{i:03}.csv" for i in range(3)]
        rows = [row for part in parts for row in csv.reader(part.read_text().splitlines()[1:])]
        assert sorted(map(tuple, rows)) == sorted(written)
        for i in range(3):
            assert len(r.table(f"integrity.performance.node-{i:03}.csv", PERFORMANCE, step)) == 1
            assert (r.steps[step] / f"integrity.failures.node-{i:03}.csv").exists() == (name == "verified")
    digests = summary["digest_performance"]
    assert [(p["objects"], p["bytes"]) for p in digests["phases"]] == [(41, 41 * 10240)] * 2
    assert digests["initial_write_delay_seconds_max_node"] > 0
    assert not (r.steps[2] / "integrity.performance.csv").exists()


@case
def workers_name_every_damaged_object(run, work):
    damaged = lambda _, path, data, meta: (flipped(data, -1), meta) if int(sha(path.encode()), 16) % 3 == 0 else None
    with fleet(work) as workers:
        r = run(write_verify(90, "--cleanup", *workers.args), damage=damaged)
        bad = len(r.objects)
        assert 9 < bad < 90 and r.code == 20, r.output
        assert counts(r.index()) == [90, 90, 90 - bad, bad, bad] and r.count["DELETE"] == 90 - bad
        rows = r.table("integrity.failures.csv", FAILURES, 1)
        assert {f"/fixture/{row['key']}" for row in rows} == set(r.objects) and len(rows) == bad
        assert {row["node"] for row in rows} == set(workers.nodes)
        assert {(row["step"], row["driver"], row["reason"]) for row in rows} == {
            (r.steps[1].name, r.driver, "digest_mismatch")}
        assert sum(workers.hashed(r, "read_verify", 1).values()) == 90
        assert f"{bad} of 90 objects failed verification" in (r.steps[1] / "errors.log").read_text()
        assert r.total("CountCorrupt", 1) == bad
        again = run(read_verify(r.work / "verify-remaining.csv", *workers.args), objects=r.objects)
        assert again.code == 0 and counts(again.index()) == [bad, bad, bad, 0, 0], again.output
        # All workers fail if no object is right.
        r = run(read_verify(r.work / "verify-remaining.csv", *workers.args), objects=r.objects,
                damage=lambda _, path, data, meta: (data, {}))
        assert r.code == 20 and counts(r.index()) == [bad, bad, 0, bad, bad], r.output


@case
def workers_may_have_nothing_to_do(run, work):
    with fleet(work) as workers:
        objects = stored(2)
        r = run(read_verify(inventory(work, objects), *workers.args), objects=objects)
        assert r.code == 0 and counts(r.index()) == [2, 2, 2, 0, 0], r.output
        assert workers.hashed(r, "read_verify", 0) == {node: 1 for node in workers.nodes[:2]}
        path = inventory(work, {}, "empty")
        for args, code in [((), 1), (("--allow-empty-selection",), 0)]:
            r = run(read_verify(path, *args, *workers.args))
            assert r.code == code and not r.count and counts(r.index()) == [0, 0, 0, 0, 0], r.output


@case
def workers_share_an_exact_count(run, work):
    path = work.with_name(work.name + ".csv")
    exact = "--storage-integrity-output-requireExactCount=true"
    with fleet(work) as workers:
        for n in (2, 31):
            r = run(create(work, n, exact, *workers.args))
            assert r.code == 0 and len(committed(path, "create")) == n == len(r.objects), r.output
            discard(path)
        r = run(create(work, 30, exact, *workers.args), mode="refuse-some")
        assert r.code == 1 and "expected 30 created objects, but 20 succeeded" in r.output, r.output
        assert len(manifest(path)) == 20 and not path.with_name(work.name + ".complete.json").exists()
        # No file of an earlier step is replaced, or trusted without its producer.
        r = run(create(work, 5, *workers.args))
        assert r.code == 1 and not r.count and len(manifest(path)) == 20, r.output
        producer = "--storage-integrity-input-expectedProducerId=create"
        r = run(read(path, producer, *workers.args, provenance="engine_step"))
        assert r.code == 1 and "not committed by the expected producer" in r.output and not r.count, r.output


@case
def a_lost_worker_hides_no_damage(run, work):
    objects = stored(300, 100)

    def damage(number, path, data, meta):
        time.sleep(0.03)
        return (data, {}) if number <= 30 else None
    with fleet(work) as workers:
        path = inventory(work, objects)
        r = run(read_verify(path, *workers.args), objects=objects, damage=damage,
                stop=lambda server: server.count["GET"] > 150, act=workers.kill_one)
        # The rows of the lost worker are gone, but it had told their number.
        rows = r.table("integrity.failures.csv", FAILURES)
        assert r.code == 20 and 0 < len(rows) < 30, r.output
        assert "detected 30 corrupt object(s); result finalization also failed: metrics.total.csv" in r.output
        assert "run also failed: incomplete worker evidence" in r.output, r.output
        summary = r.index()
        assert (summary["corrupt_count"], summary["complete"]) == (30, False), summary
        assert not (r.steps[0] / "verified.complete.json").exists()
        proven = {key for _, key, _, _ in manifest(r.steps[0] / "verified.csv")}
        assert proven and proven.isdisjoint(row["key"] for row in rows)
        # An interrupt stops all workers, and their counts are complete.
        r = run(read_verify(path, *workers.args), objects=objects, damage=damage,
                stop=lambda server: server.count["GET"] > 60)
        assert r.code == 20 and "detected 30 corrupt object(s)" in r.output, r.output
        assert "run also failed: run cancelled" in r.output and r.index()["corrupt_count"] == 30, r.output
        # Nor does a file that the controller cannot create.
        directory = work.with_name(work.name + "-blocked")
        few = dict(list(objects.items())[:12])

        def block(number, path, data, meta):
            if number == 1:
                (step,) = (directory / "log").glob("*-verify")
                (step / "verified.node-002.csv").touch()
                time.sleep(0.1)
            return data, {}
        path = inventory(work, few, "few")
        r = run(read_verify(path, *workers.args), directory=directory, objects=few, damage=block)
        assert r.code == 20 and "detected 12 corrupt object(s)" in r.output, r.output

        def full(number, path, data, meta):
            time.sleep(1)
            return data, {}
        # It may not even be able to store what the workers send.
        r = run(read_verify(path, *workers.args), objects=few, damage=full,
                stop=lambda server: server.count["GET"] >= 1,
                act=lambda process: resource.prlimit(process.pid, resource.RLIMIT_FSIZE, (0, 0)))
        assert r.code == 20 and "detected 12 corrupt object(s)" in r.output, r.output


@case
def a_nic_set_proves_the_same(run, work):
    objects = stored(40)
    path = inventory(work, objects)

    def damage(_, path, data, meta):
        return [None, (data[1:], meta), "broken", (data, {})][int(path[-3:]) % 4]
    found = []
    for route in ([], ["--storage-net-interfaces=lo"]):
        r = run(read(path, *route), objects=objects, damage=damage)
        assert r.code == 0 and r.custody()["failed"] == 30 and r.total("CountCorrupt") == 20, r.output
        assert r.performance("read_verify")[0] == 30
        out = path.with_name(path.name + ".out.csv")
        found.append((committed(out, "read"), sorted(
            [value for name, value in row.items() if name not in ("timestamp", "request_id")]
            for row in r.table("integrity.failures.csv", FAILURES))))
        discard(out)
        assert bool(route) == any(r.steps[0].glob("nic.paths*.csv"))
    assert found[0] == found[1] and len(found[0][0]) == 10, found
    lo = ["--interfaces", "lo"]
    r = run(write_verify(40, "--cleanup", *lo), versioned=True)
    assert r.code == 0 and r.count == {"PUT": 40, "GET": 40, "DELETE": 40} and not r.objects, r.output
    assert counts(r.index()) == [40, 40, 40, 0, 0]
    assert r.performance("write_prehash", 0) == r.performance("read_verify", 1) == (40, 40 * 10240)
    with fleet(work) as workers:
        r = run(write_verify(41, "--cleanup", *lo, *workers.args), versioned=True,
                damage=lambda n, path, data, meta: (data, {}) if n <= 5 else None)
        assert r.code == 20 and r.count["DELETE"] == 36 and len(r.objects) == 5, r.output
        assert counts(r.index()) == [41, 41, 36, 5, 5]


def main(cases, prepare=lambda options, root: None, launch=Run):
    parser = argparse.ArgumentParser(description=sys.modules["__main__"].__doc__.splitlines()[0])
    parser.add_argument("binary", type=lambda p: str(Path(p).resolve()))
    parser.add_argument("cases", nargs="*", help=", ".join(cases))
    parser.add_argument("--jobs", type=int, default=8)
    options = parser.parse_args()
    names = options.cases or list(cases)
    failed = 0
    with tempfile.TemporaryDirectory(prefix="spt-integrity-") as root:
        prepare(options, Path(root))

        def execute(name):
            runs, started = [], time.monotonic()

            def run(args, directory=None, **settings):
                work = directory or Path(root) / name / str(len(runs))
                work.mkdir(parents=True, exist_ok=directory is not None)
                runs.append(work)
                return launch(options, work, args, **settings)
            try:
                cases[name](run, Path(root) / f"{name}-files")
                return None, len(runs), time.monotonic() - started
            except Exception:
                return traceback.format_exc(), len(runs), time.monotonic() - started
        with concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
            for name, (error, runs, seconds) in zip(names, pool.map(execute, names)):
                print(f"{name}: {'FAILED' if error else 'ok'}, {runs} runs, {seconds:.1f} s", flush=True)
                if error:
                    failed += 1
                    print(error)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main(CASES)
