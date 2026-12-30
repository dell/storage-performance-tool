"""Whole-object integrity runs of the unmodified binary.

A loopback S3 server keeps versions and metadata, and can damage what it
returns. Every case checks the evidence against what the server really holds.
"""

import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

SECRET = "unpublished-test-key"
META = "x-amz-meta-spt-integrity-"
MANIFEST = ["bucket", "key", "size", "version_id"]
FAILURES = ("timestamp,node,step,driver,key,requested_version_id,returned_version_id,request_id,reason,algorithm,"
            "expected_digest,actual_digest,expected_size,actual_size,first_mismatch_offset,attempt").split(",")
PERFORMANCE = ("node,step,driver,phase,algorithm,objects,bytes,hash_worker_seconds,mean_worker_hash_mib_per_second,"
               "time_to_first_request_seconds,additional_payload_passes").split(",")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def describe(data, **changes):
    """The metadata of a stored object, with some values replaced."""
    values = {"version": "1", "algorithm": "sha256", "digest": sha(data), "size": str(len(data))} | changes
    return {META + key: value for key, value in values.items() if value is not None}


class Storage(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except (ConnectionResetError, BrokenPipeError):
            pass

    def log_message(self, *args):
        pass

    def reply(self, status, data=b"", headers=(), length=None):
        with self.server.lock:
            self.server.requests += 1
            number = self.server.requests
        self.send_response(status)
        self.send_header("x-amz-request-id", f"request-{number}")
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data) if length is None else length))
        self.end_headers()
        self.wfile.write(data)

    def target(self):
        url = urlsplit(self.path)
        return unquote(url.path), parse_qs(url.query, keep_blank_values=True).get("versionId", [""])[0]

    def do_HEAD(self):
        self.reply(200)

    def do_PUT(self):
        path, _ = self.target()
        data = self.rfile.read(int(self.headers["Content-Length"]))
        signed = self.headers["Authorization"].split("SignedHeaders=")[1].split(",")[0].split(";")
        meta = {k.lower(): v for k, v in self.headers.items() if k.lower().startswith("x-amz-meta-")}
        assert set(meta) <= set(signed), signed
        server = self.server
        with server.lock:
            server.count["PUT"] += 1
            if server.mode == "refuse-some" and server.count["PUT"] % 3 == 0:
                status = 503
            else:
                status = 200
                versions = server.objects.setdefault(path, [])
                version = f"v{server.count['PUT']}/+=" if server.versioned else ""
                versions.append((version, data, meta))
        if server.mode == "slow":
            time.sleep(0.02)
        self.reply(status, headers=[("x-amz-version-id", version)] if status == 200 and version else ())

    def do_GET(self):
        path, version = self.target()
        server = self.server
        with server.lock:
            server.count["GET"] += 1
            number = server.count["GET"]
            found = [v for v in server.objects.get(path, []) if not version or v[0] == version]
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
        self.reply(200, data, [*meta.items(), *([("x-amz-version-id", returned)] if returned else [])])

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
    failure = None

    def __init__(self, objects, mode, versioned, damage):
        super().__init__(("127.0.0.1", 0), Storage)
        self.lock = threading.Lock()
        self.count, self.requests = Counter(), 0
        self.objects, self.mode, self.versioned, self.damage = objects, mode, versioned, damage

    def handle_error(self, request, client_address):
        self.failure = self.failure or traceback.format_exc()


class Run:
    """One spt process, the objects it left and its files."""

    def __init__(self, options, work, args, objects=None, mode="", versioned=False, damage=None, stop=None,
                 env=None):
        self.work = work
        with Server(dict(objects or {}), mode, versioned, damage) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            port = server.server_port
            if args[0] == "engine":
                command = [*args, f"--log-dir={work}", "--storage-driver-type=s3",
                           "--storage-net-node-addrs=127.0.0.1", f"--storage-net-node-port={port}",
                           "--storage-auth-uid=fixture", f"--storage-auth-secret={SECRET}",
                           "--storage-auth-version=4"]
            else:
                command = ["run", *args, "--headless", "-b", "fixture", "-e", f"http://127.0.0.1:{port}",
                           "--log-dir", str(work)]
            started = time.monotonic()
            process = subprocess.Popen(
                [options.binary, *command], cwd=work, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                env={"HOME": str(work), "PATH": os.defpath, "S3_ACCESS_KEY": "fixture",
                     "S3_SECRET_KEY": SECRET, "HOSTNAME": "fixture-node", **(env or {})})
            try:
                if stop:
                    while not stop(server):
                        assert process.poll() is None, process.stdout.read()
                        assert time.monotonic() - started < 30, "never reached the stop condition"
                        time.sleep(0.01)
                    process.send_signal(signal.SIGINT)
                self.output = process.communicate(timeout=60)[0].decode()
            finally:
                process.kill()
                server.shutdown()
                thread.join()
            server.server_close()
            assert server.failure is None, server.failure
            self.count, self.objects = server.count, server.objects
        self.code = process.returncode
        assert SECRET not in self.output
        self.steps = [p.parent for p in sorted(work.glob("log/*/errors.log"), key=lambda p: p.stat().st_ctime_ns)]
        for step in self.steps:
            for path in step.iterdir():
                assert SECRET not in path.read_text(), path
            assert not list(step.glob(".spt-*")), "staged files were left behind"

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

    def performance(self, phase, step=-1):
        (row,) = self.table("integrity.performance.csv", PERFORMANCE, step)
        assert (row["phase"], row["algorithm"], row["additional_payload_passes"]) == (phase, "sha256", "0")
        assert (row["node"], row["driver"]) == ("fixture-node", "s3")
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
        path.unlink(), path.with_name(work.name + ".complete.json").unlink()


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
        assert (row["node"], row["step"], row["driver"], row["attempt"]) == ("fixture-node", "read", "s3", "1")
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
    path.unlink(), path.with_name(work.name + ".complete.json").unlink()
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


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("binary", type=lambda p: str(Path(p).resolve()))
    parser.add_argument("cases", nargs="*", help=", ".join(CASES))
    parser.add_argument("--jobs", type=int, default=8)
    options = parser.parse_args()
    names = options.cases or list(CASES)
    failed = 0
    with tempfile.TemporaryDirectory(prefix="spt-integrity-") as root:
        def execute(name):
            runs, started = [], time.monotonic()

            def run(args, **settings):
                work = Path(root) / name / str(len(runs))
                work.mkdir(parents=True)
                runs.append(work)
                return Run(options, work, args, **settings)
            try:
                CASES[name](run, Path(root) / f"{name}-files")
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
    main()
