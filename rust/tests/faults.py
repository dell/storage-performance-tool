"""Loopback S3 fault cases without credentials or external storage."""

import argparse
import csv
import json
import os
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class Storage(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True  # A reply is more than one write.

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            # A lane can close an idle socket after its final response.
            pass

    def log_message(self, *args):
        pass

    def reply(self, status, data=b""):
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_HEAD(self):
        if self.server.mode in ("created-elsewhere", "still-missing"):
            self.server.checks += 1
            if self.server.checks == 1 or self.server.mode == "still-missing":
                self.reply(404)
                return
        self.reply(200)

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/fixture" and self.server.mode in (
            "created-elsewhere", "still-missing"
        ):
            self.server.provisions += 1
            self.reply(409)
            return
        if self.server.idle:
            self.connection.settimeout(0.2)
        if self.server.slow:
            time.sleep(0.15)
        self.server.puts += 1
        if self.server.puts in self.server.fail:
            if self.server.mode == "timeout":
                # Wait for the client to time out and retire this connection.
                self.connection.settimeout(10)
                self.close_connection = True
                self.connection.recv(1)
                return
            status = (
                403
                if self.server.mode == "forbidden" and self.server.puts == 1
                else 503
            )
            self.reply(status, b"private-response returned HTTP 401")
        else:
            self.server.objects[self.path] = data
            self.reply(200)

    def do_GET(self):
        self.server.gets += 1
        if self.server.mode == "bytes":
            # Declared size is 1 KiB. Neither a 503 nor its payload counts.
            if self.server.gets == 2:
                self.reply(503, b"x" * 4096)
            else:
                self.reply(200, b"x" * (256 if self.server.gets == 1 else 512))
            return
        self.reply(200, self.server.objects[self.path])

    def do_DELETE(self):
        self.server.deletes += 1
        del self.server.objects[self.path]
        self.reply(204)


def check_paths(directory, counts):
    with (directory / "nic.paths.csv").open(newline="") as f:
        rows = list(csv.DictReader(f))
    assert [r["row"] for r in rows] == ["path", "nic", "none", "end"]
    assert all(len(row) == 32 and row["schema_version"] == "2" for row in rows)
    path, nic, none, end = rows
    assert path["interface"] == nic["interface"] == "lo"
    assert path["ipv4"] == path["endpoint_ip"] == "127.0.0.1"
    assert path["permit_share"] == "1"
    assert end["complete"] == ("true" if counts else "false")
    assert not end["missing_contexts"]
    assert all(not row["rdma_succeeded"] and not row["pool_hits"] for row in rows)
    assert nic["attempts"] == none["attempts"] == "0"
    for key in ("attempts", "succeeded", "failed", "interrupted", "unresolved", "bytes"):
        assert end[key] == path[key]
    if counts:
        assert int(end["attempts"]) == counts["selected"]
        assert int(end["succeeded"]) == counts["accepted"]
        for key in ("failed", "unresolved"):
            assert int(end[key]) == counts[key]
        assert int(end["interrupted"]) == counts["unattempted"]
    else:
        assert end["attempts"] == "0"


def check(binary, mode, work, bound):
    with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as server:
        server.puts = server.gets = server.deletes = 0
        server.objects = {}
        server.checks = server.provisions = 0
        server.mode = mode
        server.slow = mode == "slow"
        server.idle = mode == "idle"
        server.fail = {
            "all": set(range(1, 6)),
            "forbidden": {1, 2},
            "at-limit": {2},
            "limit": {2, 3},
            "created-elsewhere": set(),
            "still-missing": set(),
            "idle": set(),
            "slow": set(),
        }.get(mode, {2})
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            args = ["write", "-n", "5"]
            if mode == "partial":
                args = [
                    "read",
                    "--seed-objects",
                    "5",
                    "-n",
                    "8",
                    "--cleanup",
                    "--read-phase-pause-seconds",
                    "1",
                ]
            elif mode == "bytes":
                inventory = work / "items.csv"
                # No more requests go to the object that has failed.
                inventory.write_text("/fixture/a,0,1024,0/0\n/fixture/b,0,1024,0/0\n")
                args = [
                    "read",
                    "--items-file",
                    inventory,
                    "-n",
                    "10",
                    "--engine-override",
                    "load.step.limit.size=1KiB",
                    "--engine-override",
                    "load.op.limit.rate=4",
                ]
            elif mode in ("at-limit", "limit"):
                args += ["--engine-override", "load.op.limit.fail.count=1"]
            elif mode == "slow":
                args += ["--engine-override", "load.op.wait.limit=0"]
            elif mode == "idle":
                args += ["--engine-override", "load.op.limit.rate=2"]
            elif mode == "timeout":
                args += ["--engine-override", "storage.net.timeoutMilliSec=500"]
            if bound:
                args += ["--interfaces", "lo"]
            result = subprocess.run(
                [
                    binary,
                    "run",
                    *args,
                    "-t",
                    "1",
                    "-o",
                    "1KiB",
                    "--headless",
                    "-b",
                    "fixture",
                    "-e",
                    f"http://127.0.0.1:{server.server_port}",
                    "--log-dir",
                    work,
                ],
                check=False,
                cwd=work,
                env={
                    "HOME": str(work),
                    "PATH": os.defpath,
                    "S3_ACCESS_KEY": "fixture",
                    "S3_SECRET_KEY": "unpublished-test-key",
                },
                timeout=20,
                capture_output=True,
            )
        finally:
            server.shutdown()
            thread.join()
        actual = (
            result.returncode,
            server.puts,
            server.gets,
            server.deletes,
            len(server.objects),
        )
        print(mode, actual, flush=True)
        assert (
            actual
            == {
                "all": (1, 5, 0, 0, 0),
                "bytes": (0, 0, server.gets, 0, 0),
                "forbidden": (0, 5, 0, 0, 3),
                "timeout": (0, 5, 0, 0, 4),
                "at-limit": (0, 5, 0, 0, 4),
                "limit": (0, 3, 0, 0, 1),
                "partial": (0, 5, 8, 4, 0),
                "created-elsewhere": (0, 5, 0, 0, 5),
                "still-missing": (1, 0, 0, 0, 0),
                "idle": (0, 5, 0, 0, 5),
                "slow": (0, 5, 0, 0, 5),
            }[mode]
        )
        files = sorted(work.glob("log/*/custody.json"))
        if not bound:
            assert not list(work.glob("log/*/nic.paths.csv"))
        if mode in ("created-elsewhere", "still-missing"):
            assert (server.checks, server.provisions) == (2, 1)
            if mode == "still-missing":
                assert not files
                if bound:
                    check_paths(next(work.glob("log/*/errors.log")).parent, None)
                return
        assert len(files) == (3 if mode == "partial" else 1)
        failures = 0
        reason = {"forbidden": "HTTP 403", "timeout": "transport failure"}.get(
            mode, "HTTP 503"
        )
        for path in files:
            counts = json.loads(path.read_text())
            if bound:
                check_paths(path.parent, counts)
            assert counts["terminally_reconciled"]
            assert counts["selected"] == counts["accepted"] + counts["failed"]
            if mode == "bytes":
                assert counts["stop"] == "ByteLimit"
                # Only the fourth request can cross 1 KiB. A delayed
                # control sweep can allow additional requests to finish.
                assert 4 <= server.gets < 10
                accepted = server.gets - 1
                assert counts["accepted"] == accepted
                with path.with_name("metrics.total.csv").open(newline="") as stream:
                    total = next(csv.DictReader(stream))
                assert int(total["CountSucc"]) == accepted
                assert int(total["CountFail"]) == 1
                assert int(total["Size"]) == 256 + 512 * (accepted - 1)
            failed = counts["failed"]
            if mode in ("at-limit", "limit"):
                assert counts["stop"] == (
                    "FailureLimit" if mode == "limit" else "Exhausted"
                )
            failures += failed
            errors = path.with_name("errors.log").read_text()
            if failed:
                assert (
                    errors.splitlines()[0]
                    == f"{failed} storage operations failed. First error: {reason}"
                )
            else:
                assert not errors
            output = result.stdout + result.stderr + errors.encode()
            for marker in (b"private-response", b"unpublished-test-key", b"/fixture/"):
                assert marker not in output
        assert failures == len(server.fail)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    modes = ["partial", "all", "at-limit", "limit", "idle", "slow", "forbidden", "timeout"]
    modes += ["created-elsewhere", "still-missing", "bytes"]
    parser.add_argument("--case", choices=modes)
    parser.add_argument("--bound", action="store_true", help="Use the Linux loopback NIC Set")
    options = parser.parse_args()
    for mode in [options.case] if options.case else modes:
        with tempfile.TemporaryDirectory(prefix="spt-m1-fault-") as tmp:
            check(options.binary.resolve(), mode, Path(tmp), options.bound)
