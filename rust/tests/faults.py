"""Loopback S3 fault cases without credentials or external storage."""

import argparse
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
        self.reply(200)

    def do_PUT(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.server.idle:
            self.connection.settimeout(0.2)
        if self.server.slow:
            time.sleep(0.15)
        self.server.puts += 1
        if self.server.puts in self.server.fail:
            self.reply(503)
        else:
            self.server.objects[self.path] = data
            self.reply(200)

    def do_GET(self):
        self.server.gets += 1
        self.reply(200, self.server.objects[self.path])

    def do_DELETE(self):
        self.server.deletes += 1
        del self.server.objects[self.path]
        self.reply(204)


def check(binary, mode, work):
    with ThreadingHTTPServer(("127.0.0.1", 0), Storage) as server:
        server.puts = server.gets = server.deletes = 0
        server.objects = {}
        server.slow = mode == "slow"
        server.idle = mode == "idle"
        server.fail = {"all": set(range(1, 6)), "idle": set(), "slow": set()}.get(
            mode, {2}
        )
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
            elif mode == "limit":
                args += ["--engine-override", "load.op.limit.fail.count=1"]
            elif mode == "slow":
                args += ["--engine-override", "load.op.wait.limit=0"]
            elif mode == "idle":
                args += ["--engine-override", "load.op.limit.rate=2"]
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
                "limit": (0, 2, 0, 0, 1),
                "partial": (0, 5, 8, 4, 0),
                "idle": (0, 5, 0, 0, 5),
                "slow": (0, 5, 0, 0, 5),
            }[mode]
        )
        files = sorted(work.glob("log/*/custody.json"))
        assert len(files) == (3 if mode == "partial" else 1)
        for path in files:
            counts = json.loads(path.read_text())
            assert counts["terminally_reconciled"]
            assert counts["selected"] == counts["accepted"] + counts["failed"]
        if server.fail:
            assert "503" in files[0].with_name("errors.log").read_text()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--case", choices=["partial", "all", "limit", "idle", "slow"])
    options = parser.parse_args()
    for mode in (
        [options.case] if options.case else ["partial", "all", "limit", "idle", "slow"]
    ):
        with tempfile.TemporaryDirectory(prefix="spt-m1-fault-") as tmp:
            check(options.binary.resolve(), mode, Path(tmp))
