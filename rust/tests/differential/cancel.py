"""Exercise the same multipart submission, ETag stop and restart on both workers."""

import argparse
import http.client
import json
import os
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

import run


def request(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path, body, headers or {})
        r = conn.getresponse()
        raw = r.read()
        return r.status, r.getheader("ETag"), raw
    finally:
        conn.close()


def wait(port, state, timeout=15):
    until = time.monotonic() + timeout
    last = None
    while time.monotonic() < until:
        try:
            code, _, body = request(port, "GET", "/status")
            if code == 200:
                last = json.loads(body)["state"]
                if last == state:
                    return
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(0.05)
    raise RuntimeError(f"expected {state}, last status {last}")


def submit(port, step, count):
    overlay = {
        "load": {"step": {"id": step}, "op": {"limit": {"count": count, "rate": 100}}},
        "storage": {"driver": {"type": "dummy-mock", "limit": {"concurrency": 4}}},
    }
    scenario = "Load.config(" + json.dumps(overlay) + ").run();"
    boundary = secrets.token_hex(16)
    body = (
        f'--{boundary}\r\nContent-Disposition: form-data; name="scenario"; filename="scenario.js"\r\n'
        f"Content-Type: application/javascript\r\n\r\n{scenario}\r\n--{boundary}--\r\n"
    )
    code, tag, _ = request(
        port,
        "POST",
        "/run",
        body,
        {"Content-Type": "multipart/form-data; boundary=" + boundary},
    )
    assert code == 202 and tag, (code, tag)
    return tag


def probe(port):
    wait(port, "IDLE", 40)
    tag = submit(port, "diff-stop", 100000)
    wait(port, "RUNNING")
    deadline = time.monotonic() + 15
    while True:
        status, _, raw = request(port, "GET", "/metrics/json")
        if status == 200 and any(
            row["operations"]["success_count"] > 0 for row in json.loads(raw)
        ):
            break
        if time.monotonic() > deadline:
            raise RuntimeError("no live operations")
        time.sleep(0.1)
    assert request(port, "DELETE", "/run", headers={"If-Match": "1"})[0] == 404
    start = time.monotonic()
    assert request(port, "DELETE", "/run", headers={"If-Match": tag})[0] == 200
    wait(port, "STOPPED")
    elapsed = time.monotonic() - start
    assert submit(port, "diff-restart", 12) != tag
    wait(port, "COMPLETED")
    return elapsed


def check(binary):
    name = "spt-m1-cancel-" + secrets.token_hex(6)
    try:
        run.docker(
            "run",
            "-d",
            "--name",
            name,
            "-p",
            "127.0.0.1::9999",
            "-e",
            "SPT_LOG_DIR=/tmp/out",
            "-e",
            "SPT_JAVA_OPTS=-Xms64m -Xmx512m -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2",
            run.IMAGE,
            "--run-node=true",
            "--run-port=9999",
        )
        addr = run.docker("port", name, "9999/tcp").stdout.strip().decode()
        assert addr.startswith("127.0.0.1:")
        print("Java stop seconds", probe(int(addr.split(":")[-1])), flush=True)
    finally:
        run.docker("rm", "-f", name, check=False)
    with (
        tempfile.TemporaryDirectory() as home,
        subprocess.Popen(
            [binary, "node", "--api-port", "0", "--log-dir", home],
            stderr=subprocess.PIPE,
            env={"PATH": os.defpath},
            text=True,
            cwd=home,
        ) as worker,
    ):
        try:
            addr = worker.stderr.readline().strip()
            assert addr.startswith("SPT node listening on 127.0.0.1:")
            print("Native stop seconds", probe(int(addr.rsplit(":", 1)[1])))
            for step, count in [("diff-stop", None), ("diff-restart", 12)]:
                data = json.loads(
                    (Path(home) / "log" / step / "custody.json").read_text()
                )
                assert (
                    data["terminally_reconciled"]
                    and data["selected"] == data["accepted"] > 0
                )
                if count is not None:
                    assert data["selected"] == count
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                worker.kill()
                raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    check(parser.parse_args().binary.resolve(strict=True))
