"""Exercise a real native node on loopback, including cancellation and memory."""

import argparse
import csv
import http.client
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def memory(pid):
    status = Path(f"/proc/{pid}/status")
    if not status.is_file():
        return None
    return int(
        next(
            line.split()[1]
            for line in status.read_text().splitlines()
            if line.startswith("RssAnon:")
        )
    )


def exercise(node, home, seconds, fleet=False, preflight=False):
    token = secrets.token_hex(32)
    env = {
        "PATH": os.environ["PATH"],
        "SPT_API_TOKEN": token,
        "S3_SECRET_KEY": "private-marker",
    }
    args = [node, "node", "--api-port", "0", "--log-dir", home]
    if fleet:
        args.extend(["--test-hosts", "test-worker" if preflight else "localhost"])
    if preflight:
        # Never use the real SSH client. A valid control confirms the stub runs.
        ssh = home / "ssh"
        ssh.write_text('#!/bin/sh\necho contacted > "${0%/*}/contacted"\nexit 1\n')
        ssh.chmod(0o700)
        env["HOME"] = env["PATH"] = str(home)
    with subprocess.Popen(
        args,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=home,
    ) as worker:
        try:
            addr = worker.stderr.readline().strip()
            assert addr.startswith("SPT node listening on 127.0.0.1:")
            port = int(addr.rsplit(":", 1)[1])

            def request(path, method="GET", data=None, headers=None, expected=200):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=4)
                try:
                    auth = {
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json",
                    }
                    conn.request(
                        method,
                        path,
                        None if data is None else json.dumps(data),
                        auth | (headers or {}),
                    )
                    response = conn.getresponse()
                    raw = response.read()
                    assert response.status == expected, (path, response.status)
                    assert b"private-marker" not in raw and token.encode() not in raw
                    if response.getheader("ETag"):
                        return response.getheader("ETag")
                    return (
                        json.loads(raw)
                        if raw
                        and response.getheader("Content-Type", "").startswith(
                            "application/json"
                        )
                        else raw
                    )
                finally:
                    conn.close()

            def check_status(state):
                report = subprocess.run(
                    [node, "status", "--api-port", str(port), "--use-api-token"],
                    cwd=home,
                    env={**env, "HOME": str(home), "USERPROFILE": str(home)},
                    capture_output=True,
                    check=True,
                    encoding="utf-8",
                    timeout=8,
                )
                assert not report.stderr
                assert (
                    token not in report.stdout and "private-marker" not in report.stdout
                )
                assert "[worker] 127.0.0.1: READY" in report.stdout
                assert f"run: state={state}" in report.stdout
                assert (
                    "metrics: state=" in report.stdout and "warn:" not in report.stdout
                )

            def wait_for(state, timeout=4):
                until = time.monotonic() + timeout
                while time.monotonic() < until:
                    status = request("/status")["state"]
                    if status == state:
                        return
                    assert status == "RUNNING", status
                    time.sleep(0.02)
                raise AssertionError(state)

            def launch(name, count, lanes=4):
                cfg = {
                    "load": {"step": {"id": name}, "op": {"limit": {"count": count}}},
                    "storage": {"driver": {"limit": {"concurrency": lanes}}},
                }
                return request(
                    "/run",
                    "POST",
                    {"config": cfg, "scenario": "Load.run();"},
                    expected=202,
                )

            def evidence(name, count=None):
                folder = home / "log" / name
                data = json.loads((folder / "custody.json").read_bytes())
                assert (
                    data["terminally_reconciled"]
                    and data["selected"] == data["accepted"] > 0
                )
                if count is not None:
                    assert data["accepted"] == count
                metrics = request("/metrics/json")[0]
                assert metrics["terminal"] and metrics["step_id"] == name
                assert metrics["operations"]["success_count"] == data["selected"]
                assert metrics["timing"]["duration"]["count"] == data["selected"]
                assert metrics["timing"]["latency"]["count"] == data["selected"]
                if fleet:
                    receipt = request(f"/logs/{name}/custody.node-000.json")
                    assert receipt["accepted"] == data["accepted"]
                    for path in ["/metrics/fleet/json", "/metrics/cluster/json"]:
                        aggregate = request(path)[0]
                        assert aggregate["scope"] == "fleet"
                        assert aggregate["role"] == "aggregate"
                        assert aggregate["terminal"] and not aggregate["partial"]
                        assert aggregate["operations"] == metrics["operations"]
                        assert aggregate["run_id"] == metrics["run_id"]
                        assert aggregate["step_id"] == name
                for artifact in ["engine.build.json", "custody.json"]:
                    assert request(f"/logs/{name}/{artifact}") == json.loads(
                        (folder / artifact).read_bytes()
                    )
                with (folder / "metrics.total.csv").open() as handle:
                    assert (
                        int(next(csv.DictReader(handle))["CountSucc"])
                        == data["accepted"]
                    )

            def together():
                """Several steps of one script, which are all seen."""
                source = """
                    const step = id => Load.config({load: {step: {id}}});
                    const one = step("beside-1").start();
                    step("beside-2").config({load: {op: {limit: {count: 9}}}}).run();
                    step("beside-3").start().await();"""
                tag = request("/run", "POST", {"scenario": source}, expected=202)
                until = time.monotonic() + 30
                while {row.get("step_id") for row in request("/metrics/json")} != {"beside-1", "beside-3"}:
                    assert request("/status")["state"] == "RUNNING" and time.monotonic() < until
                    time.sleep(0.02)
                request("/run", "DELETE", headers={"If-Match": tag})
                wait_for("STOPPED", 15)
                for name, stop in (("beside-1", "Cancelled"), ("beside-2", "Exhausted"), ("beside-3", "Cancelled")):
                    data = json.loads((home / "log" / name / "custody.json").read_bytes())
                    assert data["stop"] == stop and data["terminally_reconciled"], (name, data)
                # A request can have only so many.
                source = 'for (const id of "abcde") Load.config({load: {step: {id: "many-" + id}}}).start();'
                request("/run", "POST", {"scenario": source}, expected=202)
                wait_for("FAILED", 60)
                assert not (home / "log" / "many-e").exists() and (home / "log" / "many-d" / "custody.json").exists()

            request(
                "/status", headers={"Authorization": "Bearer invalid"}, expected=401
            )
            wait_for("IDLE")
            if preflight:
                for payload in [
                    {"scenario": "Load.("},
                    {"scenario": "Load.run();", "config": {
                        "storage": {"driver": {"limit": {"concurrency": 0}}}
                    }},
                ]:
                    request("/run", "POST", payload, expected=202)
                    wait_for("FAILED")
                    assert not (home / "contacted").exists()
                request("/run", "POST", {"scenario": "Load.run();"}, expected=202)
                wait_for("FAILED", timeout=15)
                assert (home / "contacted").exists()
                request("/shutdown", "POST", expected=202)
                assert worker.wait(timeout=5) == 0
                return
            check_status("IDLE")
            idle = memory(worker.pid)
            if idle is not None:
                print("Idle anonymous KiB", idle, flush=True)
                assert idle < 50 * 1024
            for payload in [
                {"args": ["--item-input-file=/etc/hosts", "--load-op-limit-count=1"]},
                {"args": ["--item-output-file=unexpected", "--load-op-limit-count=1"]},
                {"scenario": 'spt.exec(["echo","forbidden"]);'},
                {
                    "scenario": 'Load.config({"storage-driver-type":"s3","load-op-limit-count":1}).run();'
                },
                {
                    "scenario": 'Load.config({"load-step-id":"../outside","load-op-limit-count":1}).run();'
                },
            ]:
                request("/run", "POST", payload, expected=202)
                wait_for("FAILED")
            assert not (home / "unexpected").exists()
            assert not (home / "outside").exists()
            request("/metrics/fleet/json", expected=404)
            if fleet:
                tag = launch("fleet-stop", 10**12)
                until = time.monotonic() + 15
                while time.monotonic() < until:
                    row = request("/metrics/json")[0]
                    if row.get("step_id") == "fleet-stop" and row["operations"]["success_count"]:
                        break
                    time.sleep(0.05)
                else:
                    raise AssertionError("no live worker sample")
                sample = request("/metrics/fleet/json")[0]
                assert "terminal" not in sample and not sample["partial"]
                assert request("/metrics/json?verbose=1")[0]["diag_distributed_contexts"] == 1
                request("/run", "DELETE", headers={"If-Match": tag})
                wait_for("STOPPED", 15)
                evidence("fleet-stop")
                launch("fleet-restart", 17)
                wait_for("COMPLETED", 15)
                evidence("fleet-restart", 17)
                together()
                request("/shutdown", "POST", expected=202)
                assert worker.wait(timeout=5) == 0
                assert "private-marker" not in worker.stderr.read()
                print("Worker progress, cancellation, restart and fleet evidence passed")
                return
            loaded = []
            for i, lanes in enumerate([1, 4, 64]):
                name = f"stop-{lanes}"
                tag = launch(name, 10**12, lanes)
                wait_for("RUNNING")
                request("/run", "DELETE", headers={"If-Match": "5"}, expected=404)
                limit = time.monotonic() + (seconds if i == 2 else 1)
                last = 0
                while time.monotonic() < limit:
                    time.sleep(0.3)
                    row = request("/metrics/json")[0]
                    measured = row["operations"]["success_count"]
                    assert measured >= last
                    last = measured
                    if i == 2 and idle is not None:
                        loaded.append(memory(worker.pid))
                assert last > 0
                check_status("RUNNING")
                start = time.monotonic()
                request("/run", "DELETE", headers={"If-Match": tag})
                wait_for("STOPPED")
                print(
                    "Lanes",
                    lanes,
                    "cancel ms",
                    round((time.monotonic() - start) * 1000),
                    flush=True,
                )
                evidence(name)
                launch(f"restart-{lanes}", 1001, lanes)
                wait_for("COMPLETED")
                check_status("COMPLETED")
                evidence(f"restart-{lanes}", 1001)
            if loaded:
                half = len(loaded) // 2
                print(
                    "Loaded anonymous KiB first, peak, final",
                    loaded[0],
                    max(loaded),
                    loaded[-1],
                )
                assert max(loaded[half:]) - max(loaded[:half]) < 8 * 1024
            together()
            request("/shutdown", "POST", expected=202)
            assert worker.wait(timeout=5) == 0
            assert "private-marker" not in worker.stderr.read()
        finally:
            if worker.poll() is None:
                worker.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("node", type=Path)
    parser.add_argument("--seconds", type=int, default=10)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as root:
        exercise(args.node.resolve(), Path(root), args.seconds)
    if sys.platform == "linux":
        with tempfile.TemporaryDirectory() as root:
            exercise(args.node.resolve(), Path(root), 0, fleet=True, preflight=True)
        with tempfile.TemporaryDirectory() as root:
            home = Path(root)
            node = args.node.resolve()
            exercise(node, home, args.seconds, fleet=True)
            result = subprocess.run(
                [
                    node, "engine", "--test-hosts", "localhost", "--log-dir", home,
                    "--storage-driver-type=dummy-mock", "--load-step-id=trusted",
                    "--load-op-limit-count=11",
                ],
                cwd=home,
                env={"PATH": os.environ["PATH"], "HOME": root, "HOSTS": "invalid,,"},
                check=True,
                capture_output=True,
                timeout=20,
            )
            trusted = home / "log" / "trusted"
            assert not result.stdout
            assert json.loads((trusted / "custody.node-000.json").read_bytes())["accepted"] == 11
