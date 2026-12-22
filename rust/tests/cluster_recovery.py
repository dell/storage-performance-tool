"""Exercise interrupted staging and three-worker recovery with disposable loopback SSH.

Run on Linux with a clean native build, OpenSSH client and server, and pidfds.
No user SSH config, credentials, external storage or system services are used.
"""

import argparse
import hashlib
import http.client
import json
import os
import secrets
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


def wait(check, description, timeout=25):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        result = check()
        if result:
            return result
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for {description}")


@contextmanager
def child(args, home, env, **options):
    with subprocess.Popen(args, cwd=home, env=env, **options) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise


@contextmanager
def loopback(home, env):
    for name in ("server", "client"):
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "fixture", "-f", name],
            check=True, cwd=home, env=env, timeout=10,
        )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = home / "sshd"
    config.write_text(f"""ListenAddress 127.0.0.1
Port {port}
PidFile {home}/sshd.pid
HostKey {home}/server
AuthorizedKeysFile {home}/client.pub
StrictModes no
AuthenticationMethods publickey
PasswordAuthentication no
KbdInteractiveAuthentication no
UsePAM no
PermitUserRC no
AllowTcpForwarding local
PermitOpen 127.0.0.1:*
AllowAgentForwarding no
AllowStreamLocalForwarding no
SetEnv PATH={home}/bin:/usr/bin:/bin HOME={home}
Subsystem sftp internal-sftp
""")
    host_key = (home / "server.pub").read_text()
    (home / "known").write_text(f"[127.0.0.1]:{port} {host_key}")
    (home / "config").write_text(f"""Host *
 HostName 127.0.0.1
 Port {port}
 IdentityFile {home}/client
 IdentitiesOnly yes
 IdentityAgent none
 StrictHostKeyChecking yes
 UserKnownHostsFile {home}/known
 GlobalKnownHostsFile /dev/null
""")
    with child(["/usr/sbin/sshd", "-D", "-f", config], home, env) as server:
        wait((home / "sshd.pid").exists, "loopback sshd", 5)
        assert server.poll() is None
        yield server


def descendants(pid):
    children = set()
    for path in Path(f"/proc/{pid}/task").glob("*/children"):
        try:
            children.update(map(int, path.read_text().split()))
        except (ProcessLookupError, FileNotFoundError):
            pass
    for child_pid in children:
        yield child_pid
        yield from descendants(child_pid)


def matches(pid, executable, argument):
    path = Path(f"/proc/{pid}")
    try:
        return (path / "exe").samefile(executable) and argument in (
            path / "cmdline"
        ).read_bytes().split(b"\0")
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return False


def workers(parent, binary):
    return [
        pid for pid in descendants(parent.pid)
        if matches(pid, binary, b"--worker-session")
    ]


@contextmanager
def running_children(node, server, binary, step):
    """Pin identities before a fault. Never signal a process found by name."""
    local = workers(node, binary)
    remote = workers(server, binary)
    assert len(local) == 1 and len(remote) == 2
    forwards = [
        pid for pid in descendants(node.pid)
        if matches(pid, "/usr/bin/ssh", b"-W")
    ]
    assert len(forwards) == 2
    handles = {}
    try:
        for pid in local + remote + forwards:
            handles[pid] = os.pidfd_open(pid)
        assert workers(node, binary) == local and set(workers(server, binary)) == set(remote)
        assert all(
            pid in set(descendants(node.pid)) and matches(pid, "/usr/bin/ssh", b"-W")
            for pid in forwards
        )
        # A mock step may have no open log file. Identify only this unique step.
        sessions = {path.parents[2] for path in Path("/tmp").glob(
            f"spt-session-*/spt-step-*/log/{step}"
        )}
        assert len(sessions) == 3
        yield handles[local[0]], handles[forwards[0]]
        pending = set(handles.values())
        end = time.monotonic() + 22
        while pending and time.monotonic() < end:
            done, _, _ = select.select(list(pending), [], [], 0.1)
            pending.difference_update(done)
        assert not pending, "worker or forwarding process outlived the recovery budget"
        assert not any(path.exists() for path in sessions), "worker left private files"
    finally:
        for fd in handles.values():
            os.close(fd)


def interrupt_upload(binary, home, env, opts):
    tools = home / "tools"
    tools.mkdir()
    slow = tools / "sftp"
    slow.write_text('#!/bin/sh\nexec /usr/bin/sftp -l 64 "$@"\n')
    slow.chmod(0o700)
    # Shadow any installed spt with a known digest mismatch for this upload.
    (home / "bin/spt").symlink_to("/bin/false")
    verify = [binary, "verify", "--test-hosts", "a", *opts]
    stage = home / "stage"

    def partial_upload():
        assert proc.poll() is None, "verify exited before the upload"
        return any(
            0 < part.stat().st_size < binary.stat().st_size
            for part in stage.glob(".spt-worker.*/upload")
        )

    throttled = {**env, "PATH": f"{tools}:/usr/bin:/bin"}
    with child(verify, home, throttled, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        wait(partial_upload, "partial SFTP upload")
        proc.terminate()
        assert proc.wait(timeout=12) == 1
    wait(lambda: not any(stage.iterdir()), "abandoned upload cleanup")
    assert not list(home.glob("*/payload"))
    subprocess.run(verify, check=True, cwd=home, env=env, capture_output=True, timeout=60)
    assert not any(stage.iterdir()) and not list(home.glob("*/payload"))
    (home / "bin/spt").unlink()
    print("Interrupted staging cleaned up and upload retry passed", flush=True)


class Api:
    def __init__(self, proc, token):
        assert select.select([proc.stderr], [], [], 6)[0]
        address = proc.stderr.readline().decode().strip()
        assert address.startswith("SPT node listening on 127.0.0.1:")
        self.port = int(address.rsplit(":", 1)[1])
        self.token = token

    def request(self, path, method="GET", data=None, headers=None, expected=200):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=4)
        try:
            auth = {
                "Content-Type": "application/json",
                "Authorization": "Bearer " + self.token,
                **(headers or {}),
            }
            conn.request(method, path, json.dumps(data) if data else None, auth)
            response = conn.getresponse()
            raw = response.read()
            assert response.status == expected, (path, response.status)
            assert self.token.encode() not in raw
            if method == "POST":
                return response.getheader("ETag")
            return json.loads(raw) if raw and raw[0] in (91, 123) else None
        finally:
            conn.close()

    def start(self, step, slow=False):
        args = [
            f"--load-step-id={step}",
            f"--load-op-limit-count={300 if slow else 17}",
            "--storage-driver-limit-concurrency=2",
        ]
        if slow:
            args.append("--load-op-limit-rate=9")
        tag = self.request("/run", "POST", {"args": args, "scenario": "Load.run();"}, expected=202)
        assert tag
        if slow:
            def live():
                row = self.request("/metrics/json")[0]
                if row.get("step_id") != step:
                    return False
                fleet = self.request("/metrics/fleet/json")[0]
                return not fleet["partial"] and fleet["operations"]["success_count"] > 0

            wait(live, "all three live contributors")
        return tag

    def finish(self, step, state):
        def finished():
            status = self.request("/status")["state"]
            return status if status != "RUNNING" else None

        assert wait(finished, step) == state
        row = self.request("/metrics/fleet/json")[0]
        assert self.request("/metrics/cluster/json")[0] == row
        assert row["step_id"] == step and row["state"] == state
        index = self.request(f"/logs/{step}/index.json")["items"]
        custody = [
            self.request(item["href"]) for item in index
            if item["logger"].startswith("custody.node-")
        ]
        count = row["operations"]["success_count"]
        assert sum(r["accepted"] for r in custody) == count
        if state == "FAILED":
            assert len(custody) == 2 and row["partial"] and "terminal" not in row
            self.request(f"/logs/{step}/custody.json", expected=404)
        else:
            assert len(custody) == 3 and row["terminal"] and not row["partial"]
            assert self.request(f"/logs/{step}/custody.json")["accepted"] == count
            if state == "COMPLETED":
                assert sorted(r["accepted"] for r in custody) == [5, 6, 6]
                assert self.request("/metrics/json")[0]["operations"]["success_count"] == 6

    def check_restart(self, step):
        self.start(step)
        self.finish(step, "COMPLETED")


def exercise(binary, home, env, opts, server):
    token = secrets.token_hex(32)
    secret = secrets.token_hex(32)
    env = {**env, "SPT_API_TOKEN": token, "S3_SECRET_KEY": secret}
    args = [binary, "node", "--api-port", "0", "--log-dir", home / "out",
            "--test-hosts", "localhost,a,b", *opts]
    with child(args, home, env, stderr=subprocess.PIPE) as node:
        api = Api(node, token)
        api.check_restart("initial")
        for fault in ("cancel", "partition", "entry", "controller"):
            step = f"{fault}-{secrets.token_hex(10)}"
            tag = api.start(step, slow=True)
            with running_children(node, server, binary, step) as (worker, forward):
                if fault == "controller":
                    node.kill()
                    assert node.wait(timeout=5) == -signal.SIGKILL
                elif fault == "cancel":
                    api.request("/run", "DELETE", headers={"If-Match": tag})
                    api.finish(step, "STOPPED")
                else:
                    victim = worker if fault == "entry" else forward
                    signal.pidfd_send_signal(victim, signal.SIGTERM)
                    api.finish(step, "FAILED")
                    assert not (home / "out/log" / step / "metrics.total.csv").exists()
                    if fault == "entry":
                        assert api.request("/metrics/json")[0]["test_state"] == 0
            print(f"{fault} cleanup passed", flush=True)
            if fault != "controller":
                api.check_restart(f"after-{fault}")

    with child(args, home, env, stderr=subprocess.PIPE) as node:
        api = Api(node, token)
        api.check_restart("after-controller")
        api.request("/shutdown", "POST", expected=202)
        assert node.wait(timeout=10) == 0
    assert not workers(server, binary)
    assert not list(home.glob("spt-worker-*/payload")), "staged image survived"
    assert not list(home.glob("spt-session-*"))
    assert not any((home / "stage").iterdir())
    for path in (home / "out").rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert token.encode() not in data and secret.encode() not in data, path.name
    print("Restarts and credential checks passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("run without Python optimization to enable assertions")
    with tempfile.TemporaryDirectory(dir="/tmp") as scratch:
        home = Path(scratch)
        env = {"HOME": scratch, "TMPDIR": scratch, "PATH": "/usr/bin:/bin"}
        binary = home / "controller"
        shutil.copy(args.binary, binary)
        info = json.loads(subprocess.check_output(
            [binary, "version", "--json"], cwd=home, env=env, timeout=5,
        ))
        assert info["schema_version"] == 2 and info["revision"]
        digest = hashlib.sha256(binary.read_bytes()).hexdigest()
        print(f'{info["target"]} {info["revision"]} dirty={info["source_dirty"]} sha256={digest}',
              flush=True)
        (home / "stage").mkdir()
        (home / "bin").mkdir()
        opts = ["--ssh-config", home / "config", "--worker-stage-dir", home / "stage"]
        with loopback(home, env) as server:
            interrupt_upload(binary, home, env, opts)
            (home / "bin/spt").symlink_to(binary)
            exercise(binary, home, env, opts, server)


if __name__ == "__main__":
    main()
