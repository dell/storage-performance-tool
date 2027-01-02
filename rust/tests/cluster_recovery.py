"""Exercise interrupted staging and three-worker recovery with disposable loopback SSH.

Run on Linux with a clean native build, OpenSSH client and server, and pidfds.
No user SSH config, credentials, external storage or system services are used.
"""

import argparse
import ctypes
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
from contextlib import contextmanager, suppress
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


def configure(home, more):
    """Write the files of an sshd on a port that is free now."""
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
SetEnv PATH={home}/bin:/usr/bin:/bin HOME={home} {more}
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
    return config


@contextmanager
def loopback(home, env, more=""):
    for name in ("server", "client"):
        subprocess.run(
            ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "fixture", "-f", name],
            check=True, cwd=home, env=env, timeout=10,
        )
    ready = (home / "sshd.pid").exists
    for _ in range(5):
        # A worker that inherits this gets an error like that of a full disk from a limit for its files.
        with child(["/usr/sbin/sshd", "-D", "-f", configure(home, more)], home, env, restore_signals=False) as server:
            # A case that runs beside this one can take the port first. Then sshd ends at once.
            wait(lambda: ready() or server.poll() is not None, "loopback sshd", 15)
            if server.poll() is None:
                yield server
                return
    raise AssertionError("no port for the loopback sshd")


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


def adopt_orphans():
    """Only this single-purpose Linux test process and its own children."""
    assert not list(descendants(os.getpid()))
    prctl = ctypes.CDLL(None, use_errno=True).prctl
    # PR_SET_CHILD_SUBREAPER keeps even a detached setsid worker in our tree.
    if prctl(36, 1, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "cannot adopt orphaned fixture children")


def reap():
    # All direct Popen contexts have closed. Reap their adopted descendants.
    def empty():
        while True:
            try:
                if os.waitpid(-1, os.WNOHANG)[0] == 0:
                    return False
            except ChildProcessError:
                return True

    if empty():
        return
    for action in (None, signal.SIGTERM, signal.SIGKILL):
        if action is not None:
            # A pidfd pins the exact process even if a PID is recycled.
            for pid in list(descendants(os.getpid())):
                try:
                    fd = os.pidfd_open(pid)
                    try:
                        if pid in set(descendants(os.getpid())):
                            signal.pidfd_send_signal(fd, action)
                    finally:
                        os.close(fd)
                except ProcessLookupError:
                    continue
        end = time.monotonic() + 4
        while time.monotonic() < end:
            if empty():
                assert action is None, "forced cleanup of abandoned fixture processes"
                return
            time.sleep(0.05)
    raise AssertionError("fixture processes did not exit")


@contextmanager
def tracked(*roots):
    """Wait for both ends of the launch, forwarding and upload channels."""
    handles = {}
    try:
        for root in roots:
            for pid in descendants(root.pid):
                try:
                    handles[pid] = os.pidfd_open(pid)
                except ProcessLookupError:
                    continue
        yield handles
        pending = set(handles.values())
        end = time.monotonic() + 22
        while pending and time.monotonic() < end:
            done, _, _ = select.select(list(pending), [], [], 0.1)
            pending.difference_update(done)
        assert not pending, "a worker or transport outlived the recovery budget"
    finally:
        for fd in handles.values():
            os.close(fd)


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
    with tracked(node, server) as handles:
        assert len([pid for pid in descendants(node.pid)
                    if pid not in forwards and matches(pid, "/usr/bin/ssh", b"-T")]) == 2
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
        # Host a is slot 1 in this fixture, independent of startup order.
        selected = [pid for pid in forwards if matches(pid, "/usr/bin/ssh", b"a")]
        assert len(selected) == 1
        yield handles[local[0]], handles[selected[0]]
    assert not any(path.exists() for path in sessions), "worker left private files"


def interrupt_upload(binary, home, env, opts, server):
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
        with tracked(proc, server) as handles:
            assert any(matches(pid, "/usr/bin/sftp", b"-b") for pid in handles)
            proc.terminate()
            assert proc.wait(timeout=12) == 1
    wait(lambda: not any(stage.iterdir()), "abandoned upload cleanup")
    assert not list(home.glob("*/payload"))
    retry = subprocess.run(verify, check=True, cwd=home, env=env, capture_output=True, timeout=60)
    assert b"PASS (uploaded)" in retry.stdout
    assert not any(stage.iterdir()) and not list(home.glob("*/payload"))
    (home / "bin/spt").unlink()
    print("Interrupted staging cleaned up and upload retry passed", flush=True)


class Api:
    def __init__(self, proc, token, secret):
        assert select.select([proc.stderr], [], [], 6)[0]
        address = proc.stderr.readline().decode().strip()
        assert address.startswith("SPT node listening on 127.0.0.1:")
        self.port = int(address.rsplit(":", 1)[1])
        self.token = token
        self.secret = secret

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
            assert self.token.encode() not in raw and self.secret.encode() not in raw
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
        args += [f"--load-op-limit-rate={9 if slow else 3}", "--storage-auth-secret=" + self.secret]
        tag = self.request("/run", "POST", {"args": args, "scenario": "Load.run();"}, expected=202)
        assert tag
        def live():
            row = self.request("/metrics/json")[0]
            if row.get("step_id") != step:
                return False
            fleet = self.request("/metrics/fleet/json")[0]
            return not fleet["partial"] and fleet["operations"]["success_count"] > 0

        wait(live, "all three live contributors")
        return tag

    def finish(self, step, state, missing=None):
        def finished():
            status = self.request("/status")["state"]
            return status if status != "RUNNING" else None

        assert wait(finished, step) == state
        row = self.request("/metrics/fleet/json")[0]
        assert self.request("/metrics/cluster/json")[0] == row
        assert row["step_id"] == step and row["state"] == state
        index = self.request(f"/logs/{step}/index.json")["items"]
        slots = [slot for slot in range(3) if slot != missing]
        assert sorted(item["logger"] for item in index
                      if item["logger"].startswith("custody.node-")) == [
            f"custody.node-{slot:03}.json" for slot in slots
        ]
        nodes = row["nodes_present"]
        assert [name.split(":")[0] for name in nodes] == ["entry", "a", "b"]
        assert row["contributors_present"] == [nodes[slot] for slot in slots]
        custody = [
            self.request(item["href"]) for item in index
            if item["logger"].startswith("custody.node-")
        ]
        count = row["operations"]["success_count"]
        assert count > 0 and sum(r["accepted"] for r in custody) == count
        for receipt in custody:
            assert receipt["terminally_reconciled"] and receipt["in_custody"] == 0
            assert receipt["unresolved"] == receipt["failed"] == 0
            assert receipt["selected"] == receipt["unattempted"] + receipt["attempted"]
            assert receipt["attempted"] == receipt["accepted"]
        if state == "FAILED":
            assert len(custody) == 2 and row["partial"] and "terminal" not in row
            self.request(f"/logs/{step}/custody.json", expected=404)
        else:
            assert len(custody) == 3 and row["terminal"] and not row["partial"]
            aggregate = self.request(f"/logs/{step}/custody.json")
            assert aggregate["accepted"] == count and aggregate["terminally_reconciled"]
            assert aggregate["unresolved"] == aggregate["failed"] == 0
            if state == "COMPLETED":
                assert sorted(r["accepted"] for r in custody) == [5, 6, 6]
                assert self.request("/metrics/json")[0]["operations"]["success_count"] == 6

    def check_restart(self, label, node, server, binary):
        step = f"{label}-{secrets.token_hex(10)}"
        self.start(step)
        with running_children(node, server, binary, step):
            self.finish(step, "COMPLETED")


def check_output(node, token, secret):
    output = node.stdout.read() + node.stderr.read()
    assert token.encode() not in output and secret.encode() not in output


def exercise(binary, home, env, opts, server):
    token = secrets.token_hex(32)
    secret = secrets.token_hex(32)
    env = {**env, "SPT_API_TOKEN": token, "S3_SECRET_KEY": secret}
    args = [binary, "node", "--api-port", "0", "--log-dir", home / "out",
            "--test-hosts", "localhost,a,b", *opts]
    with child(args, home, env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as node:
        api = Api(node, token, secret)
        api.check_restart("initial", node, server, binary)
        for fault in ("cancel", "partition", "stall", "entry", "controller"):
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
                    if fault == "stall":
                        # Keep the launch pipe open and the forwarding socket
                        # connected. Only the worker RPC stops making progress.
                        try:
                            signal.pidfd_send_signal(forward, signal.SIGSTOP)
                            assert not select.select([forward], [], [], 1)[0]
                            assert api.request("/status")["state"] == "RUNNING"
                            assert len(workers(server, binary)) == 2
                            api.finish(step, "FAILED", missing=1)
                            assert select.select([forward], [], [], 2)[0], "stalled SSH client left alive"
                        finally:
                            with suppress(ProcessLookupError):
                                signal.pidfd_send_signal(forward, signal.SIGCONT)
                    else:
                        signal.pidfd_send_signal(victim, signal.SIGTERM)
                        api.finish(step, "FAILED", missing=0 if fault == "entry" else 1)
                    assert not (home / "out/log" / step / "metrics.total.csv").exists()
                    if fault == "entry":
                        assert api.request("/metrics/json")[0]["test_state"] == 0
            print(f"{fault} cleanup passed", flush=True)
            if fault != "controller":
                api.check_restart(f"after-{fault}", node, server, binary)
        check_output(node, token, secret)

    with child(args, home, env, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as node:
        api = Api(node, token, secret)
        api.check_restart("after-controller", node, server, binary)
        api.request("/shutdown", "POST", expected=202)
        assert node.wait(timeout=10) == 0
        check_output(node, token, secret)
    assert not workers(server, binary)
    assert not list(home.glob("spt-worker-*/payload")), "staged image survived"
    assert not any((home / "stage").iterdir())
    for path in (home / "out").rglob("*"):
        if path.is_file():
            data = path.read_bytes()
            assert token.encode() not in data and secret.encode() not in data, path.name
    print("Restarts and credential checks passed")


def terminate(signum, frame):
    # Allow the context managers to close transports and reap adopted children.
    signal.signal(signum, signal.SIG_IGN)
    raise KeyboardInterrupt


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
        signal.signal(signal.SIGTERM, terminate)
        adopt_orphans()
        try:
            with loopback(home, env) as server:
                interrupt_upload(binary, home, env, opts, server)
                (home / "bin/spt").symlink_to(binary)
                exercise(binary, home, env, opts, server)
        finally:
            reap()


if __name__ == "__main__":
    main()
