"""S3-RDMA runs of the unmodified binary, without RDMA hardware.

A substitute verbs library takes the place of rdma-core. The loopback S3
server can only read or write registered memory through that library, which
checks every access. This covers dispatch, buffer ownership, error handling
and evidence. It says nothing about real adapters or performance.
"""

import argparse
import concurrent.futures
import csv
import json
import os
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SOURCE = Path(__file__).resolve().parent / "rdma"
KIB = 1024
MIB = KIB * KIB
SECRET = "unpublished-test-key"


def build(out):
    """Compile the provider with rdma-core's sonames and symbol versions.

    It keeps a thread, so it must stay loaded between steps."""
    verbs = """
        ibv_get_device_list ibv_free_device_list ibv_get_device_name ibv_open_device
        ibv_close_device ibv_alloc_pd ibv_dealloc_pd ibv_reg_mr ibv_dereg_mr ibv_query_port
        ibv_create_cq ibv_destroy_cq ibv_create_srq ibv_destroy_srq ibv_modify_qp ibv_destroy_qp
    """.split()
    libraries = {
        "libibverbs.so.1": ("VERBS", {"IBVERBS_1.1": verbs, "IBVERBS_1.11": ["_ibv_query_gid_ex"]}),
        "libmlx5.so.1": ("MLX5", {"MLX5_1.3": ["mlx5dv_create_qp"], "MLX5_1.8": ["mlx5dv_is_supported"]}),
        "librdmacm.so.1": ("CM", {"RDMACM_1.0": ["rdma_create_event_channel"]}),
    }
    cc = [os.environ.get("CC", "cc"), "-shared", "-fPIC", "-O1", "-g", "-Wall", "-Wextra", "-Werror"]
    for name, (macro, versions) in libraries.items():
        script = out / f"{macro}.map"
        script.write_text("".join(
            f"{node} {{ global: {'; '.join(symbols)}; }};\n" for node, symbols in versions.items()
        ).replace("; };\n", "; local: *; };\n", 1))
        subprocess.run([*cc, f"-D{macro}", f"-Wl,-z,nodelete,-soname,{name}", f"-Wl,--version-script,{script}",
                        "-o", out / name, SOURCE / "provider.c", "-pthread"], check=True)
    subprocess.run([*cc, "-o", out / "redirect.so", SOURCE / "redirect.c", "-ldl"], check=True)


def fixture(root):
    """Sysfs entries of one device whose third GID belongs to lo."""
    files = {
        "infiniband/mlx5_0/ports/1/state": "4: ACTIVE",
        "infiniband/mlx5_0/ports/1/link_layer": "Ethernet",
        "infiniband/mlx5_0/ports/1/gids/3": "0000:0000:0000:0000:0000:ffff:7f00:0001",
        "infiniband/mlx5_0/ports/1/gid_attrs/types/3": "RoCE v2",
        "infiniband/mlx5_0/ports/1/gid_attrs/ndevs/3": "lo",
        "infiniband_verbs/uverbs0/ibdev": "mlx5_0",
        "infiniband_verbs/uverbs0/dev": "1:3",
    }
    for name, value in files.items():
        path = root / "root/sys/class" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value + "\n")
    driver = root / "root/mlx5_core"
    driver.mkdir()
    device = root / "root/sys/class/infiniband/mlx5_0/device"
    device.mkdir()
    (device / "driver").symlink_to(driver)


class Memory:
    """The remote side of one client's registered memory."""

    def __init__(self, directory, token):
        fields = token.split(":")
        assert [len(f) for f in fields] == [16, 8, 8, 4, 6, 1, 32], "malformed token"
        self.address, self.length, self.key = (int(f, 16) for f in fields[:3])
        assert fields[5] == "1" and int(fields[6], 16) == 0xFFFF7F000001
        self.path = str(directory / fields[4])

    def access(self, data=None):
        """Return the memory, or write data to it. None means refused."""
        length = self.length if data is None else len(data)
        with socket.socket(socket.AF_UNIX) as s:
            try:
                s.connect(self.path)
            except OSError:
                return None
            s.sendall(struct.pack("=QIIII", self.address, length, self.key, data is not None, 0))
            if data is not None:
                s.sendall(data)
            stream = s.makefile("rb")
            if stream.read(1) != b"\x01":
                return None
            return stream.read(length) if data is None else b""


class Storage(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except (ConnectionResetError, BrokenPipeError):
            pass

    def log_message(self, *args):
        pass

    def reply(self, status, data=b"", headers=()):
        self.send_response(status)
        for name, value in headers:
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_HEAD(self):
        self.reply(200)

    def do_DELETE(self):
        with self.server.lock:
            self.server.count["DELETE"] += 1
            assert "x-amz-rdma-token" not in self.headers
            self.server.objects.pop(self.path)
        self.reply(204)

    def do_PUT(self):
        self.object("PUT")

    def do_GET(self):
        self.object("GET")

    def object(self, method):
        server = self.server
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        token = self.headers.get("x-amz-rdma-token")
        with server.lock:
            server.count[method + (" rdma" if token else " http")] += 1
            number = server.count[method + " rdma"]
        if token is None:
            if method == "PUT":
                server.objects[self.path] = body
                return self.reply(200)
            return self.reply(200, server.objects[self.path])
        assert not body and "x-amz-rdma-token" in self.headers["Authorization"], "unsigned token"
        memory = Memory(server.directory, token)
        if server.mode == "slow":
            time.sleep(0.05)
        if server.mode == "error" and number % 2 == 0:
            return self.reply(503, b"private-response")
        if server.mode in ("ignored", "refused"):
            # An S3 server without RDMA answers as if there was no token.
            status = [("x-amz-rdma-reply", "501")] if server.mode == "refused" else []
            data = server.objects[self.path] if method == "GET" else b""
            return self.reply(200, data, status)
        if server.mode == "late" and number == 1:
            time.sleep(1)
        if method == "PUT":
            data = memory.access()
            if data is not None:
                server.objects[self.path] = data
        else:
            data = server.objects[self.path]
            assert memory.length == len(data)
            if memory.access(data) is None:
                data = None
        with server.lock:
            server.count["refused" if data is None else "moved"] += 1
        if data is None:
            return self.reply(500)
        done = [("x-amz-rdma-reply", "200")]
        if server.mode != "no-bytes":
            size = len(data) - (server.mode == "short")
            done.append(("x-amz-rdma-bytes-transferred", str(size)))
        return self.reply(200, b"", done)


class Server(ThreadingHTTPServer):
    """Keep the first handler failure for the test's result."""

    daemon_threads = False
    failure = None

    def handle_error(self, request, client_address):
        self.failure = self.failure or repr(sys.exception())


class Run:
    """One spt process and everything that it left behind."""

    def __init__(self, options, work, args, mode="", fault="", objects=None, stop=None, engine=False):
        self.work = work
        # A controller keeps each worker's files under the worker's number.
        self.node = ".node-000" if engine else ""
        fixture(work)
        with Server(("127.0.0.1", 0), Storage) as server:
            server.lock = threading.Lock()
            server.count = Counter()
            server.objects = dict(objects or {})
            server.mode = mode
            server.directory = work
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            port = server.server_port
            if engine:
                command = ["engine", f"--log-dir={work}", "--storage-net-node-addrs=127.0.0.1",
                           f"--storage-net-node-port={port}", "--storage-auth-uid=fixture",
                           f"--storage-auth-secret={SECRET}", "--storage-auth-version=4", *args]
            else:
                command = ["run", *args, "--headless", "-b", "fixture", "-e",
                           f"http://127.0.0.1:{port}", "--log-dir", str(work)]
            process = subprocess.Popen(
                [options.binary, *command],
                cwd=work,
                env={
                    "HOME": str(work),
                    "PATH": os.defpath,
                    "S3_ACCESS_KEY": "fixture",
                    "S3_SECRET_KEY": SECRET,
                    "LD_LIBRARY_PATH": str(options.libraries),
                    "LD_PRELOAD": str(options.libraries / "redirect.so"),
                    "SPT_RDMA_FIXTURE": str(work),
                    "SPT_RDMA_FAULT": fault,
                },
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            try:
                if stop:
                    while not stop(server):
                        assert process.poll() is None, process.stdout.read()
                        time.sleep(0.01)
                    process.send_signal(signal.SIGINT)
                self.output = process.communicate(timeout=60)[0].decode()
            finally:
                process.kill()
                server.shutdown()
                thread.join()
            server.server_close()  # Waits for handlers that outlive the client.
            assert server.failure is None, server.failure
            self.count, self.objects = server.count, server.objects
        self.code = process.returncode
        events = work / "events"
        self.events = Counter()
        if events.exists():
            self.events.update(line.split()[1] for line in events.read_text().splitlines())
        self.steps = [p.parent for p in sorted(work.glob("log/*/errors.log"),
                                               key=lambda p: p.stat().st_ctime_ns)]
        logs = [p.read_text() for p in work.glob("log/*/*.*")]
        for text in (self.output, *logs):
            # The key and address in a token grant access to memory.
            for secret in (SECRET, "private-response", "ffff7f000001"):
                assert secret not in text

    def released(self):
        """Every handle that was created has been destroyed exactly once."""
        e = self.events
        for made, freed in [("open", "close"), ("pd", "pd-free"), ("cq", "cq-free"),
                            ("srq", "srq-free"), ("qp", "qp-free"), ("reg", "dereg")]:
            assert e[made] == e[freed], (made, e)

    def custody(self, step=-1):
        counts = json.loads((self.steps[step] / "custody.json").read_text())
        assert counts["terminally_reconciled"], counts
        return counts

    def paths(self, step=-1):
        with (self.steps[step] / f"nic.paths{self.node}.csv").open(newline="") as f:
            rows = {row["row"]: row for row in csv.DictReader(f)}
        assert list(rows) == ["path", "nic", "none", "end"]
        end = rows["end"]
        assert end["complete"] == "true"
        for key in ("attempts", "succeeded", "failed", "bytes", "rdma_succeeded", "http_succeeded"):
            assert end[key] == rows["path"][key], rows
        assert int(end["succeeded"]) == self.custody(step)["accepted"]
        return rows

    def moved(self, rdma, http, step=-1):
        end = self.paths(step)["end"]
        assert (int(end["rdma_succeeded"]), int(end["http_succeeded"])) == (rdma, http), end

    def summary(self, step=-1):
        """The step's total line, by counter name."""
        for line in (self.steps[step] / f"messages{self.node}.log").read_text().splitlines():
            if ": RDMA data path summary (" in line and "nic=" not in line:
                text = line.split("): ", 1)[1].replace(" (", ", ").replace(")", "")
                return {k: int(v) for k, v in (item.split("=") for item in text.split(", "))}
        raise AssertionError("missing RDMA summary")


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


NAMES = ["--engine-override", "item.naming.seed=1234"]
LO = ["--interfaces", "lo", "--use-rdma"]
ONE = ["--rdma-device", "mlx5_0", "--use-rdma"]


def write(count, *args, size="64KiB", threads=1):
    return ["write", "-n", str(count), "-o", size, "-t", str(threads), *NAMES, *args]


def inventory(work, sizes):
    """A read input and the matching stored objects."""
    path = work.parent / f"{work.name}.csv"
    path.write_text("".join(f"/fixture/o{i},{i:x},{n},0/0\n" for i, n in enumerate(sizes)))
    return path, {f"/fixture/o{i}": os.urandom(n) for i, n in enumerate(sizes)}


@case
def put_sends_the_same_bytes_as_http(run, work):
    plain = run(write(60, "--interfaces", "lo", threads=4))
    rdma = run(write(60, *LO, "--rdma-threshold", "0", threads=4))
    assert plain.code == rdma.code == 0, rdma.output
    assert len(plain.objects) == 60 and plain.objects == rdma.objects
    assert not plain.events and rdma.count == {"PUT rdma": 60, "moved": 60}
    rdma.released()
    rdma.moved(60, 0)
    nic = rdma.paths()["nic"]
    assert (nic["rdma_device"], nic["rdma_port"], nic["gid_index"]) == ("mlx5_0", "1", "3")
    assert nic["pool_created"] == nic["pool_prewarmed"] == "4"
    assert (nic["pool_hits"], nic["pool_exhausted"], nic["pool_unpooled"]) == ("60", "0", "0")
    assert rdma.events["reg"] == 4
    assert rdma.summary()["rdmaTransferred"] == 60
    # Plain S3 leaves the RDMA columns empty.
    assert not plain.paths()["nic"]["pool_hits"] and not plain.paths()["end"]["rdma_succeeded"]


@case
def seeded_read_and_cleanup(run, work):
    r = run(["read", "--seed-objects", "12", "-n", "30", "-o", "2MiB", "-t", "3", "--cleanup",
             "--read-phase-pause-seconds", "1", *ONE])
    assert r.code == 0 and not r.objects, r.output
    assert r.count == {"PUT rdma": 12, "GET rdma": 30, "moved": 42, "DELETE": 12}
    r.released()
    r.moved(12, 0, 0)
    r.moved(30, 0, 1)
    r.moved(0, 0, 2)
    assert r.paths(1)["end"]["bytes"] == str(30 * 2 * MIB)
    # A delete opens the device, as in v5, but needs no buffer.
    assert r.events["open"] == 3 and r.paths(2)["nic"]["pool_created"] == "0"


@case
def sizes_below_the_threshold_use_http(run, work):
    path, objects = inventory(work, [KIB, 64 * KIB, 64 * KIB - 1, 3 * MIB, 0])
    r = run(["read", "--items-file", str(path), "-n", "50", *LO, "--rdma-threshold", "64KiB"],
            objects=objects)
    assert r.code == 0, r.output
    assert r.count == {"GET rdma": 20, "GET http": 30, "moved": 20}
    r.moved(20, 30)
    r.released()
    assert r.summary()["httpBelowThreshold"] == 30


@case
def default_threshold_is_one_mebibyte(run, work):
    small = run(write(3, *LO))
    large = run(write(3, *LO, size="1MiB"))
    assert small.code == large.code == 0, small.output + large.output
    small.moved(0, 3)
    large.moved(3, 0)
    # Nothing can use RDMA, so nothing is registered.
    assert small.events["open"] == 1 and small.events["reg"] == 0


@case
def declined_reads_need_the_fallback(run, work):
    path, objects = inventory(work, [2 * MIB] * 2)
    args = ["read", "--items-file", str(path), "-n", "6", *LO]
    for mode in ("ignored", "refused"):
        r = run(args, mode=mode, objects=objects)
        assert r.code == 1 and r.custody()["failed"] == 6, r.output
        assert "RDMA declined by the server" in (r.steps[0] / "errors.log").read_text()
        r.released()
        r = run([*args, "--rdma-fallback"], mode=mode, objects=objects)
        assert r.code == 0 and r.count == {"GET rdma": 6}, r.output
        r.moved(0, 6)
        assert r.paths()["end"]["bytes"] == str(12 * MIB)
        assert r.summary()["rdmaDeclined"] == 6
        # The final response ended the offer, so its buffer is reused.
        assert r.events["reg"] == 1
        r.released()


@case
def a_declined_write_always_fails(run, work):
    r = run(write(4, *LO, "--rdma-fallback", size="1MiB"), mode="ignored")
    assert r.code == 1 and r.custody()["failed"] == 4 and not r.objects, r.output
    r.released()


@case
def bytes_header_rules(run, work):
    path, objects = inventory(work, [MIB])
    args = ["read", "--items-file", str(path), "-n", "4", *LO]
    assert run(args, mode="no-bytes", objects=objects).code == 1
    r = run([*args, "--rdma-allow-missing-bytes-header"], mode="no-bytes", objects=objects)
    assert r.code == 0 and r.summary()["bytesAssumed"] == 4, r.output
    r = run([*args, "--rdma-allow-missing-bytes-header"], mode="short", objects=objects)
    assert r.code == 1 and r.summary()["rdmaProtocolError"] == 4, r.output
    r.released()


@case
def failed_requests_retire_their_buffers(run, work):
    r = run(write(10, *LO, size="1MiB"), mode="error")
    assert r.code == 0 and r.custody()["failed"] == 5, r.output
    r.moved(5, 0)
    assert "HTTP 503" in (r.steps[0] / "errors.log").read_text()
    # A server may still hold a token after an error. Never reuse its memory.
    assert r.events["reg"] >= 5 and r.summary()["rdmaHttpError"] == 5
    r.released()


@case
def late_access_after_a_timeout_is_refused(run, work):
    r = run(write(5, *LO, "--rdma-timeout-ms", "300", size="1MiB"), mode="late")
    assert r.code == 0 and r.custody()["failed"] == 1, r.output
    assert "timed out" in (r.steps[0] / "errors.log").read_text()
    assert r.count["refused"] == 1 and r.count["moved"] == 4 and len(r.objects) == 4
    assert r.summary()["rdmaTimedOut"] == 1
    r.released()


@case
def an_unusable_device_stops_the_step(run, work):
    for fault, made in [("open:1", 0), ("port:1", 1), ("pd:1", 1), ("cq:1", 1), ("srq:1", 1),
                        ("qp:1", 1), ("reg:1", 1), ("reg:2", 1)]:
        # The fallback never applies to an explicit NIC Set.
        r = run(write(3, *LO, "--rdma-fallback", size="1MiB", threads=2), fault=fault)
        assert r.code != 0 and not r.objects and not r.count, (fault, r.output)
        assert "RDMA admission failed" in r.output, (fault, r.output)
        assert r.events["open"] == made, (fault, r.events)
        r.released()


@case
def one_device_may_fall_back_to_http(run, work):
    r = run(write(3, *ONE, size="1MiB"), fault="open:1")
    assert r.code != 0 and not r.count, r.output
    r = run(write(3, *ONE, "--rdma-fallback", size="1MiB"), fault="open:1")
    assert r.code == 0 and r.count == {"PUT http": 3}, r.output
    r.moved(0, 3)
    assert r.summary()["httpRdmaUnavailable"] == 3
    messages = (r.steps[0] / "messages.log").read_text()
    assert "RDMA unavailable, using HTTP" in messages and "transport unavailable" in messages
    assert not r.paths()["nic"]["rdma_device"]


@case
def buffers_for_each_operation(run, work):
    args = write(6, *LO, "--rdma-buffer-pool=false", size="1MiB")
    r = run(args)
    assert r.code == 0 and r.events["reg"] == 6, r.output
    assert r.paths()["nic"]["pool_created"] == "0"
    r.moved(6, 0)
    r.released()
    # Registration can fail during the step only in this mode.
    r = run(args, fault="reg:3")
    assert r.code == 0 and r.custody()["failed"] == 4 and r.summary()["prepareFailed"] == 4
    r.released()
    r = run([*args, "--rdma-fallback"], fault="reg:3")
    assert r.code == 0 and r.count == {"PUT rdma": 2, "PUT http": 4, "moved": 2}, r.output
    r.moved(2, 4)
    assert r.summary()["httpFallback"] == 4
    r.released()


@case
def a_small_pool_waits_only_when_accepted(run, work):
    args = write(40, *LO, "--rdma-pool-budget", "3MiB", size="1MiB", threads=8)
    r = run(args, mode="slow")
    assert r.code != 0 and "RDMA pool shortfall" in r.output and not r.count, r.output
    r.released()
    r = run([*args, "--rdma-pool-shortfall", "warn"], mode="slow")
    assert r.code == 0 and r.count == {"PUT rdma": 40, "moved": 40}, r.output
    nic = r.paths()["nic"]
    assert 0 < int(nic["pool_exhausted"]) <= 40 and 1 <= r.events["reg"] <= 3, nic
    assert "shortfall accepted" in (r.steps[0] / "messages.log").read_text()
    r.released()


@case
def a_failed_cleanup_fails_the_step(run, work):
    r = run(write(5, *LO, size="1MiB"), fault="dereg:1")
    assert r.code == 1 and "RDMA cleanup failed" in r.output, r.output
    # The memory stays registered and mapped. Its owners are never freed.
    assert r.events["reg"] - r.events["dereg"] == 1 and r.events["close"] == 0
    assert len(r.objects) == 5


@case
def an_interrupt_releases_everything(run, work):
    r = run(["write", "-d", "60s", "-o", "1MiB", "-t", "4", *LO], mode="slow",
            stop=lambda server: server.count["moved"] >= 8)
    assert r.code != 0 and r.custody()["stop"] == "Cancelled", r.output
    assert r.custody()["accepted"] >= 8
    r.released()


@case
def a_worker_process_reports_its_transfers(run, work):
    args = ["--test-hosts=localhost", "--load-step-id=rdma", "--storage-driver-type=s3-rdma",
            "--storage-rdma-thresholdBytes=0", "--storage-driver-limit-concurrency=2",
            "--item-data-size=64KiB", "--load-op-type=create", "--load-op-limit-count=20",
            "--item-output-path=/fixture"]
    r = run([*args, "--storage-net-interfaces=lo"], engine=True)
    assert r.code == 0 and r.count == {"PUT rdma": 20, "moved": 20}, r.output
    r.moved(20, 0)
    assert r.paths()["nic"]["pool_hits"] == "20"
    assert r.summary()["rdmaTransferred"] == 20
    r.released()
    r = run([*args, "--storage-net-interfaces=lo"], engine=True, fault="dereg:1")
    assert r.code == 1, r.output
    errors = (r.steps[0] / "errors.node-000.log").read_text()
    assert "RDMA cleanup failed" in errors, errors
    r = run([*args, "--storage-rdma-device=mlx5_0"], engine=True, mode="error")
    assert r.code == 0 and r.custody()["failed"] == 10, r.output
    r.released()


def execute(name, options, top):
    count = 0

    def run(args, **kwargs):
        nonlocal count
        count += 1
        # Short, because it also holds Unix sockets.
        directory = work / str(count)
        directory.mkdir()
        return Run(options, directory, args, **kwargs)

    work = top / str(sorted(CASES).index(name))
    work.mkdir()
    started = time.monotonic()
    CASES[name](run, work / "in")
    return f"{name}: {count} runs, {time.monotonic() - started:.1f} s"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--jobs", type=int, default=4)
    options = parser.parse_args()
    options.binary = options.binary.resolve()
    with tempfile.TemporaryDirectory(prefix="spt-rdma-") as tmp:
        options.libraries = Path(tmp) / "lib"
        options.libraries.mkdir()
        build(options.libraries)
        failed = []
        with concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
            names = [options.case] if options.case else list(CASES)
            jobs = {pool.submit(execute, name, options, Path(tmp)): name for name in names}
            for job in concurrent.futures.as_completed(jobs):
                try:
                    print(job.result(), flush=True)
                except Exception as error:  # Report every case, then fail.
                    failed.append(jobs[job])
                    line = error.__traceback__
                    while line.tb_next:
                        line = line.tb_next
                    print(f"{jobs[job]} FAILED at line {line.tb_lineno}: {error!r}"[:3000], flush=True)
        if failed:
            raise SystemExit(f"{len(failed)} of {len(names)} cases failed")
