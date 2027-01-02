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
import resource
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
# The engine also sees the adapters of this host. None should have this name.
DEVICE = "mlx5_77"
LOCKED = 64 * MIB


def build(out):
    """Compile the provider with rdma-core's sonames and symbol versions.

    It keeps a thread, so it must stay loaded between steps."""
    _, most = resource.getrlimit(resource.RLIMIT_MEMLOCK)
    if most != resource.RLIM_INFINITY and most < LOCKED:
        raise SystemExit(f"these tests lock up to {LOCKED} bytes of memory, and the limit is {most}. "
                         "Raise it with: sudo prlimit --pid $$ --memlock=unlimited:unlimited")
    resource.setrlimit(resource.RLIMIT_MEMLOCK, (most, most))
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
    cc = [os.environ.get("CC", "cc"), "-shared", "-fPIC", "-O1", "-g", "-Wall", "-Wextra", "-Werror",
          f'-DDEVICE="{DEVICE}"']
    for name, (macro, versions) in libraries.items():
        script = out / f"{macro}.map"
        script.write_text("".join(
            f"{node} {{ global: {'; '.join(symbols)}; }};\n" for node, symbols in versions.items()
        ).replace("; };\n", "; local: *; };\n", 1))
        subprocess.run([*cc, f"-D{macro}", f"-Wl,-z,nodelete,-soname,{name}", f"-Wl,--version-script,{script}",
                        "-o", out / name, SOURCE / "provider.c", "-pthread"], check=True)
    subprocess.run([*cc, "-o", out / "redirect.so", SOURCE / "redirect.c", "-ldl"], check=True)


def elsewhere():
    """An address of this host outside lo. No packet is sent."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.connect(("192.0.2.1", 9))
        except OSError:
            return None
        address = probe.getsockname()[0]
    return None if address.startswith("127.") else address


def fixture(root, down=False):
    """Sysfs entries of one device whose third GID belongs to lo."""
    files = {
        f"infiniband/{DEVICE}/ports/1/state": "1: DOWN" if down else "4: ACTIVE",
        f"infiniband/{DEVICE}/ports/1/link_layer": "Ethernet",
        f"infiniband/{DEVICE}/ports/1/gids/3": "0000:0000:0000:0000:0000:ffff:7f00:0001",
        f"infiniband/{DEVICE}/ports/1/gid_attrs/types/3": "RoCE v2",
        f"infiniband/{DEVICE}/ports/1/gid_attrs/ndevs/3": "lo",
        "infiniband_verbs/uverbs0/ibdev": DEVICE,
        "infiniband_verbs/uverbs0/dev": "1:3",
    }
    for name, value in files.items():
        path = root / "root/sys/class" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value + "\n")
    driver = root / "root/mlx5_core"
    driver.mkdir()
    device = root / f"root/sys/class/infiniband/{DEVICE}/device"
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

    def access(self, data=None, offset=0):
        """Return the memory, or write data to it. None means refused."""
        length = self.length if data is None else len(data)
        with socket.socket(socket.AF_UNIX) as s:
            s.connect(self.path)
            s.sendall(struct.pack("=QIIII", self.address + offset, length, self.key, data is not None, 0))
            if data is not None:
                s.sendall(data)
            stream = s.makefile("rb")
            if stream.read(1) != b"\x01":
                return None
            return stream.read(length) if data is None else b""


class Storage(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True  # A reply is more than one write.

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
            server.order.append(self.path)
            server.ports[self.server.server_port] += 1
        if token is None:
            if method == "PUT":
                server.objects[self.path] = body
                return self.reply(200)
            return self.reply(200, server.objects[self.path])
        assert not body and "x-amz-rdma-token" in self.headers["Authorization"], "unsigned token"
        memory = Memory(server.directory, token)
        if server.mode == "slow":
            time.sleep(0.05)
        if server.mode == "failing" or (server.mode == "error" and number % 2 == 0):
            return self.reply(503, b"private-response")
        if server.mode in ("ignored", "refused"):
            # An S3 server without RDMA answers as if there was no token.
            status = [("x-amz-rdma-reply", "501")] if server.mode == "refused" else []
            data = server.objects[self.path] if method == "GET" else b""
            return self.reply(200, data, status)
        if server.mode == "stalled" and number == 1:
            return server.ended.wait(30)
        if server.mode == "late":
            # The client gave up on the first request. Use its token while
            # the second request has the only live registration.
            if number == 1:
                assert server.second.wait(30)
                stale = memory.access()
                server.count["stale" if stale is None else "leaked"] += 1
                return server.stale.set()
            if number == 2:
                server.second.set()
                assert server.stale.wait(30)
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

    def __init__(self, work, objects, mode):
        super().__init__(("127.0.0.1", 0), Storage)
        self.lock = threading.Lock()
        self.count, self.ports, self.order = Counter(), Counter(), []
        self.second, self.stale, self.ended = (threading.Event() for _ in range(3))
        self.objects, self.mode, self.directory = objects, mode, work

    def handle_error(self, request, client_address):
        self.failure = self.failure or repr(sys.exception())


class Later(Server):
    """A second endpoint of the same storage. It first refuses connections."""

    def __init__(self, first):
        super().__init__(first.directory, first.objects, first.mode)
        self.lock, self.count, self.ports, self.order = first.lock, first.count, first.ports, first.order

    def server_activate(self):
        pass

    def start(self):
        time.sleep(0.5)
        super().server_activate()
        self.serve_forever(0.05)


class Run:
    """One spt process and everything that it left behind."""

    def __init__(self, options, work, args, mode="", fault="", objects=None, stop=None, engine=False,
                 later=False, limit=None):
        self.work = work
        # A controller keeps each worker's files under the worker's number.
        self.node = ".node-000" if engine else ""
        fixture(work, down=fault == "down")
        with Server(work, dict(objects or {}), mode) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            port = server.server_port
            endpoints = f"http://127.0.0.1:{port}"
            other = Later(server) if later else None
            if other:
                threading.Thread(target=other.start, daemon=True).start()
                self.port = other.server_port
                endpoints += f",http://127.0.0.1:{self.port}"
            if engine:
                command = ["engine", f"--log-dir={work}", "--storage-net-node-addrs=127.0.0.1",
                           f"--storage-net-node-port={port}", "--storage-auth-uid=fixture",
                           f"--storage-auth-secret={SECRET}", "--storage-auth-version=4", *args]
            else:
                command = ["run", *args, "--headless", "-b", "fixture", "-e", endpoints,
                           "--log-dir", str(work)]
            started = time.monotonic()
            prefix = ["prlimit", f"--as={limit}"] if limit else []
            process = subprocess.Popen(
                [*prefix, options.binary, *command],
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
                        assert time.monotonic() - started < 30, "never reached the stop condition"
                        time.sleep(0.01)
                    process.send_signal(signal.SIGINT)
                self.output = process.communicate(timeout=60)[0].decode()
            finally:
                process.kill()
                self.seconds = time.monotonic() - started
                server.ended.set()
                server.shutdown()
                thread.join()
                if other:
                    other.shutdown()
                    other.server_close()
                    server.failure = server.failure or other.failure
            server.server_close()  # Waits for handlers that outlive the client.
            assert server.failure is None, server.failure
            self.count, self.objects = server.count, server.objects
            self.order, self.ports = server.order, server.ports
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
            rows = list(csv.DictReader(f))
        assert [row["row"] for row in rows] == ["path", "nic", "none", "end"]
        rows = {row["row"]: row for row in rows}
        end = rows["end"]
        assert end["complete"] == "true"
        for key in ("attempts", "succeeded", "failed", "bytes", "rdma_succeeded", "http_succeeded"):
            assert end[key] == rows["path"][key], rows
        assert int(end["succeeded"]) == self.custody(step)["accepted"]
        return rows

    def moved(self, rdma, http, step=-1):
        end = self.paths(step)["end"]
        assert (int(end["rdma_succeeded"]), int(end["http_succeeded"])) == (rdma, http), end
        params = self.work / "spt_run_params.json"
        if params.exists():
            # The results have the numbers of the log.
            stats = json.loads(params.read_text())["driverStats"][self.steps[step].name]["counters"]
            told = self.summary(step)
            for name, parts in {"rdmaTransferred": ["rdma_transferred"], "bytesAssumed": ["rdma_bytes_assumed"],
                                "rdmaDeclined": ["rdma_declined_served_over_http", "rdma_declined_failed"],
                                "rdmaHttpError": ["rdma_request_failed"], "rdmaProtocolError": ["rdma_protocol_error"],
                                "rdmaTimedOut": ["rdma_timed_out"], "httpRdmaUnavailable": ["http_rdma_unavailable"],
                                "httpBelowThreshold": ["http_below_threshold"], "httpOversize": ["http_oversize"],
                                "httpFallback": ["http_fallback"], "prepareFailed": ["prepare_failed"]}.items():
                assert sum(stats[part] for part in parts) == told[name], (name, stats, told)

    def log(self, name, step=-1):
        return (self.steps[step] / f"{name}{self.node}.log").read_text()

    def summary(self, step=-1):
        """The step's total line, by counter name."""
        for line in self.log("messages", step).splitlines():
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
ONE = ["--rdma-device", DEVICE, "--use-rdma"]


def write(count, *args, size="64KiB", threads=1):
    return ["write", "-n", str(count), "-o", size, "-t", str(threads), *NAMES, *args]


def inventory(work, sizes):
    """A read input and the matching stored objects."""
    path = work.parent / f"{work.name}.csv"
    path.write_text("".join(f"/fixture/o{i},{i:x},{n},0/0\n" for i, n in enumerate(sizes)))
    # A list can name more data than there is memory.
    alike = {n: os.urandom(n) for n in set(sizes)} if sum(sizes) > 256 * MIB else {}
    return path, {f"/fixture/o{i}": alike.get(n) or os.urandom(n) for i, n in enumerate(sizes)}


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
    assert (nic["rdma_device"], nic["rdma_port"], nic["gid_index"]) == (DEVICE, "1", "3")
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
    warning = "no payload moved over RDMA"
    assert warning in small.output and warning not in large.output
    # Nothing can use RDMA, so nothing is registered.
    assert small.events["open"] == 1 and small.events["reg"] == 0


@case
def declined_reads_need_the_fallback(run, work):
    # A read does not repeat an object that it could not read.
    path, objects = inventory(work, [2 * MIB] * 6)
    args = ["read", "--items-file", str(path), "-n", "6", *LO]
    for mode in ("ignored", "refused"):
        r = run(args, mode=mode, objects=objects)
        assert r.code == 1 and r.custody()["failed"] == 6, r.output
        assert "RDMA declined by the server" in r.log("errors")
        assert r.events["reg"] == 6, "a refused token was reused"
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
    assert r.events["reg"] == 4, "a refused token was reused"
    r.released()


@case
def bytes_header_rules(run, work):
    path, objects = inventory(work, [MIB] * 4)
    args = ["read", "--items-file", str(path), "-n", "4", *LO]
    r = run(args, mode="no-bytes", objects=objects)
    assert r.code == 1 and r.events["reg"] == 4, r.events
    r.released()
    r = run([*args, "--rdma-allow-missing-bytes-header"], mode="no-bytes", objects=objects)
    assert r.code == 0 and r.summary()["bytesAssumed"] == 4, r.output
    r = run([*args, "--rdma-allow-missing-bytes-header"], mode="short", objects=objects)
    assert r.code == 1 and r.summary()["rdmaProtocolError"] == 4, r.output
    assert r.events["reg"] == 4, "an invalid reply was trusted"
    r.released()


@case
def failed_requests_retire_their_buffers(run, work):
    r = run(write(10, *LO, size="1MiB"), mode="error")
    assert r.code == 0 and r.custody()["failed"] == 5, r.output
    r.moved(5, 0)
    assert "HTTP 503" in r.log("errors")
    # A server may still hold a token after an error. Never reuse its memory.
    assert r.events["reg"] >= 5 and r.summary()["rdmaHttpError"] == 5
    r.released()


@case
def late_access_after_a_timeout_is_refused(run, work):
    # A provider may also give the second buffer the key of the first.
    for fault in ("", "same-key:1"):
        r = run(write(5, *LO, "--rdma-timeout-ms", "1500", size="1MiB"), mode="late", fault=fault)
        assert r.code == 0 and r.custody()["failed"] == 1, r.output
        assert "timed out" in r.log("errors")
        assert r.count["stale"] == r.events["denied"] == 1 and not r.count["leaked"], r.count
        assert r.count["moved"] == 4 and len(r.objects) == 4
        assert r.summary()["rdmaTimedOut"] == 1
        r.released()


@case
def a_failed_cleanup_ends_the_wait_for_its_buffer(run, work):
    r = run(write(2, *LO, "--rdma-threshold", "0", "--rdma-pool-budget", "1MiB", "--rdma-pool-shortfall",
                  "warn", "--rdma-timeout-ms", "150", "--engine-override", "storage.driver.threads=1",
                  threads=2), mode="stalled", fault="dereg:1")
    assert r.code == 1 and "RDMA cleanup failed" in r.output and r.seconds < 10, (r.seconds, r.output)
    assert r.count["PUT rdma"] == 1 and r.events["dereg-failed"] == 1


@case
def exhausted_addresses_are_explained(run, work):
    # Every refused request keeps its addresses, but not its memory.
    path, objects = inventory(work, [16 * MIB] * 60)
    r = run(["read", "--items-file", str(path), "-n", "60", *LO, "--rdma-fallback"], mode="failing",
            objects=objects, limit=640 * MIB)
    assert r.code == 0 and 0 < r.count["GET rdma"] < 60 and r.count["GET http"] > 0, (r.count, r.output)
    log = r.log("messages")
    assert "provisioned huge pages" in log and "Addresses of unconfirmed requests also stay reserved" in log
    r.released()


@case
def waiting_operations_keep_their_order(run, work):
    # The large object needs the whole pool, which small ones keep busy.
    sizes = [MIB] * 3 + [4 * MIB] + [MIB] * 60
    path, objects = inventory(work, sizes)
    r = run(["read", "--items-file", str(path), "-n", "64", "-t", "4", *LO, "--rdma-pool-budget", "4MiB",
             "--rdma-pool-shortfall", "warn", "--engine-override", "load.op.shuffle=false"],
            mode="slow", objects=objects)
    assert r.code == 0 and r.count["GET rdma"] == 64, r.output
    assert r.order.index("/fixture/o3") < 8, r.order[:20]
    r.released()


@case
def cleanup_failure_after_a_finished_transfer_ends_the_wait(run, work):
    # Here only the cleanup's own signal can wake the waiting operation.
    r = run(write(2, *LO, "--rdma-buffer-pool=false", "--rdma-pool-budget", "1MiB", "--rdma-pool-shortfall",
                  "warn", size="1MiB", threads=2), mode="slow", fault="dereg:1")
    assert r.code == 1 and "RDMA cleanup failed" in r.output and r.seconds < 10, (r.seconds, r.output)
    assert r.count["PUT rdma"] == 1 and r.events["dereg-failed"] == 1


@case
def an_endpoint_recovers_when_its_trial_had_no_buffer(run, work):
    # Most items can never have a buffer. One must not take the only trial
    # of the endpoint that was down.
    path, objects = inventory(work, ([2 * MIB] * 10 + [64 * KIB]) * 110)
    r = run(["read", "--items-file", str(path), "-d", "3s", "-t", "1", *LO, "--rdma-threshold", "0",
             "--rdma-pool-budget", "1MiB", "--rdma-pool-shortfall", "warn", "--engine-override",
             "load.op.limit.rate=400", "--engine-override", "load.op.shuffle=false"],
            objects=objects, later=True)
    assert r.ports[r.port] > 5, (r.ports, r.output)


@case
def an_unusable_device_stops_the_step(run, work):
    for fault, made in [("open:1", 0), ("port:1", 1), ("pd:1", 1), ("cq:1", 1), ("srq:1", 1),
                        ("qp:1", 1), ("reg:1", 1), ("reg:2", 1)]:
        # The fallback never applies to an explicit NIC Set.
        r = run(write(3, *LO, "--rdma-fallback", size="1MiB", threads=2), fault=fault)
        assert r.code == 1 and not r.objects and not r.count, (fault, r.output)
        assert "RDMA admission failed" in r.output, (fault, r.output)
        assert r.events["open"] == made, (fault, r.events)
        r.released()


@case
def one_device_may_fall_back_to_http(run, work):
    missing = ["--rdma-device", "mlx5_99", "--use-rdma"]
    foreign = [*ONE, "--rdma-local-ip", "192.0.2.9"]
    # The route to a loopback endpoint never carries RDMA.
    for choice, fault, code in [(ONE, "mlx5:1", 1), (ONE, "port:1", 1), (ONE, "open:1,unsupported:1", 1),
                                (ONE, "qp:1,unsupported:1", 1), (missing, "", 2), (foreign, "", 2),
                                (["--use-rdma"], "", 2)]:
        r = run(write(3, *choice, size="1MiB"), fault=fault)
        assert r.code == code and not r.count, (choice, r.output)
        r = run(write(3, *choice, "--rdma-fallback", size="1MiB"), fault=fault)
        assert r.code == 0 and r.count == {"PUT http": 3}, (choice, r.output)
        assert "no payload moved over RDMA" in r.output
        r.moved(0, 3)
        assert r.summary()["httpRdmaUnavailable"] == 3
        messages = r.log("messages")
        assert "RDMA unavailable, using HTTP" in messages and "transport unavailable" in messages
        assert not r.paths()["nic"]["rdma_device"]


@case
def one_device_takes_a_matching_address(run, work):
    r = run(write(3, *ONE, "--rdma-local-ip", "127.0.0.1", size="1MiB"))
    assert r.code == 0 and r.count == {"PUT rdma": 3, "moved": 3}, r.output


@case
def the_fallback_never_hides_wrong_arguments(run, work):
    contrary = ["--rdma-local-ip", "127.0.0.1", "--rdma-device"]
    cases = [([*contrary, "mlx5_99"], "", "does not belong"), ([*contrary, "mlx5_99"], "down", "does not belong"),
             (["--rdma-local-ip", "::1"], "", "must be an IPv4 address")]
    # Another NIC of this host has no RDMA device in the fixture.
    if other := elsewhere():
        cases.append((["--rdma-device", DEVICE, "--rdma-local-ip", other], "", "does not belong"))
    for args, state, text in cases:
        r = run(write(2, "--use-rdma", "--rdma-fallback", *args, size="1MiB"), fault=state)
        assert r.code == 2 and not r.count and text in r.output, (args, state, r.output)


@case
def the_fallback_never_hides_a_refused_admission(run, work):
    for args, fault in [(["--rdma-pool-budget", "512KiB"], ""), (["--rdma-pool-budget", "64TiB"], ""),
                        *(([], f"{name}:1") for name in ("open", "query-port", "query-gid", "pd", "cq", "srq", "qp",
                                                         "reg", "silent:1,cq"))]:
        r = run(write(2, *ONE, "--rdma-fallback", *args, size="1MiB"), fault=fault)
        assert r.code == 1 and not r.count and "RDMA admission failed" in r.output, (args, r.output)
        r.released()


@case
def an_override_that_disables_rdma_is_reported(run, work):
    r = run(write(3, *LO, "--engine-override", "storage.rdma.enabled=false", size="1MiB"))
    assert r.code == 0 and r.count == {"PUT http": 3} and not r.events, r.output
    assert "S3-RDMA is disabled by an engine override" in r.output, r.output
    assert "RDMA disabled by configuration, using HTTP" in r.log("messages")


@case
def releasing_the_devices_is_not_measured(run, work):
    r = run(write(3, *LO, size="1MiB"), fault="slow-dereg:1")
    assert r.code == 0 and r.seconds > 3, r.output
    with (r.steps[0] / "metrics.total.csv").open(newline="") as f:
        (row,) = csv.DictReader(f)
    assert float(row["StepDuration[s]"]) < 2.5, row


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
def a_failed_cleanup_keeps_the_finished_operation(run, work):
    r = run(write(4, *LO, "--rdma-buffer-pool=false", "--save-items", size="1MiB"), fault="dereg:1")
    assert r.code == 1 and "RDMA cleanup failed" in r.output, r.output
    (items,) = r.steps[0].glob("*items*.csv")
    assert len(r.objects) == 1 == len(items.read_text().splitlines()), r.objects.keys()
    counts = json.loads((r.steps[0] / "custody.json").read_text())
    assert (counts["accepted"], counts["stop"]) == (1, "Error"), counts
    with (r.steps[0] / "nic.paths.csv").open(newline="") as f:
        assert sum(int(row["rdma_succeeded"]) for row in csv.DictReader(f) if row["row"] == "path") == 1


@case
def an_operation_that_was_never_sent_is_not_explained(run, work):
    args = write(4, *LO, "--rdma-buffer-pool=false", size="1MiB")
    r = run(args, fault="slow-reg:1,reg:1",
            stop=lambda server: "reg-started" in ((server.directory / "events").read_text()
                                                  if (server.directory / "events").exists() else ""))
    assert r.code == 1 and not r.count and r.custody()["attempted"] == 0, r.output
    assert "preparation failed" not in r.log("messages")


@case
def a_small_pool_waits_only_when_accepted(run, work):
    args = write(40, *LO, "--rdma-pool-budget", "3MiB", size="1MiB", threads=8)
    r = run(args, mode="slow")
    assert r.code == 1 and "RDMA pool shortfall" in r.output and not r.count, r.output
    r.released()
    r = run([*args, "--rdma-pool-shortfall", "warn"], mode="slow")
    assert r.code == 0 and r.count == {"PUT rdma": 40, "moved": 40}, r.output
    nic = r.paths()["nic"]
    assert 0 < int(nic["pool_exhausted"]) <= 40 and 1 <= r.events["reg"] <= 3, nic
    assert "shortfall accepted" in r.log("messages")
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
    # Also when the failure ends the step instead of its release.
    for reuse in ("true", "false"):
        r = run([*args, "--storage-net-interfaces=lo", f"--storage-rdma-bufferPool={reuse}"],
                engine=True, fault="dereg:1")
        assert r.code == 1, r.output
        assert "RDMA cleanup failed" in r.log("errors"), r.log("errors")
    r = run([*args, f"--storage-rdma-device={DEVICE}"], engine=True, mode="error")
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
