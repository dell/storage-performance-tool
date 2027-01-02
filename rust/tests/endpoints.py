"""Steps whose requests go to several endpoints, run by the unmodified binary.

The nodes are addresses of the loopback network that serve the same objects.
Each request has to be signed for the endpoint that gets it. A small DNS server
answers the lookups.
"""

import csv
import hashlib
import hmac
import itertools
import json
import re
import socket
import threading
import time
from collections import Counter
from contextlib import contextmanager

import deletes
import integrity
import listing
import mixed
import ranges
import stages
from integrity import SECRET, fleet, stored
from rdma_integrity import prepare


def signature(handler):
    """The signature that a request needs if it is for the host that it names."""
    headers = handler.headers
    scope, signed = re.search(r"Credential=[^/]+/([^,]+), *SignedHeaders=([^,]+)", headers["Authorization"]).groups()
    path, _, query = handler.path.partition("?")
    pairs = sorted(part if "=" in part else part + "=" for part in query.split("&") if part)
    lines = [f"{name}:{' '.join(headers[name].split())}\n" for name in signed.split(";")]
    request = "\n".join([handler.command, path, "&".join(pairs), "".join(lines), signed, headers["x-amz-content-sha256"]])
    text = "\n".join(["AWS4-HMAC-SHA256", headers["x-amz-date"], scope, integrity.sha(request.encode("latin-1"))])
    key = ("AWS4" + SECRET).encode()
    for part in [*scope.split("/"), text]:
        key = hmac.new(key, part.encode(), hashlib.sha256).digest()
    return key.hex()


class Seen:
    """Notes where each request comes in, and on which connection."""

    arrivals = itertools.count(1)
    accepted = None

    def parse_request(self):
        if not super().parse_request():
            return False
        # A later connection can come from the same port.
        self.accepted = self.accepted or next(self.arrivals)
        address, port = self.connection.getsockname()
        assert self.headers["Authorization"].endswith("Signature=" + signature(self)), (self.command, self.headers["Host"])
        kind = "BUCKET" if self.path.count("/") == 1 and "?" not in self.path else self.command
        with self.server.lock:
            self.server.seen.append((kind, self.server.number(address, port), self.accepted,
                                     self.headers["Host"].removesuffix(f":{port}"), self.headers["Connection"]))
        return True


class Nodes(integrity.Server):
    """One server with three addresses and the same port at each of them."""

    def __init__(self, *args):
        super().__init__(*args)
        self.seen = []
        self.others = [socket.create_server(place, backlog=256) for place in self.places()]
        for other in self.others:
            threading.Thread(target=self.attend, args=(other,), daemon=True).start()

    def places(self):
        return [("127.0.0.2", self.server_port), ("127.0.0.3", self.server_port)]

    def number(self, address, port):
        return int(address[-1])

    def attend(self, other):
        while True:
            try:
                connection, address = other.accept()
            except OSError:
                return
            self.process_request(connection, address)

    def server_close(self):
        for other in self.others:
            try:
                other.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            other.close()
        super().server_close()


class Run(stages.Run):
    service = Nodes
    storage = type("Storage", (Seen, stages.Storage), {})

    def __init__(self, *args, storage=None, **settings):
        if storage:
            self.storage = type("Storage", (Seen, storage), {})
        super().__init__(*args, **settings)
        self.seen = self.server.seen

    def nodes(self, *kinds):
        """The last number of the address that each request went to."""
        return [node for kind, node, *_ in self.seen if kind in kinds or not kinds]

    def connections(self, *kinds):
        """How many there were to each node."""
        return Counter(node for node, _ in {seen[1:3] for seen in self.seen if seen[0] in kinds or not kinds})

    def hosts(self):
        return {(node, host) for _, node, _, host, _ in self.seen}

    def lines(self, text, step=-1):
        log = (self.steps[step] / "messages.log").read_text().splitlines()
        return [line.split(" | ") for line in log if text in line]

    def summary(self, step=-1, load=0, loads=1):
        """What the log says at the end of each load."""
        lines = self.lines("summary: selections", step)
        assert len(lines) == loads, lines
        *_, level, _, _, text = lines[load]
        found = re.search(r"(round-robin|per-request-dns) summary: selections \{(.*?)\}; connections new=(\d+) reused=(\d+) "
                          r"failed=(\d+) cancelled=(\d+) closed=(\d+)(; DNS lookups=(\d+) failures=\{(.*?)\} latency ms "
                          r"min/mean/max=([\d.]+)/([\d.]+)/([\d.]+))?$", text)
        assert found and level.strip() == "INFO", text
        mode, selected, *connections = found.groups()[:7]
        numbers = lambda text: {name: int(n) for name, n in (entry.split("=") for entry in text.split(", ") if entry)}
        new, reused, failed, cancelled, closed = map(int, connections)
        assert closed == new and sum(numbers(selected).values()) == new + reused + failed + cancelled, text
        lookups = (int(found[9]), numbers(found[10]), [float(time) for time in found.groups()[10:]]) if found[8] else None
        assert (lookups is None) == (mode == "round-robin"), text
        return {int(name.split(":")[0][-1]): n for name, n in numbers(selected).items()}, (new, reused, failed, cancelled), lookups


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def setting(name, value):
    return f"--storage-net-endpoint-{name}={value}"


TURNS = setting("selection", "round-robin")
LOOKS = setting("selection", "per-request-dns")
ALL = "--storage-net-node-addrs=127.0.0.1,127.0.0.2,127.0.0.3"


def engine(op, n, *args, threads=1, size="1KB"):
    return ["engine", f"--load-op-type={op}", "--load-step-id=linear", "--run-id=77", f"--load-op-limit-count={n}",
            "--item-output-path=/fixture", f"--item-data-size={size}", f"--storage-driver-limit-concurrency={threads}",
            "--output-metrics-average-period=0", *args]


@contextmanager
def names(answer, host="127.0.0.1"):
    """A DNS server. `answer` gets the name and the number of the question, and returns addresses, an error code, or
    nothing to stay silent."""
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind((host, 0))
    asked = []

    def reply(question, client, n):
        end = question.index(b"\0", 12) + 5
        name, at = [], 12
        while question[at]:
            name.append(question[at + 1:at + 1 + question[at]].decode())
            at += 1 + question[at]
        said = answer(".".join(name), n)
        if said is None:
            return
        code, addresses = (said, []) if isinstance(said, int) else (0, said)
        # The server of the domain itself answers.
        text = question[:2] + bytes([0x85, 0x80 | code]) + (1).to_bytes(2) + len(addresses).to_bytes(2) + bytes(4) + question[12:end]
        for address in addresses:
            text += b"\xc0\x0c" + bytes([0, 1, 0, 1, 0, 0, 0, 60, 0, 4]) + socket.inet_aton(address)
        try:
            server.sendto(text, client)
        except OSError:
            pass

    def serve():
        while True:
            question, client = server.recvfrom(512)
            if not question:
                return
            asked.append(time.monotonic())
            threading.Thread(target=reply, args=(question, client, len(asked) - 1), daemon=True).start()
    thread = threading.Thread(target=serve)
    thread.start()
    try:
        yield setting("dns-server", f"{host}:{server.getsockname()[1]}"), asked
    finally:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as last:
            last.sendto(b"", server.getsockname())
        thread.join()
        server.close()


def turns(name, n):
    return [f"127.0.0.{n % 3 + 1}"]


STORE = "--storage-net-node-addrs=s3.example.com"


@case
def requests_take_turns(run, work):
    r = run(engine("create", 90, ALL, TURNS))
    assert r.code == 0 and r.succeeded() == [("CREATE", 90)], r.output
    assert r.nodes("PUT") == [1, 2, 3] * 30 and r.connections("PUT") == {1: 1, 2: 1, 3: 1}, r.seen[:9]
    # Without a name, each endpoint has its own.
    assert r.hosts() == {(n, f"127.0.0.{n}") for n in (1, 2, 3)}
    assert r.summary() == ({1: 30, 2: 30, 3: 30}, (3, 87, 0, 0), None)
    ((*_, text),) = r.lines("round-robin over")
    assert text.endswith("endpoint selection round-robin over 3 destination(s), logical hostname: none (Host is the selected address)")
    r = run(engine("create", 900, ALL, TURNS, threads=8))
    nodes, (new, reused, *rest), _ = r.summary()
    assert r.code == 0 and nodes == {1: 300, 2: 300, 3: 300} and rest == [0, 0], r.output
    assert sum(r.connections("PUT").values()) == new <= 24 and max(r.connections("PUT").values()) <= 8, r.summary()


@case
def one_name_can_stand_for_all_addresses(run, work):
    r = run(engine("create", 9, ALL, TURNS, setting("hostname", "S3.Example.com.")))
    assert r.code == 0 and r.hosts() == {(n, "s3.example.com") for n in (1, 2, 3)}, (r.output, r.hosts())
    ((*_, text),) = r.lines("round-robin over")
    assert text.endswith("logical hostname: s3.example.com"), text


@case
def an_address_without_a_server_is_not_skipped(run, work):
    r = run(engine("create", 60, "--storage-net-node-addrs=127.0.0.1,127.0.0.9,127.0.0.3", TURNS))
    (row,) = r.rows()
    assert r.code == 0 and (row["CountSucc"], row["CountFail"]) == ("40", "20"), (r.output, row)
    assert r.nodes("PUT") == [1, 3] * 20 and r.summary() == ({1: 20, 9: 20, 3: 20}, (2, 38, 20, 0), None)
    errors = (r.steps[0] / "errors.log").read_text()
    assert "20 storage operations failed. First error: " in errors, errors


@case
def every_request_looks_its_address_up(run, work):
    def slowly(name, n):
        time.sleep(0.02)
        return turns(name, n)
    with names(slowly) as (server, asked):
        r = run(engine("create", 60, STORE, LOOKS, server))
    nodes, connections, (lookups, failures, (least, mean, most)) = r.summary()
    assert r.code == 0 and nodes == {1: 20, 2: 20, 3: 20} and connections == (60, 0, 0, 0), r.output
    # The looks at the bucket are not part of the step.
    assert lookups == 60 and not failures and len(asked) == len(r.seen) and 15 < least <= mean <= most, r.summary()
    assert {(host, kept) for *_, host, kept in r.seen} == {("s3.example.com", "close")}
    assert sum(r.connections().values()) == len(r.seen)
    # No metric has the time of a lookup.
    (row,) = r.rows()
    assert float(row["DurationAvg[us]"]) < 15e3 and float(row["LatencyAvg[us]"]) < 15e3, row
    (text,) = [text for *_, text in r.lines("per-request-dns for")]
    assert re.search(r"per-request-dns for s3\.example\.com:\d+ using explicit DNS server\(s\) \[127\.0\.0\.1:\d+\]$", text), text


@case
def a_failed_lookup_fails_its_operation(run, work):
    def answer(name, n):
        # The first ones are about the bucket.
        return turns(name, n) if n < 4 else {1: 3, 2: [], 3: 2, 4: None}.get(n % 6, ["127.0.0.1"])
    with names(answer) as (server, asked):
        r = run(engine("create", 60, STORE, LOOKS, server, setting("dns-timeoutMilliSec", 500)))
    (row,) = r.rows()
    nodes, connections, (lookups, failures, _) = r.summary()
    succeeded, failed = int(row["CountSucc"]), int(row["CountFail"])
    assert r.code == 0 and succeeded + failed == 60 == lookups and 35 < failed < 45, (r.output, row)
    assert set(failures) == {"NOT_FOUND", "NO_ADDRESS", "SERVER_FAILURE", "TIMEOUT"} and sum(failures.values()) == failed
    assert sum(nodes.values()) == succeeded == len(r.objects) and connections == (succeeded, 0, 0, 0)


@case
def a_late_lookup_costs_no_object_its_turn(run, work):
    objects, seen = stored(6), Counter()
    first, second, third, *_ = paths = sorted(objects)

    def answer(name, n):
        # The one for the second read of the second object, after that for the bucket.
        time.sleep(0.65 * (n == 9))
        return ["127.0.0.1"]

    def broken(_, path, *rest):
        seen[path] += 1
        return "broken" if path == third and seen[path] == 2 else None
    with names(answer) as (server, _):
        items = stages.listing(work, objects, paths, "items")
        r = run(engine("read", 12, STORE, LOOKS, server, f"--item-input-file={items}", "--load-op-recycle-mode=true", "--load-op-limit-rate=10", threads=2),
                objects=objects, damage=broken)
    # Once an object has failed, the others take turns in another way.
    assert r.code == 0 and r.custody()["failed"] == 1 and seen == dict.fromkeys(paths, 2), (r.output, seen)


@case
def a_cancelled_step_waits_for_no_lookup(run, work):
    with names(lambda name, n: turns(name, n) if n < 40 else None) as (server, asked):
        r = run(engine("create", 5000, STORE, LOOKS, server, setting("dns-timeoutMilliSec", 30000), threads=4),
                stop=lambda _: len(asked) >= 44)
    nodes, connections, (lookups, failures, _) = r.summary()
    assert r.code == 130 or r.code == 1, r.code
    assert failures == {"CANCELLED": 4} and lookups == sum(nodes.values()) + 4 and r.seconds < 10, (r.summary(), r.seconds)
    counts = r.custody()
    assert counts["failed"] == 0 and counts["accepted"] == len(r.objects) and counts["unattempted"] == 4, counts


@case
def lanes_keep_an_endpoint_unless_it_is_gone(run, work):
    # Without RDMA, its driver does the same.
    for args in [], ["--storage-driver-type=s3-rdma", "--storage-rdma-enabled=false"]:
        r = run(engine("create", 300, ALL, *args, threads=6))
        assert r.code == 0 and r.connections("PUT") == {1: 2, 2: 2, 3: 2} and not r.lines("connect to"), (r.output, r.connections())
        assert r.hosts() == {(n, f"127.0.0.{n}") for n in (1, 2, 3)}
    r = run(engine("create", 300, "--storage-net-node-addrs=127.0.0.9,127.0.0.2,127.0.0.3", threads=6))
    assert r.code == 0 and r.succeeded() == [("CREATE", 300)] and r.connections("PUT") == {2: 4, 3: 2}, (r.output, r.connections())
    ((_, level, *_, text),) = r.lines("connect to")
    assert level.strip() == "WARN" and re.search(r" 2 attempt\(s\) to connect to 127\.0\.0\.9:\d+ failed", text), text


def even(numbers, spread=1):
    """Whether all three nodes have about the same number of requests."""
    counts = Counter(numbers)
    return len(counts) == 3 and max(counts.values()) - min(counts.values()) <= spread


WHERE = ["-e", "http://127.0.0.1:PORT,http://127.0.0.2:PORT", "-e", "http://127.0.0.3:PORT"]


@case
def every_workload_takes_turns(run, work):
    args = [*WHERE, "--endpoint-selection", "round-robin", "--endpoint-hostname", "s3.example.com", "-t", "4"]
    r = run(["write", "-n", "60", "-o", "10KB", "--cleanup", *args])
    assert r.code == 0 and not r.objects and even(r.nodes("PUT")) and even(r.nodes("DELETE")), r.output
    assert {host for _, host in r.hosts()} == {"s3.example.com"}
    r = run(["read", "-n", "90", "--seed-objects", "30", "-o", "10KB", "--read-phase-pause-seconds=1", *args])
    assert r.code == 0 and even(r.nodes("GET")), r.output
    objects = stored(40)
    lists = [f"--{kind}-items-file={mixed.listing(work, objects, sorted(objects)[part], kind)}"
             for kind, part in (("read", slice(20)), ("delete", slice(20, 40)))]
    r = run(["mixed", "-d", "1s", "-o", "10KB", *lists, *args], objects=objects)
    assert r.code == 0 and even(r.nodes("GET", "PUT", "DELETE", "HEAD"), 3), r.output
    r = run(["write-verify", "-n", "60", "-o", "10KB", *args])
    assert r.code == 0 and even(r.nodes("PUT")) and even(r.nodes("GET")), r.output
    r = run(["delete", "-n", "60", "--delete-batch-size", "3", "--validate-inventory", "--verify", "--verification-timeout=1s",
             *args], storage=deletes.Storage)
    assert r.code == 0 and even(r.nodes("POST")) and even(r.nodes("PUT")) and len(set(r.nodes("HEAD"))) == 3, r.output
    # The looks at the objects have turns of their own.
    assert r.summary()[0] == {1: 7, 2: 7, 3: 6} and r.nodes("HEAD").count(1) >= 40, r.summary()


@case
def each_load_takes_its_own_turns(run, work):
    loads = [stages.load("create", 60), stages.load("read"), stages.load("delete")]
    r = run(stages.script(work, "Pipeline", loads, ALL, TURNS))
    assert r.code == 0 and not r.objects, r.output
    for i, kind in enumerate(("PUT", "GET", "DELETE")):
        assert r.summary(load=i, loads=3)[0] == {1: 20, 2: 20, 3: 20} and even(r.nodes(kind), 0), r.lines("summary:")


@case
def the_checks_of_all_buckets_take_turns(run, work):
    """First the one that is there, then the one that the step creates."""
    objects = stored(20)
    items = mixed.listing(work, objects, objects, "items")
    args = ["--load-op-limit-count=40", ALL, TURNS]
    r = run(mixed.script(work, {"get": 50, "put": 50}, {}, *args, pool=items, output="/new"), objects=objects)
    assert r.code == 0 and r.nodes("BUCKET") == [1, 2, 3], (r.output, r.nodes("BUCKET"))
    # Without turns, they all go to the first one.
    r = run(mixed.script(work, {"get": 50, "put": 50}, {}, *args[:-1], pool=items, output="/new"), objects=objects)
    assert r.code == 0 and r.nodes("BUCKET") == [1, 1, 1], (r.output, r.nodes("BUCKET"))


@case
def lists_and_ranges_take_turns_too(run, work):
    objects = stored(30)
    r = run(listing.read_verify(*WHERE, "--endpoint-selection=round-robin"), objects=objects, storage=listing.Storage)
    assert r.code == 0 and r.count["LIST"] > 0 and len(set(r.nodes("GET"))) == 3, (r.output, r.nodes("GET"))
    assert r.summary()[0] == {1: 10, 2: 10, 3: 10}, r.summary()
    # An object of each range request, which has a turn of its own if it is sent again.
    r = run(ranges.read(work, objects, "1KB", ALL, TURNS), objects=objects, storage=ranges.Storage)
    assert r.code == 0 and len(r.nodes("GET")) == 30 and even(r.nodes("GET"), 0), (r.output, r.nodes("GET"))


@case
def no_request_follows_a_late_lookup(run, work):
    objects = stored(2, 5000)
    for wait, late in (0, None), (3, 1.5):
        def answer(name, n):
            # For the bucket, both objects, and the second one again.
            if n == 3 and late:
                time.sleep(late)
            return turns(name, n) if n < 3 or late else None
        with names(answer) as (server, asked):
            r = run(ranges.read(work, objects, "1KB", STORE, LOOKS, server, "--storage-driver-limit-concurrency=1",
                                f"--load-op-wait-limit={wait}", retry=1, limits={"time": "1s"}),
                    objects=objects, storage=ranges.Storage, damage=lambda n, path: 503 if n == 2 else "")
        (row,) = ranges.Run.evidence(r)
        assert r.code == 0 and len(asked) == 4 and len(r.nodes("GET")) == 2, (r.output, r.seen)
        assert (row["accepted"], row["failed"], row["unresolved"], row["http_failures"]) == (1, 1, 0, 1), row
        assert r.summary()[2][:2] == (3, {"CANCELLED": 1}), r.summary()


@case
def an_item_that_is_refused_keeps_no_endpoint(run, work):
    objects = stored(1)
    (name,) = objects
    items = mixed.listing(work, {**objects, "/fixture/": objects[name]}, ["/fixture/", name], "items")
    with names(lambda name, n: 3 if n == 1 else turns(name, n)) as (server, asked):
        r = run(engine("read", 2, STORE, LOOKS, server, f"--item-input-file={items}", "--load-op-limit-rate=5"), objects=objects)
    (row,) = r.rows()
    assert (row["CountSucc"], row["CountFail"]) == ("1", "1") and len(r.nodes("GET")) == 1 and len(asked) == 3, (r.output, row)
    # No object has such a long name.
    objects |= {"/fixture/" + "a" * 1025: objects[name]}
    with names(turns) as (server, asked):
        r = run(deletes.delete(work, objects, 1, STORE, LOOKS, server, threads=1), objects=objects, storage=deletes.Storage)
    (row,) = r.rows()
    assert (row["CountSucc"], row["CountFail"]) == ("1", "1") and len(r.nodes("DELETE")) == 1, (r.output, row)
    # The first lookup is for the bucket, and the second one for the other object.
    assert r.nodes() == [1, 3] and len(asked) == 3, (r.seen, asked)


@case
def workers_take_their_own_turns(run, work):
    with fleet(work) as workers:
        r = run(["write", "-n", "90", "-o", "10KB", "-t", "2", "--endpoint-selection", "round-robin", *WHERE, *workers.args])
        assert r.code == 0 and even(r.nodes("PUT"), 0), (r.output, Counter(r.nodes("PUT")))
        logs = [path.read_text() for path in sorted(r.steps[0].glob("messages*.log"))]
        assert sum(text.count("round-robin summary: selections {") for text in logs) == 3, logs
        with names(turns) as (server, asked):
            r = run(["write", "-n", "90", "-o", "10KB", "-t", "2", "-e", "http://s3.example.com:PORT", "--endpoint-selection",
                     "per-request-dns", "--dns-server", server.split("=")[1], *workers.args])
        assert r.code == 0 and len(asked) == len(r.seen) and len(r.nodes("PUT")) == 90, r.output


@case
def each_worker_can_have_its_own_endpoints(run, work):
    with fleet(work, 3) as workers:
        for args, nodes in ([], {1: 3}), (["--slice-endpoints"], {1: 1, 2: 1, 3: 1}):
            r = run(["write", "-n", "90", "-o", "10KB", "-t", "1", *WHERE, *workers.args, *args])
            assert r.code == 0 and r.connections("PUT") == nodes and len(r.objects) == 90, (r.output, r.connections("PUT"))


@case
def settings_are_checked_before_any_request(run, work):
    dns = setting("dns-server", "127.0.0.1")
    for text, args in (
            ("must be default, round-robin or per-request-dns", [setting("selection", "some")]),
            ("requires per-request-dns selection", [TURNS, dns]),
            ("requires round-robin selection", [setting("hostname", "a")]),
            ("must be IPv4 addresses", [TURNS, "--storage-net-node-addrs=127.0.0.1,localhost"]),
            ("duplicate round-robin endpoint", [TURNS, "--storage-net-node-addrs=127.0.0.1,127.0.0.1"]),
            ("exactly one endpoint hostname, found 3", [LOOKS, dns, ALL]),
            ("must be a hostname, not an IP address", [LOOKS, dns]),
            ("(--dns-timeout) must be positive", [LOOKS, dns, STORE, setting("dns-timeoutMilliSec", 0)]),
            ("must be an IPv4 address with an optional port", [LOOKS, STORE, setting("dns-server", "dns.example.com")]),
            ("cannot be combined with round-robin selection", [TURNS, ALL, "--storage-net-node-slice=true"]),
            ("needs storage.driver.type=s3 without NIC Sets", [TURNS, ALL, "--storage-net-interfaces=lo"]),
            ("needs storage.driver.type=s3 without NIC Sets", [TURNS, ALL, "--storage-driver-type=s3-rdma"])):
        r = run(engine("create", 5, *args))
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)
    for op in "create", "noop":
        r = run(engine(op, 5, TURNS, "--storage-driver-type=dummy-mock"))
        assert r.code == 2 and "needs storage.driver.type=s3 without NIC Sets" in r.output, (r.code, r.output)
    for text, args in (
            ("is there twice", ["-e", "http://127.0.0.1:PORT,http://127.0.0.1:PORT", "--endpoint-selection=round-robin"]),
            ("must be IPv4 addresses", ["--endpoint-selection=round-robin", "-e", "http://localhost:PORT"]),
            ("--dns-server requires", ["--dns-server=127.0.0.1"])):
        r = run(["write", "-n", "5", *args])
        assert r.code == 2 and text in r.output and not r.seen, (text, r.code, r.output)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
