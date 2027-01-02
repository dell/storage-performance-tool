"""Compare steps whose requests go to several endpoints of v5 and the native binary.

The endpoints are ports of one server, which notes where each request comes in
and verifies its signature. Both engines have to choose the same endpoints in
the same order, name the same hosts, and say the same in the log. The DNS
server always answers with the same address.

Before its first request, each load of v5 looks at the bucket. That takes the
first turn and counts like any other request. The native check is not part of the
step, so the numbers of v5 are compared without it. v5 also gives up every
connection on which an operation failed. The native lanes keep it if the answer
was complete.
"""

import importlib.util
import re
import socket
from collections import Counter
from pathlib import Path

import verification  # Puts the directory of the next one before this one.

import endpoints  # isort: skip
from endpoints import LOOKS, TURNS, names, setting

spec = importlib.util.spec_from_file_location("steps", Path(__file__).with_name("stages.py"))
steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steps)
load = steps.load

NAME = "s3.example.com"
# What v5 waits for an answer in the case where the DNS server is silent.
PATIENCE = setting("dns-timeoutMilliSec", 200)
CASES = {}


def case(name, loads, rows, *args, answer=None, dead=None, fails=None, nodes=1, threads=1, objects=0, mode=""):
    """`answer` is that of the DNS server for the number of an operation. The endpoint with the number `dead` has no
    server. Both engines give the reason `fails` if they refuse the step."""
    CASES[name] = {"kind": "Pipeline" if len(loads) > 1 else loads[0]["load"]["op"]["type"].capitalize(),
                   "loads": loads, "rows": rows, "objects": steps.mixes.stored(objects), "limits": {}, "chance": False,
                   "mode": mode, "fails": fails, "nodes": nodes, "threads": threads, "queue": 0, "manifest": False,
                   "args": args, "answer": answer, "dead": dead}


def found(n):
    return ["SELF"]


def troubled(n):
    """There is no such name, or it has no address, or the server has a problem."""
    return {1: 3, 2: [], 3: 2}.get(n % 5, ["SELF"])


case("turns", [load("create", 90)], [90], TURNS)
case("turns-with-a-name", [load("create", 90)], [90], TURNS, setting("hostname", "S3.Example.com"))
case("turns-of-many-lanes", [load("create", 900)], [900], TURNS, threads=8)
case("turns-of-each-load", [load("create", 90), load("read"), load("delete")], [90] * 3, TURNS, threads=4)
case("turns-on-workers", [load("create", 180)], [180], TURNS, nodes=2)
case("turns-without-a-server", [load("create", 90)], [60], TURNS, dead=1)
case("refused-writes", [load("create", 90)], [60], TURNS, mode="refuse-some")
case("lanes-keep-their-endpoint", [load("create", 90)], [90], threads=3)
case("lookups", [load("create", 60)], [60], LOOKS, answer=found)
case("lookups-of-many-lanes", [load("create", 300)], [300], LOOKS, answer=found, threads=8)
case("lookups-of-each-load", [load("create", 60), load("read"), load("delete")], [60] * 3, LOOKS, answer=found)
case("lookups-on-workers", [load("create", 100)], [100], LOOKS, answer=found, nodes=2)
case("lookups-that-fail", [load("create", 100)], [40], LOOKS, answer=troubled)
case("no-answer", [load("create", 4)], [0], LOOKS, PATIENCE, answer=lambda n: None)
for name, reason, *args in (
        ("unknown-selection", "must be default, round-robin or per-request-dns", setting("selection", "some")),
        ("name-without-turns", "requires round-robin selection", setting("hostname", NAME)),
        ("server-without-lookups", "requires per-request-dns selection", TURNS, setting("dns-server", "127.0.0.1")),
        ("sliced-turns", "cannot be combined with round-robin selection", TURNS, "--storage-net-node-slice=true"),
        ("names-for-turns", "must be IPv4 addresses", TURNS, f"--storage-net-node-addrs={NAME}"),
        ("the-same-twice", "round-robin endpoint in storage.net.node.addrs", TURNS, "--storage-net-node-addrs=192.0.2.1,192.0.2.1"),
        ("several-names", "exactly one endpoint hostname, found 3", LOOKS)):
    case(name, [load("create", 5)], None, *args, fails=reason)


class Ports(endpoints.Nodes):
    """One server with three ports."""

    def places(self):
        return [(self.server_address[0], 0)] * 2

    def ports(self):
        return [self.server_port, *(other.getsockname()[1] for other in self.others)]

    def number(self, address, port):
        return self.ports().index(port)


class Missing(Exception):
    pass


class Pair(steps.Pair):
    handler = type("Handler", (endpoints.Seen, steps.mixes.mixed.Storage), {})
    service = Ports

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def target(self, server):
        ports, dead = server.ports(), self.case["dead"]
        if dead is not None:
            # A port that is free, and that nobody else gets while this socket has it.
            self.free = socket.socket()
            self.free.bind((self.options.gateway, 0))
            ports[dead] = self.free.getsockname()[1]
        self.ports = ports
        if LOOKS in self.case["args"] and self.case["answer"]:
            addresses = [f"--storage-net-node-addrs={NAME}", f"--storage-net-node-port={ports[0]}"]
        else:
            addresses = ["--storage-net-node-addrs=" + ",".join(f"{self.options.gateway}:{port}" for port in ports)]
        given = {arg.split("=")[0] for arg in self.case["args"]}
        return [*(arg for arg in addresses if arg.split("=")[0] not in given), *self.case["args"], *self.dns]

    def engine(self, native):
        self.is_native = native
        answer = self.case["answer"]
        if not answer:
            self.dns = []
            return super().engine(native)
        own = {"SELF": self.options.gateway}
        # The first questions are about the bucket.
        before = 1 if native else 2

        def reply(name, n):
            said = answer(n - before) if n >= before else ["SELF"]
            return [own.get(address, address) for address in said] if isinstance(said, list) else said
        with names(reply, self.options.gateway) as (server, asked):
            self.dns = [server]
            found = super().engine(native)
            # However often they look at the bucket.
            found["questions"] = len(asked) - self.checks
        return found

    def balance(self, server, found):
        if self.case["rows"] == [0] and not self.is_native and not any(
                step.get("metrics.total.csv") for step in found["steps"].values()):
            raise Missing
        super().balance(server, found)

    def asked(self, server):
        found = super().asked(server)
        seen, one = server.seen, self.case["threads"] == 1 and self.case["nodes"] == 1
        self.checks = sum(kind == "BUCKET" for kind, *_ in seen)
        turns = TURNS in self.case["args"]
        for kind in sorted({entry[0] for entry in seen} - {"BUCKET"}):
            nodes = [node for entry, node, *_ in seen if entry == kind]
            if turns and one and self.case["dead"] is None:
                found[f"{kind} order"] = [(node - (not self.is_native)) % 3 for node in nodes]
            else:
                found[f"{kind} share"] = Counter(nodes) if turns else set(nodes)
        found["hosts"] = sorted({(node, host) for _, node, _, host, _ in seen})
        found["kept"] = sorted({kept or "" for *_, kept in seen if kept != "keep-alive"})
        if one and not self.case["mode"]:
            found["connections"] = len({client for kind, _, client, *_ in seen if kind != "BUCKET"})
        return found

    def step(self, step, places):
        found = super().step(step, places)
        logs = sorted(step.glob("messages*.log"))
        lines = [line.split(" | ", 4) for log in logs for line in log.read_text().splitlines() if "selection" in line]
        # There is no log of the other workers of v5.
        found["selection"] = sorted(map(self.said, lines) if self.case["nodes"] == 1 else {*map(self.said, lines)})
        return found

    def said(self, line):
        text = f"{line[1].strip()} {line[-1]}"
        # This port is not one of TCP, and can have the number of one of them.
        text = re.sub(r"(explicit DNS server\(s\) \[)/?([\d.]+):\d+", r"\1\2:PORT", text)
        for i, port in enumerate(self.ports):
            text = re.sub(rf":{port}\b", f":PORT{i}", text)
        text = re.sub(r"(min/mean/max=)[\d./]+", r"\1TIMES", text)
        text = re.sub(r"(?<=selections \{)[^}]*", self.selections, text)
        if not self.is_native:
            text = re.sub(r"\b(new|closed|DNS lookups)=(\d+)", lambda found: f"{found[1]}={int(found[2]) - 1}", text)
        # How many connections several lanes need is a matter of chance.
        return text if self.case["threads"] == 1 and not self.case["mode"] else re.sub(r"(new|reused|closed)=\d+", r"\1=N", text)


    def selections(self, found):
        counts = Counter({name: int(n) for name, n in (entry.split("=") for entry in found[0].split(", ") if entry)})
        if not self.is_native:
            counts[f"{self.options.gateway}:PORT0"] -= 1
        return ", ".join(f"{name}={n}" for name, n in sorted(counts.items()) if n)


def compare(options, name, top):
    for again in range(1, 6):
        pair = Pair(options, name, top / f"{name}-{again}")
        try:
            java, java_output = pair.engine(False), pair.output + pair.log
            break
        except Missing:
            # v5 can end such a step without a result.
            if again == 5:
                raise
            print(f"{name}: v5 wrote no result, once more", flush=True)
    native, native_output = pair.engine(True), pair.output + pair.log
    if pair.case["rows"] == [0]:
        assert native["failed"]
        native["failed"] = False  # In v5 a step without any success does not fail.
    found = [text for _, text in verification.differences(java, native)]
    fails = pair.case["fails"]
    if java["failed"] != bool(fails):
        found.append(f"Java: expected {'a' if fails else 'no'} failure")
    found += [f"{who}: the reason is not {fails!r}" for who, output in (("Java", java_output), ("native", native_output))
              if fails and fails not in output]
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
