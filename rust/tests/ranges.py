"""Reads of a part of each object, run by the unmodified binary against a loopback S3 server.

The server notes the range of every request and can answer with something
else. `range.read.csv` has to be what the server counted.
"""

import csv
import json
import ssl
import subprocess
import time
from collections import Counter

import integrity
import stages
from integrity import fleet, stored
from mixed import listing
from rdma_integrity import prepare
from stages import file, limited, listed, load, script, weighted

RANGE = "range.read.csv"
NUMBERS = ("size alignment selected accepted failed unattempted unresolved terminal_results generator_buffered "
           "driver_queued in_flight attempted requests_sent successful_bytes local_selection_errors http_failures "
           "response_validation_failures transport_failures http_attempt_failures "
           "response_validation_attempt_failures transport_attempt_failures failed_received_bytes "
           "unresolved_received_bytes").split()
# Four lanes share the last objects of a list that starts again. Until the first
# read of an object fails, the others can begin one of it too: all of them on the
# very last object, one less on the one before it, and so on.
AT_ONCE = 3 + 2 + 1


class Storage(stages.Storage):
    def do_GET(self):
        wanted = self.headers.get("Range")
        if wanted is None:
            return super().do_GET()
        assert wanted.startswith("bytes=") and "," not in wanted, wanted
        first, last = map(int, wanted.removeprefix("bytes=").split("-"))
        path, server = self.target()[0], self.server
        with server.lock:
            server.count["RANGE"] += 1
            number = server.count["RANGE"]
            server.log.append(("RANGE", path, (first, last, time.monotonic())))
            data = server.objects[path][-1][1] if path in server.objects else None
        if data is None:
            return self.reply(404, b"<Error/>")
        kind = server.damage(number, path) if server.damage else ""
        if kind == "slow":
            time.sleep(0.02)
        elif isinstance(kind, int):
            return self.reply(kind, b"<Error/>")
        if first >= len(data):
            return self.reply(416, b"<Error/>")
        part = data[first:last + 1]
        name = f"bytes {first}-{first + len(part) - 1}/{len(data)}"
        if kind == "whole":
            return self.reply(200, data)
        if kind == "cut":
            # Half of it, and then the end of the connection.
            self.close_connection = True
            return self.reply(206, part[:len(part) // 2], [("Content-Range", name)], len(part))
        names = {"none": [], "twice": [name, name], "other": [f"bytes {first + 1}-{last + 1}/{len(data)}"],
                 "unknown": [f"bytes {first}-{last}/*"]}.get(kind, [name])
        headers = [("Content-Range", name) for name in names]
        if kind == "parts":
            headers.append(("Content-Type", "multipart/byteranges; boundary=x"))
        if kind == "short":
            part = part[:-1]
        if kind == "chunked":
            self.send_response(206)
            for header in [*headers, ("Transfer-Encoding", "chunked")]:
                self.send_header(*header)
            self.end_headers()
            return self.wfile.write(f"{len(part):x}\r\n".encode() + part + b"\r\n0\r\n\r\n")
        self.reply(206, part, headers)


class Run(stages.Run):
    storage = Storage

    def ranges(self):
        """What the server was asked for."""
        return [(path, *span[:2]) for kind, path, span in self.log if kind == "RANGE"]

    def evidence(self, step=-1, name=RANGE):
        """The rows of the evidence, once they agree with the other files."""
        assert self.steps, self.output
        totals, step = self.rows(step), self.steps[step]
        with (step / name).open(newline="") as f:
            rows = list(csv.DictReader(f))
        for row in rows:
            for key in NUMBERS:
                row[key] = int(row[key])
            assert row["schema_version"] == "1" and row["overflow"] == "false", row
            assert row["mode"] == ("fixed" if row["fixed_offset_present"] == "true" else "random"), row
            assert (row["fixed_offset"] == "") == (row["mode"] == "random"), row
            assert row["selected"] == sum(row[key] for key in ("accepted", "failed", "unattempted", "unresolved")), row
            assert row["terminal"] == ("true" if not row["unresolved"] else "false"), row
            assert row["terminal_results"] == row["accepted"] + row["failed"], row
            assert row["attempted"] == row["terminal_results"] + row["unresolved"], row
            assert row["failed"] == sum(row[key] for key in ("local_selection_errors", "http_failures", "transport_failures",
                                                             "response_validation_failures")), row
            assert row["successful_bytes"] == row["accepted"] * row["size"], row
        if name != RANGE:
            return rows
        for context in {row["context_index"] for row in rows}:
            sums = [sum(row[key] for row in rows if row["context_index"] == context)
                    for key in ("accepted", "failed", "successful_bytes")]
            total = totals[int(context)]
            assert [int(total[key]) for key in ("CountSucc", "CountFail", "Size")] == sums, (total, rows)
        if not any(row["unresolved"] for row in rows):
            assert sum(row["requests_sent"] for row in rows) == self.count["RANGE"], (rows, self.count)
        return rows


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def ranged(size, count=0, *, offset=None, align=None, retry=None, **item):
    """A load that reads ranges."""
    settings = load("read", count, **item)
    values = {"size": size, "offset": offset, "align": align}
    op = settings["load"]["op"]
    op["read"] = {"range": {key: value for key, value in values.items() if value is not None}}
    if retry is not None:
        op |= {"retry": True, "retryLimit": retry}
    return settings


def again(settings):
    settings["load"]["op"]["recycle"] = {"mode": True}
    return settings


def alone(work, settings, *args, limits=None, **more):
    """A step of only one load."""
    config = {"load": {"step": {"id": "several", "limit": limits or {}}, **settings["load"]},
              "item": {"data": {"size": "10KB"}, **settings["item"]}, **more}
    source = work.with_name(work.name + ".js")
    source.write_text(f"Load.config({json.dumps(config)}).run();\n")
    return ["engine", f"--run-scenario={source}", "--run-id=77", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args]


def read(work, objects, size, *args, repeat=False, limits=None, names=None, **settings):
    """A step that reads a range of each listed object."""
    items = file(listing(work, objects, names or sorted(objects), "items"))
    settings = ranged(size, input=items, **settings)
    return alone(work, again(settings) if repeat else settings, *args, limits=limits)


@case
def every_read_draws_its_own_range(run, work):
    objects = stored(300, 20000)
    r = run(read(work, objects, "4KB", align="512", output=file(work.with_name(work.name + "-out.csv"))), objects=objects)
    (row,) = r.evidence()
    assert r.code == 0 and row["accepted"] == row["requests_sent"] == 300 and row["size"] == 4096, (r.output, row)
    assert (row["mode"], row["alignment"], row["step_id"], row["worker_id"]) == ("random", 512, "several", "0"), row
    assert Counter(path for path, *_ in r.ranges()) == dict.fromkeys(objects, 1)
    assert all(last - first == 4095 and first % 512 == 0 and last < len(objects[path][-1][1])
               for path, first, last in r.ranges())
    # From the first to the last place, without a favorite.
    starts = Counter(first // 512 for _, first, _ in r.ranges())
    assert min(starts) <= 1 and max(starts) >= 30 and max(starts.values()) < 30, starts
    # The next step needs the size of the object and not that of the range.
    out = work.with_name(work.name + "-out.csv")
    with out.open(newline="") as f:
        assert {row[0]: int(row[2]) for row in csv.reader(f)} == {key: len(v[-1][1]) for key, v in objects.items()}
    assert (r.steps[0] / "range.read.node-000.csv").read_text() == (r.steps[0] / RANGE).read_text()


@case
def a_fixed_range_is_the_same_for_all(run, work):
    objects = stored(20, 10000)
    for size, offset in (("1000", "0"), ("1", "9999"), ("10000", 0), (1000, 9000)):
        r = run(read(work, objects, size, offset=offset, align=1), objects=objects)
        (row,) = r.evidence()
        assert r.code == 0 and (row["mode"], row["fixed_offset"]) == ("fixed", str(offset)), (r.output, row)
        assert {(first, last) for _, first, last in r.ranges()} == {(int(offset), int(offset) + int(size) - 1)}
    # It can be after the end of some objects.
    r = run(read(work, objects, "10", offset="10000"), objects=objects)
    (row,) = r.evidence()
    assert r.code == 0 and row["failed"] == 10 and row["http_failures"] == 1, (r.output, row)
    assert row["response_validation_failures"] == 9 and row["accepted"] == 10, row


@case
def an_object_without_such_a_range_is_not_requested(run, work):
    objects = stored(5, 100) | {"/fixture/small": [("", b"x" * 50, {})], "/fixture/empty": [("", b"", {})]}
    r = run(read(work, objects, "100"), objects=objects)
    (row,) = r.evidence()
    assert r.code == 0 and (row["accepted"], row["local_selection_errors"]) == (5, 2), (r.output, row)
    assert row["requests_sent"] == 5 and row["transport_attempt_failures"] == 0, row
    assert r.ranges().count(("/fixture/o000", 0, 99)) == 1, r.ranges()
    # A list of them is not over in no time, and keeps nothing busy.
    many = {f"/fixture/o{i:04}": [("", b"x" * 50, {})] for i in range(1000)}
    started = time.monotonic()
    for repeat in (False, True):
        r = run(read(work, many, "100", repeat=repeat, limits={"time": "30s"}), objects=many)
        (row,) = r.evidence()
        assert r.code == 1 and 1000 <= row["local_selection_errors"] == row["selected"] <= 1000 + AT_ONCE, (r.output, row)
    assert 2 < time.monotonic() - started < 20


@case
def only_an_exact_answer_counts(run, work):
    objects = stored(4, 5000)
    kinds = {"whole": 0, "none": 0, "twice": 0, "other": 0, "parts": 0, "short": 999}
    for kind, most in kinds.items():
        r = run(read(work, objects, "1000", retry=3), objects=objects, damage=lambda n, path: kind if path[-1] == "1" else "")
        (row,) = r.evidence()
        assert r.code == 0 and row["accepted"] == 3, (kind, r.output)
        # It would be as wrong the next time.
        assert row["response_validation_failures"] == row["response_validation_attempt_failures"] == 1, (kind, row)
        assert row["requests_sent"] == 4 and row["failed_received_bytes"] <= most, (kind, row)
    for kind in ("unknown", "chunked"):
        r = run(read(work, objects, "1000"), objects=objects, damage=lambda n, path: kind)
        assert r.code == 0 and r.evidence()[0]["accepted"] == 4, (kind, r.output)


@case
def a_read_is_repeated_as_configured(run, work):
    objects = stored(6, 5000)

    def first(kind):
        seen = set()
        return lambda n, path: "" if path in seen else seen.add(path) or kind
    for kind, column in ((503, "http"), (500, "http"), ("cut", "transport")):
        r = run(read(work, objects, "1000", retry=2), objects=objects, damage=first(kind))
        (row,) = r.evidence()
        assert r.code == 0 and row["accepted"] == 6 and row["failed"] == 0, (r.output, row)
        # Each of them asks for the same range again.
        assert len(r.ranges()) == row["requests_sent"] == 12 and len(set(r.ranges())) == 6, r.ranges()
        assert row[f"{column}_attempt_failures"] == 6 and row["failed_received_bytes"] == (3000 if kind == "cut" else 0), row
    for kind, retry, sent in ((503, 2, 18), (503, None, 6), (507, 2, 6), (403, 2, 6)):
        r = run(read(work, objects, "1000", retry=retry), objects=objects, damage=lambda n, path: kind)
        (row,) = r.evidence()
        assert r.code == 1 and row["http_failures"] == 6, (r.output, row)
        assert row["requests_sent"] == row["http_attempt_failures"] == sent, (kind, retry, row)


@case
def an_object_that_cannot_be_read_is_not_repeated(run, work):
    objects = stored(20, 5000)
    gone = sorted(objects)[3:8]
    left = {path: v for path, v in objects.items() if path not in gone}
    for limits in ({"count": 200}, {"time": "1s"}):
        count, limits = limits.pop("count", 0), limits
        r = run(read(work, objects, "1000", repeat=True, limits=limits, count=count, retry=3), objects=left)
        (row,) = r.evidence()
        assert r.code == 0 and row["http_failures"] == len(gone) == row["http_attempt_failures"], (r.output, row)
        asked = Counter(path for path, *_ in r.ranges())
        assert all(asked[path] == 1 for path in gone), asked
        assert f"{len(gone)} of {len(objects)} objects were not used again" in (r.steps[-1] / "messages.log").read_text(), r.output
        counts = [asked[path] for path in left]
        assert min(counts) > 5 and max(counts) - min(counts) <= 2, asked
        assert row["selected"] == (count or row["selected"]), row
    # Without any object that can be read, the load ends.
    r = run(read(work, objects, "1000", repeat=True, limits={"time": "20s"}), objects={})
    (row,) = r.evidence()
    assert r.code == 1 and 20 <= row["failed"] == len(r.ranges()) <= 20 + AT_ONCE, (r.output, row)


@case
def nothing_waits_when_no_object_is_left(run, work):
    # Every lane has a turn for its next request, the last after an hour.
    r = run(read(work, stored(1), "1000", "--load-op-limit-rate=0.001", repeat=True, count=100), objects={})
    (row,) = r.evidence()
    assert r.code == 1 and row["failed"] == len(r.ranges()) == 1, (r.output, row)


@case
def a_read_that_waits_for_its_next_request_has_failed(run, work):
    objects = stored(2, 5000)
    for more in ([], ["--storage-net-interfaces=lo"]):
        r = run(read(work, objects, "1000", "--storage-driver-limit-concurrency=1", "--load-op-wait-limit=0",
                     "--load-op-limit-rate=1.5", *more, retry=2, limits={"time": "1s"}),
                objects=objects, damage=lambda n, path: 503 if n == 2 else "")
        (row,) = r.evidence()
        assert r.code == 0 and len(r.ranges()) == 2, r.output
        assert (row["accepted"], row["failed"], row["unresolved"], row["http_failures"]) == (1, 1, 0, 1), row


@case
def one_of_several_loads_fails_the_same_way(run, work):
    objects = stored(4, 5000)
    items = file(listing(work, objects, sorted(objects), "items"))
    reads = lambda: limited(ranged("1000", retry=2, input=items), rate=1.5)
    heavy = reads()
    heavy["load"]["op"]["weight"] = 1
    for kind, loads in (("Pipeline", [reads(), load("read")]), ("Weighted", [heavy, weighted("create", 1, 1)])):
        for more in ([], ["--storage-net-interfaces=lo"]):
            r = run(script(work, kind, loads, "--storage-driver-limit-concurrency=1", "--load-op-wait-limit=0", *more, limits={"time": "1s"}),
                    objects=objects, damage=lambda n, path, *whole: 503 if n == 2 and not whole else None)
            (row,) = r.evidence()
            assert r.code == 0 and len(r.ranges()) == 2, (kind, r.output)
            assert (row["accepted"], row["failed"], row["unresolved"], row["http_failures"]) == (1, 1, 0, 1), (kind, row)


@case
def no_request_follows_when_no_object_is_left(run, work):
    for more in ([], ["--storage-net-interfaces=lo"]):
        r = run(read(work, stored(1), "1000", "--load-op-limit-rate=2", *more, repeat=True, count=100, retry=2), objects=stored(1),
                damage=lambda n, path: time.sleep(0.7) or 503 if n == 1 else 404)
        (row,) = r.evidence()
        # The second read finds out that the object is gone.
        assert r.code == 1 and len(r.ranges()) == row["requests_sent"] == 2, (r.output, row)
        assert row["http_failures"] == row["http_attempt_failures"] == 2, row


@case
def an_object_that_cannot_exist_is_not_requested(run, work):
    objects = stored(1, 5000)
    names = [*objects, "/fixture/" + "k" * 1025, "/fixture/"]
    items = work.with_name(work.name + "-items.csv")
    items.write_text("".join(f"{name},0,5000,0/0\n" for name in names))
    for more in ([], ["--storage-net-interfaces=lo"]):
        r = run(alone(work, ranged("1000", input=file(items), retry=2), *more), objects=objects)
        (row,) = r.evidence()
        assert r.code == 0 and row["requests_sent"] == r.count["GET"] + r.count["RANGE"] == 1, (r.output, row, r.count)
        assert (row["local_selection_errors"], row["transport_attempt_failures"]) == (2, 0), row
        if more:
            (end,) = [row for row in csv.DictReader((r.steps[-1] / "nic.paths.csv").open(newline="")) if row["row"] == "end"]
            assert (end["succeeded"], end["failed"]) == ("1", "0"), end


@case
def only_the_object_of_an_endless_read_is_not_listed(run, work):
    objects, out = stored(2), work.with_name(work.name + "-out.csv")
    for more in ([], ["--storage-net-interfaces=lo"]):
        out.unlink(missing_ok=True)
        r = run(read(work, objects, "1000", "--storage-driver-limit-concurrency=1", "--load-op-wait-limit=1", *more,
                     repeat=True, limits={"size": 1000}, output=file(out)),
                objects=objects, damage=lambda n, _: time.sleep(2.5) if n == 2 else None)
        custody = json.loads((r.steps[-1] / "custody.json").read_text())
        assert r.code == 1 and len(r.ranges()) == 2 and custody["unresolved"] == custody["listed"] == 1, (r.output, custody)
        assert listed(out) == sorted(objects)[:1], listed(out)


@case
def the_rate_limit_is_for_requests(run, work):
    objects = stored(30, 5000)
    r = run(read(work, objects, "1000", "--load-op-limit-rate=50", retry=1), objects=objects, damage=lambda n, path: 503)
    (row,) = r.evidence()
    assert r.code == 1 and row["requests_sent"] == 60, (r.output, row)
    times = [span[2] for kind, _, span in r.log if kind == "RANGE"]
    assert 1.1 < times[-1] - times[0] < 4, times[-1] - times[0]


@case
def steps_that_cannot_work_are_refused(run, work):
    objects = stored(3, 5000)
    items = file(listing(work, objects, sorted(objects), "items"))
    size = {"load": {"op": {"read": {"range": {"size": "1KB"}}}}}
    create = load("create", 5)
    create["load"]["op"]["read"] = size["load"]["op"]["read"]
    retry = load("read", input=items)
    retry["load"]["op"] |= {"retry": True}
    for settings, more, reason in (
        (create, [], "load.op.read.range needs load.op.type=read"),
        (ranged("1KB", input=items), ["--storage-integrity-mode=metadata"], "needs storage.integrity.mode=none"),
        (ranged("1KB", input=items), ["--storage-driver-type=dummy-mock"], "needs storage.driver.type=s3"),
        (ranged("1KB", input=items), ["--storage-net-timeoutMilliSec=0"], "needs a positive storage.net.timeoutMilliSec"),
        (ranged("0", input=items), [], "the size has to be positive"),
        (ranged("1.5KB", input=items), [], "the size has to be a whole number"),
        (ranged(None, offset="5", input=items), [], "need a size"),
        (ranged("10", offset="5", align="2", input=items), [], "a multiple of the alignment"),
        (ranged("10", offset="9223372036854775807", input=items), [], "exceeds 2^63-1"),
        (retry, [], "unsupported native setting /load/op/retry"),
        (ranged("1KB", input=items, retry=-1), [], "load.op.retryLimit needs a whole number that is not negative"),
    ):
        r = run(alone(work, settings, *more), objects=objects)
        assert r.code == 1 and reason in r.output and not r.log, (reason, r.output)


@case
def an_interrupted_step_accounts_for_all_reads(run, work):
    objects = stored(50, 5000)
    started = lambda server: server.count["RANGE"] > 20
    for kind, limit in (("slow", 0), (503, 10 ** 9)):
        r = run(read(work, objects, "1000", repeat=True, limits={"time": "60s"}, retry=limit), objects=objects, damage=lambda n, path: kind, stop=started)
        (row,) = r.evidence()
        assert r.code == 1 and "run cancelled" in r.output, r.output
        assert row["accepted" if kind == "slow" else "http_attempt_failures"] > 10 and row["unresolved"] == 0, row
    assert row["requests_sent"] == r.count["RANGE"], row


@case
def paths_count_every_request(run, work):
    objects = stored(40, 5000)
    for damage, failed in ((None, 0), (lambda n, path: 503 if n <= 10 else "cut" if n <= 20 else "", 20)):
        r = run(read(work, objects, "1000", "--storage-net-interfaces=lo", retry=20), objects=objects, damage=damage)
        (row,) = r.evidence()
        assert r.code == 0 and row["accepted"] == 40 and row["requests_sent"] == 40 + failed, (r.output, row)
        with next(r.steps[0].glob("nic.paths.*csv")).open(newline="") as f:
            end = next(row for row in csv.DictReader(f) if row["row"] == "end")
        assert (int(end["succeeded"]), int(end["failed"]), int(end["bytes"])) == (40, failed, 40000), end


@case
def a_path_forgets_a_connection_that_comes_too_late(run, work):
    """The step ends while the second object waits for the connection of its next request."""
    names = [str(work.with_name(f"{work.name}.{part}")) for part in ("crt", "key")]
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes", "-days", "2",
                    "-subj", "/CN=fixture", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-addext", "basicConstraints=critical,CA:FALSE", "-out", names[0], "-keyout", names[1]],
                   check=True, capture_output=True, timeout=20)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(*names)
    opened = []

    class Late(Storage):
        def setup(self):
            opened.append(time.monotonic())
            # One connection looks for the bucket, and one reads both objects. The next one has no answer.
            self.late = len(opened) == 3
            if not self.late:
                self.request = context.wrap_socket(self.request, server_side=True, do_handshake_on_connect=False)
            super().setup()

        def handle(self):
            time.sleep(2) if self.late else super().handle()
    objects = stored(2, 5000)
    # Without time to end it, the engine drops the read.
    for wait in (5, 0):
        opened.clear()
        r = run(read(work, objects, "1000", "--storage-net-interfaces=lo", "--storage-net-ssl-enabled=true",
                     "--storage-driver-limit-concurrency=1", f"--load-op-wait-limit={wait}", retry=1, repeat=True, limits={"time": "1s"}),
                objects=objects, damage=lambda n, path: "cut" if n == 2 else "", storage=Late, env={"SSL_CERT_FILE": names[0]})
        assert "1 of 2 objects were not used again" in (r.steps[0] / "messages.log").read_text(), (wait, r.output)
        (row,) = r.evidence()
        assert r.code == 0 and len(opened) == 3 and r.seconds < 4, (wait, r.output, opened)
        assert (row["accepted"], row["failed"], row["unresolved"], row["transport_failures"]) == (1, 1, 0, 1), row
        with next(r.steps[0].glob("nic.paths.*csv")).open(newline="") as f:
            end = next(row for row in csv.DictReader(f) if row["row"] == "end")
        assert [end[key] for key in ("attempts", "succeeded", "failed", "interrupted", "complete")] == ["2", "1", "1", "0", "true"], end


@case
def a_range_can_be_one_of_several_loads(run, work):
    for more in ([], ["--storage-net-interfaces=lo"]):
        loads = [load("create", 60), ranged("1KB"), ranged("10", offset="0", output=file(work.with_name("left.csv"))), load("delete")]
        r = run(script(work, "Pipeline", loads, *more))
        assert r.code == 0 and r.succeeded() == [("CREATE", 60), ("READ", 60), ("READ", 60), ("DELETE", 60)], r.output
        rows = r.evidence()
        assert [(row["context_index"], row["mode"], row["size"]) for row in rows] == [("1", "random", 1024), ("2", "fixed", 10)]
        objects = stored(20, 5000)
        items = file(listing(work, objects, sorted(objects), "items"))
        loads = [again(weighted("read", 1, 100, input=items)), weighted("create", 1, 100)]
        loads[0]["load"]["op"]["read"] = {"range": {"size": "1KB"}}
        r = run(script(work, "Weighted", loads, *more), objects=objects)
        assert r.code == 0 and r.succeeded() == [("READ", 100), ("CREATE", 100)], r.output
        (row,) = r.evidence()
        assert row["context_index"] == "0" and row["accepted"] == 100, row


@case
def the_command_reads_ranges_of_what_it_seeds(run, work):
    args = ["read", "--seed-objects", "9", "-o", "10KB", "-n", "30", "-t", "4", "--cleanup", "--read-phase-pause-seconds", "1",
            "--range-size", "1KiB", "--range-align", "512"]
    r = run(args)
    (row,) = r.evidence(1)
    assert r.code == 0 and r.count["PUT"] == r.count["DELETE"] == 9 and not r.objects, (r.output, r.count)
    assert (row["mode"], row["size"], row["alignment"], row["accepted"]) == ("random", 1024, 512, 30), row
    assert not any((r.steps[i] / RANGE).exists() for i in (0, 2)), r.steps
    # What the read phase cannot do is known before the first object exists.
    for more in ("storage.net.timeoutMilliSec=0", "storage.net.http.read.metadata.only=true"):
        r = run([*args, "--engine-override", more])
        assert r.code == 2 and not r.log, (more, r.code, r.output)


@case
def workers_read_their_own_objects(run, work):
    objects = stored(41, 5000)
    gone = sorted(objects)[20]
    left = {path: v for path, v in objects.items() if path != gone}
    seen = set()

    def damage(number, path):
        # The first request for each of nine objects fails.
        first = path not in seen
        seen.add(path)
        return 503 if first and path in sorted(objects)[:9] else ""
    with fleet(work) as workers:
        for more in ([], ["--storage-net-interfaces=lo"]):
            seen.clear()
            r = run(read(work, objects, "1000", *more, *workers.args, retry=2), objects=left, damage=damage)
            rows = r.evidence()
            assert r.code == 0 and [row["worker_id"] for row in rows] == ["0", "1", "2"], (r.output, rows)
            assert sorted(row["selected"] for row in rows) == [13, 14, 14], rows
            assert sum(row["http_failures"] for row in rows) == 1 and len(r.ranges()) == 50, rows
            assert Counter(path for path, *_ in r.ranges()).keys() == objects.keys()
            parts = [r.evidence(name=f"range.read.node-{i:03}.csv") for i in range(3)]
            assert [row for part in parts for row in part] == rows
        # One of them has nothing to do.
        r = run(read(work, objects, "1000", *workers.args, names=sorted(objects)[:2]), objects=objects)
        rows = r.evidence()
        assert r.code == 0 and [row["selected"] for row in rows] == [1, 1, 0] and len(r.ranges()) == 2, (r.output, rows)
        loads = [load("create", 30), ranged("1KB"), ranged("10", offset="0"), load("delete")]
        r = run(script(work, "Pipeline", loads, *workers.args))
        rows = r.evidence()
        assert r.code == 0 and r.succeeded() == [("CREATE", 30), ("READ", 30), ("READ", 30), ("DELETE", 30)], r.output
        assert [(row["worker_id"], row["context_index"]) for row in rows] == [(w, c) for w in "012" for c in "12"], rows


@case
def a_lost_worker_leaves_the_rows_of_the_others(run, work):
    objects = stored(300, 5000)
    with fleet(work) as workers:
        r = run(read(work, objects, "1000", *workers.args), objects=objects, damage=lambda n, path: "slow",
                stop=lambda server: server.count["RANGE"] > 50, act=workers.kill_one)
    names = {path.name for path in r.steps[0].glob("range.read*")}
    assert r.code == 1 and len(names) == 2 and RANGE not in names, (r.output, names)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
