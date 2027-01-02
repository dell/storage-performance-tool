"""Settings of a load that say what it does about failures, at its end and with its list.

The server fails in the way that a case wants, for each attempt of an operation. So it knows how often SPT has tried each
of them, and the evidence of the step has to say the same.
"""

import csv
import json
import time
import zlib
from collections import Counter
from urllib.parse import parse_qs, urlsplit

import data
import deletes
import endpoints
import integrity
import options
import stages
from aws import by_sdk
from data import engine, names, on, rows
from integrity import fleet
from rdma_integrity import ENGINE, fake, prepare
from stages import file, limited, load, repeated

NIC = "--storage-net-interfaces=lo"
TURNS = ["--storage-net-endpoint-selection=round-robin", endpoints.ALL]


class Faults:
    """`what(method, path, number)` says what happens to an attempt, from 0, of a request about an object: a status, "cut"
    for a connection that closes, the seconds that it takes, or `late(status)` if it takes effect before that."""

    def __init__(self, what):
        self.what, self.seen = what, Counter()

    def attempts(self, method):
        return {path: n for (kind, path), n in self.seen.items() if kind == method}


class late(int):
    pass


class Faulty:
    def parse_request(self):
        self.late = None
        if not super().parse_request():
            return False
        path, mode = self.target()[0], self.server.mode
        if not isinstance(mode, Faults) or path.count("/") < 2:
            return True
        with self.server.lock:
            number = mode.seen[self.command, path]
            mode.seen[self.command, path] += 1
        wrong = mode.what(self.command, path, number)
        if wrong is None:
            return True
        if isinstance(wrong, late):
            self.late = int(wrong)
            return True
        if isinstance(wrong, float):
            time.sleep(wrong)
            return True
        self.rfile.read(int(self.headers["Content-Length"] or 0))
        if wrong == "cut":
            self.close_connection = True
        else:
            self.reply(wrong, b"" if self.command == "HEAD" else b"<Error><Code>Fixture</Code></Error>")
        return False

    def reply(self, status, *more, **settings):
        if self.late:
            return super().reply(self.late)
        super().reply(status, *more, **settings)


class Run(data.Run):
    storage = type("Storage", (Faulty, data.Storage), {})


class Chosen(data.Told, endpoints.Run):
    """The server has three addresses."""

    def __init__(self, *args, **settings):
        super().__init__(*args, storage=Run.storage, **settings)


class Kept(options.Has, Faults):
    """The bucket keeps all versions."""

    def __init__(self, what):
        options.Has.__init__(self, versioning="Enabled")
        Faults.__init__(self, what)


class Versioned(data.Versioned):
    storage = type("Storage", (Faulty, data.Versioned.storage), {})


def launch(*args, by=Run, **settings):
    return by(*args, **settings)


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def chosen(path, of=3):
    """One in so many objects."""
    return zlib.crc32(path.encode()) % of == 0


def first(times, kind=503, of=3):
    """These objects fail so often before they do not."""
    return Faults(lambda method, path, n: kind if n < times and chosen(path, of) else None)


def retry(limit=10):
    return ["--load-op-retry=true", f"--load-op-retryLimit={limit}"]


def trying(settings, limit=10):
    settings["load"]["op"] |= {"retry": True, "retryLimit": limit}
    return settings


def stored(n, size=1000):
    return {f"/fixture/o{i:03}": [("", bytes([i % 251]) * size, {})] for i in range(n)}


def listed(work, objects, name="items"):
    path, = names(work, name)
    path.write_text("".join(f"{name},0,{len(each[-1][1])},0/0\n" for name, each in objects.items()))
    return path


def told(r, step=-1):
    """How many attempts failed that were not the last ones, and why the first did."""
    for line in (r.steps[step] / "messages.log").read_text().splitlines():
        before, found, reason = line.partition(" attempts failed after which an operation was tried again (load.op.retry). The first one failed with: ")
        if found:
            return int(before.rpartition(" ")[2]), reason
    return 0, ""


def custody(r):
    """Those of a step that has not waited for all of its operations."""
    counts = json.loads((r.steps[-1] / "custody.json").read_text())
    assert counts["terminally_reconciled"] == (counts["unresolved"] == 0), counts
    return counts


def sent(r, method):
    return sum(r.server.mode.attempts(method).values())


ROUTES = {"default": ([], {}), "nic": ([NIC], {}), "turns": (TURNS, {"by": Chosen}), "aws": ([], {"by": by_sdk(data)})}


@case
def what_fails_for_a_while_is_tried_again(run, work):
    out, = names(work, "out")
    objects = stored(40)
    items = listed(work, objects)
    bad = sum(chosen(path) for path in objects)
    sdk = type("Sdk", (ROUTES["aws"][1]["by"],), {"storage": type("Storage", (Faulty, data.Storage), {})})
    for route, (more, settings) in (ROUTES | {"aws": ([], {"by": sdk})}).items():
        for op, method, kind in (("read", "GET", 503), ("stat", "HEAD", 500), ("read", "GET", "cut"), ("delete", "DELETE", 503)):
            out.unlink(missing_ok=True)
            r = run(on(op, items, out, *retry(3), *more), objects=objects, mode=first(2, kind), **settings)
            size = sum(len(each[0][1]) for each in objects.values()) if op == "read" else 0
            assert r.code == 0 and r.done() == (40, 0, size), (route, op, kind, r.output)
            counts = r.custody()
            assert (counts["selected"], counts["accepted"], counts["failed"]) == (40, 40, 0), counts
            assert Counter(r.server.mode.attempts(method).values()) == {1: 40 - bad, 3: bad}, (route, op, kind)
            (times, reason), text = told(r), (r.steps[0] / "errors.log").read_text()
            assert times == 2 * bad and "operations failed" not in text, (r.says(), text)
            assert ("transport" in reason or "connection" in reason) if kind == "cut" else reason == f"HTTP {kind}", reason
            assert sorted(row[0] for row in rows(out)) == sorted(objects), route


@case
def new_objects_keep_their_names(run, work):
    for more, settings in ROUTES["default"], ROUTES["nic"], ROUTES["turns"]:
        out = work.with_name(f"{work.name}-{len(more)}.csv")
        # Half of them were stored before the answer said otherwise.
        faults = lambda _, path, n: None if n > 1 or not chosen(path, 2) else late(500) if n else 503
        r = run(data.create(50, out, *retry(), *more), mode=Faults(faults), **settings)
        attempts = r.server.mode.attempts("PUT")
        bad = sum(n > 1 for n in attempts.values())
        assert r.code == 0 and r.done() == (50, 0, 500000) and len(r.objects) == 50 == len(attempts), r.output
        assert bad > 10 and set(attempts.values()) == {1, 3} and told(r) == (2 * bad, "HTTP 503"), (attempts, r.says())
        assert {row[0] for row in rows(out)} == set(r.objects)
        # What the list says about their data holds.
        r = run(on("read", out, verify=True), objects=r.objects)
        assert r.code == 0 and r.done() == (50, 0, 500000), r.output


@case
def a_name_with_expressions_stays_the_same(run, work):
    for more, settings in ROUTES["default"], ROUTES["nic"], ROUTES["turns"]:
        out = work.with_name(f"{work.name}-{len(more)}.csv")
        mode = Faults(lambda _, path, n: late(500) if n < 2 else None)
        r = run(data.create(30, out, *retry(), "--item-naming-prefix=${this.last() + 1}%{0}-", *more), mode=mode, **settings)
        assert r.code == 0 and r.done()[:2] == (30, 0) and len(r.objects) == 30, (r.output, sorted(r.objects))
        assert set(mode.attempts("PUT").values()) == {3} and {row[0] for row in rows(out)} == set(r.objects), mode.attempts("PUT")
        assert sorted(int(path.split("/")[2].split("-")[0]) for path in r.objects) == [*range(1, 31)], sorted(r.objects)
        # So do those of a load among others, which a later one may need.
        named = {"naming": {"prefix": "${this.last() + 1}%{0}-"}}
        for kind, loads in (("Weighted", [trying(limited(stages.weighted("create", 50, **named), count=20))] * 2),
                            ("Pipeline", [trying(load("create", 40, **named)), trying(load("read"))])):
            mode = Faults(lambda method, path, n: (late(500) if method == "PUT" else 503) if n < 1 else None)
            r = run(stages.script(work, kind, loads, *more), mode=mode, **settings)
            assert r.code == 0 and len(r.objects) == 40 and set(mode.attempts("PUT").values()) == {2}, (kind, r.output, sorted(r.objects))
            assert {n for _, n in r.succeeded()} <= {20, 40}, r.output


@case
def every_attempt_is_about_the_same_version(run, work):
    items, = names(work, "items")
    there = {f"/fixture/o{i}": [("old", b"x" * 16, {})] for i in range(9)}
    items.write_text("".join(f"{path}~old,0,16,0/0\n" for path in there))
    for first_, before in (load("update", input=file(items)), there), (load("create", 9), {}):
        for more in [], [NIC]:
            mode = Kept(lambda method, path, n: 503 if method == "DELETE" and n < 2 else None)
            r = run(stages.script(work, "Pipeline", [first_, trying(load("delete"))], "--storage-object-versioning=true", *more), objects=before, mode=mode, by=Versioned)
            # Only what the first load has stored is gone.
            assert r.code == 0 and [n for _, n in r.succeeded()] == [9, 9] and r.objects == before, (r.output, r.objects)
            asked = Counter((urlsplit(seen.target).path, *parse_qs(urlsplit(seen.target).query).get("versionId", [""]))
                            for seen in r.server.seen if seen.method == "DELETE")
            assert len(asked) == 9 and set(asked.values()) == {3} and not {version for _, version in asked} & {"", "old"}, asked


@case
def operations_beside_it_do_not_change_its_version(run, work):
    items, = names(work, "items")
    items.write_text("/fixture/o000,0,16,0/0\n")
    there = {"/fixture/o000": [("old", b"x" * 16, {})]}

    def what(_, path, n):
        # The second request fails once the answer to the first one has told its version.
        time.sleep([0.3, 1, 0][n])
        return 503 if n == 1 else None
    for op, method, more in (("read", "GET", []), ("read", "GET", ["--item-data-ranges-random=1"]), ("delete", "DELETE", ["--storage-object-tagging-enabled=true"])):
        for route in [], [NIC]:
            r = run(engine(op, f"--item-input-file={items}", "--load-op-recycle-mode=true", "--load-op-limit-count=2", "--storage-object-versioning=true",
                           *retry(1), *more, *route, threads=2), objects=there, mode=Kept(what), by=Versioned)
            asked = ["versionId" in seen.target for seen in r.server.seen if seen.method == method and seen.target.startswith("/fixture/o000")]
            assert r.code == 0 and r.done()[:2] == (2, 0) and asked == [False] * 3, (op, more, r.output, asked)


@case
def every_operation_draws_its_own_ranges(run, work):
    objects = stored(1, 10000)
    items = listed(work, objects)
    for more in [], [NIC]:
        for trial in (lambda settings: settings), trying:
            r = run(stages.script(work, "Pipeline", [trial(repeated("read", 30, input=file(items), data={"ranges": {"random": 1}}))], *more),
                    objects=objects, mode=Faults(lambda *_: None))
            ranges = {text for _, text in r.asked_for("RANGES")}
            assert r.code == 0 and r.succeeded() == [("READ", 30)] and len(ranges) > 4, (r.output, ranges)


@case
def nobody_tries_again_without_any_object(run, work):
    objects = stored(1)
    items = listed(work, objects)

    def what(_, path, n):
        time.sleep(0.1 if n == 0 else 0)
        return 404 if n == 0 else 503
    for more in [], [NIC]:
        r = run(engine("read", f"--item-input-file={items}", "--load-op-recycle-mode=true", "--load-op-limit-count=2", "--load-step-limit-time=30s",
                       *retry(1000), *more, threads=2), objects=objects, mode=Faults(what))
        assert r.code == 1 and r.seconds < 10 and r.done()[:2] == (0, 2) and "1 of 1 objects were not used again" in r.says(), (r.seconds, r.output, r.says())


@case
def what_lasts_is_not_tried_again(run, work):
    objects = stored(30)
    items = listed(work, objects)
    bad = [path for path in objects if chosen(path)]
    for kind, limit, sent, text in ((404, 5, 1, "HTTP 404"), (403, 5, 1, "HTTP 403"), (507, 5, 1, "HTTP 507"), (503, 0, 1, "HTTP 503"),
                                    (503, 2, 3, "HTTP 503"), ("cut", 1, 2, "transport failure")):
        for more in [], [NIC]:
            r = run(on("read", items, None, *retry(limit), *more), objects=objects, mode=first(99, kind))
            assert r.code == 0 and r.done()[:2] == (30 - len(bad), len(bad)), (kind, limit, r.output)
            attempts = r.server.mode.attempts("GET")
            assert {attempts[path] for path in bad} == {sent} and sum(attempts.values()) == 30 + len(bad) * (sent - 1), (kind, attempts)
            assert told(r)[0] == len(bad) * (sent - 1), r.says()
            assert f"{len(bad)} storage operations failed. First error: {text}" in (r.steps[0] / "errors.log").read_text()
    # Without the setting, nothing is.
    r = run(on("read", items), objects=objects, mode=first(99))
    assert sent == 2 and set(r.server.mode.attempts("GET").values()) == {1} and told(r)[0] == 0


@case
def updates_send_the_same_again(run, work):
    made, out = names(work, "made", "out")
    kept = run(data.create(40, made)).objects
    for how in {"random": 3}, {"fixed": "100-199,500-"}, {}:
        for more in [], [NIC]:
            out.unlink(missing_ok=True)
            # The service has stored what it does not admit.
            r = run(on("update", made, out, *retry(), *more, **how), objects=kept, mode=first(2, late(500), of=2))
            attempts = r.server.mode.attempts("PUT")
            assert r.code == 0 and r.done()[:2] == (40, 0) and max(attempts.values()) == 3 and len(attempts) == 40, r.output
            if "fixed" not in how:
                check = run(on("read", out, verify=True), objects=r.objects)
                assert check.code == 0 and check.done()[:2] == (40, 0), (how, more, check.output)


@case
def repeated_updates_wait_for_each_other(run, work):
    made, out = names(work, "made", "out")
    kept = run(data.create(8, made)).objects
    r = run(on("update", made, out, "--load-op-recycle-mode=true", "--load-op-limit-count=200", *retry(), random=2),
            objects=kept, mode=Faults(lambda method, path, n: late(500) if n % 3 == 0 else None))
    assert r.code == 0 and r.done()[:2] == (200, 0) and len(rows(out)) == 8, r.output
    check = run(on("read", out, verify=True), objects=r.objects)
    assert check.code == 0 and check.done()[:2] == (8, 0), check.output


@case
def repeated_reads_leave_out_what_has_failed_for_good(run, work):
    out, = names(work, "out")
    objects = stored(10)
    items = listed(work, objects)
    lost = "/fixture/o003"
    # Several lanes can read an object at the same time, so this may be the same one twice.
    faults = lambda _, path, n: 503 if path == lost or n in (1, 5) else None
    for more in [], ["--load-op-limit-rate=400"], [NIC]:
        out.unlink(missing_ok=True)
        r = run(on("read", items, out, "--load-op-recycle-mode=true", "--load-op-limit-count=300", *retry(2), *more), objects=objects, mode=Faults(faults))
        succeeded, failed, _ = r.done()
        assert r.code == 0 and succeeded + failed == 300 and 1 <= failed <= 4, (r.done(), r.output)
        assert r.server.mode.attempts("GET")[lost] == 3 * failed and "1 of 10 objects were not used again" in r.says(), r.says()
        assert sorted(row[0] for row in rows(out)) == sorted(set(objects) - {lost})


@case
def loads_of_a_step_can_do_it_too(run, work):
    faults = lambda: Faults(lambda method, path, n: 503 if n < 2 and chosen(method + path) else None)
    for more in [], [NIC]:
        r = run(stages.script(work, "Pipeline", [trying(load("create", 60)), trying(load("read")), trying(load("delete"))], *more), mode=faults())
        assert r.code == 0 and not r.objects and r.succeeded() == [("CREATE", 60), ("READ", 60), ("DELETE", 60)], r.output
        assert all(set(r.server.mode.attempts(method).values()) == {1, 3} for method in ("PUT", "GET", "DELETE"))
        objects = stored(20)
        items = listed(work, objects, f"items{len(more)}")
        r = run(stages.script(work, "Weighted", [
            trying(limited(stages.weighted("create", 50), count=40)),
            trying(limited(stages.weighted("read", 50, input=file(items)), count=20))], *more), objects=objects, mode=faults())
        assert r.code == 0 and r.succeeded() == [("CREATE", 40), ("READ", 20)], r.output
        assert set(r.server.mode.attempts("PUT").values()) == {1, 3} == set(r.server.mode.attempts("GET").values())


@case
def every_attempt_takes_a_turn(run, work):
    objects = stored(40)
    items = listed(work, objects)
    for more in [], [NIC]:
        r = run(on("read", items, None, *retry(), "--load-op-limit-rate=40", *more), objects=objects, mode=first(1, of=1))
        at = [at for kind, _, at in r.log if kind == "GET AT"]
        assert r.code == 0 and r.done()[:2] == (40, 0) and sent(r, "GET") == 80, r.output
        # These are only the good ones, which are half of all.
        assert r.seconds > 1.9 and len(at) == 40, r.seconds


@case
def a_time_limit_leaves_no_failure_out(run, work):
    """v5 never tries an operation again in such a step, and loses most failures."""
    faults = lambda: Faults(lambda _, path, n: 503 if n < 1 and chosen(path) or chosen(path, 50) else 0.01)
    for more in [], [NIC]:
        r = run(engine("create", "--item-output-path=/fixture", "--item-data-size=1KB", "--load-step-limit-time=2s", *retry(2), *more, threads=8), mode=faults())
        attempts, (succeeded, failed, _) = r.server.mode.attempts("PUT"), r.done()
        counts = r.custody()
        assert r.code == 0 and succeeded == len(r.objects) == counts["accepted"] and counts["stop"] == "Deadline", r.output
        assert failed == counts["failed"] == len(attempts) - succeeded > 0, (r.done(), len(attempts))
        assert sum(n > 1 for n in attempts.values()) > 20 and r.seconds < 8, r.seconds


@case
def what_waits_at_the_stop_has_failed(run, work):
    objects = stored(6)
    items = listed(work, objects)
    for more, settings in ROUTES["default"], ROUTES["nic"], ROUTES["turns"]:
        r = run(on("read", items, None, "--load-step-limit-time=2s", *retry(1000000), *more), objects=objects, mode=first(1 << 30, of=1), **settings)
        counts = r.custody()
        # All four lanes are between two attempts nearly all the time.
        assert r.code == 1 and counts["accepted"] == 0 and counts["failed"] == 4 and counts["unresolved"] == 0, (r.output, counts)
        assert r.seconds < 6 and sent(r, "GET") > 8 and "4 storage operations failed. First error: HTTP 503" in r.says(), r.says()
        r = run(on("read", items, None, *retry(1000000), *more), objects=objects, mode=first(1 << 30, of=1),
                stop=lambda server: sum(server.mode.seen.values()) > 12, **settings)
        assert r.code == 1 and r.seconds < 8 and r.custody()["stop"] == "Cancelled" and "cancelled" in r.output, r.output


@case
def the_time_is_that_of_the_last_attempt(run, work):
    objects = stored(10)
    items = listed(work, objects)
    for more, settings in ROUTES["default"], ROUTES["nic"], ROUTES["turns"]:
        mode = Faults(lambda _, path, n: 503 if n < 5 else None)
        r = run(on("read", items, None, *retry(), *more), objects=objects, mode=mode, **settings)
        (row,) = r.rows()
        # Together, the pauses take more than a second.
        assert r.code == 0 and r.done()[:2] == (10, 0) and float(row["DurationMax[us]"]) < 100e3, row


@case
def files_are_tried_again(run, work):
    work.mkdir()
    (work / "good").write_bytes(b"x" * 1000), (work / "loop").symlink_to(work / "loop")
    items, = names(work, "items")
    items.write_text("".join(f"{work}/{name},0,1000,0/0\n" for name in ("good", "loop", "none")))
    r = run(on("read", items, None, *retry(2), "--storage-driver-type=fs"))
    assert r.code == 0 and r.done() == (1, 2, 1000), r.output
    # Nobody has made the third one in the meantime.
    times, reason = told(r)
    assert times == 2 and "/loop: " in reason, (times, reason)
    assert "2 storage operations failed. First error: cannot open" in r.says(), r.says()


@case
def metadata_is_proven_after_another_attempt(run, work):
    for more in [], [NIC], ENGINE:
        device = {"device": fake(data.Run.options)} if more is ENGINE else {}
        place = work.with_name(f"{work.name}-{len(more)}")
        r = run(integrity.create(place, 30, *retry(), *more), mode=first(2), **device)
        bad = sum(n > 1 for n in r.server.mode.attempts("PUT").values())
        assert r.code == 0 and len(r.objects) == 30 and bad and told(r)[0] == 2 * bad, r.output
        made = place.with_name(place.name + ".csv")
        assert len(integrity.committed(made, "create")) == 30
        r = run(integrity.read(made, *retry(), *more, provenance="external"), objects=r.objects, mode=first(1, "cut"), **device)
        assert r.code == 0 and r.done()[:2] == (30, 0) and sent(r, "GET") > 30 and r.total("CountCorrupt") == 0, r.output
        # The evidence says which attempt has found the damage.
        r = run(integrity.read(made, *retry(), *more, f"--item-output-file={place}-none.csv"), objects=r.objects, mode=first(2), **device,
                damage=lambda number, path, content, meta: (content[:-1] + bytes([content[-1] ^ 1]), meta))
        found = Counter((row["key"], row["attempt"]) for row in r.table("integrity.failures.csv", integrity.FAILURES))
        assert r.code == 1 and r.total("CountCorrupt") == 30 and {n for _, n in found} == {"1", "3"} and len(found) == 30, (r.output, found)


@case
def memory_is_registered_again(run, work):
    out, = names(work, "out")
    for threshold in 0, 1 << 20:
        out.unlink(missing_ok=True)
        args = [*ENGINE[:2], f"--storage-rdma-thresholdBytes={threshold}"]
        r = run(data.create(30, out, *retry(), *args), mode=first(2), device=fake(data.Run.options))
        assert r.code == 0 and r.done()[:2] == (30, 0) and sent(r, "PUT") > 30, r.output
        r = run(on("read", out, None, *retry(), *args), objects=r.objects, mode=first(1, "cut"), device=fake(data.Run.options))
        assert r.code == 0 and r.done()[:2] == (30, 0) and sent(r, "GET") > 30, r.output


@case
def workers_try_again_too(run, work):
    made, out = names(work, "made", "out")
    with fleet(work) as workers:
        for more in [], [NIC]:
            out.unlink(missing_ok=True), made.unlink(missing_ok=True)
            r = run(data.create(61, made, *retry(), *more, *workers.args), mode=first(2))
            attempts = r.server.mode.attempts("PUT")
            assert r.code == 0 and r.done()[:2] == (61, 0) and len(r.objects) == 61 == len(rows(made)) and max(attempts.values()) == 3, r.output
            kept = r.objects
            r = run(on("read", made, out, *retry(1), *more, *workers.args), objects=kept, mode=first(2))
            bad = sum(chosen(path) for path in kept)
            assert r.code == 0 and r.done()[:2] == (61 - bad, bad) and sent(r, "GET") == 61 + bad and len(rows(out)) == 61 - bad, r.output
            r = run(on("update", made, None, *retry(), *more, *workers.args, random=2), objects=kept, mode=first(2, late(500)))
            assert r.code == 0 and r.done()[:2] == (61, 0) and sent(r, "PUT") == 61 + 2 * bad, r.output


@case
def what_cannot_be_tried_again_is_refused(run, work):
    objects = stored(4)
    items = listed(work, objects)
    mixed = work.with_name(f"{work.name}-mixed.js")
    config = {"load": {"op": {"retry": True, "weights": {"put": 60, "delete": 40, "get": 0, "stat": 0}, "limit": {"count": 30}}}, "item": {"output": {"path": "/fixture"}}}
    mixed.write_text(f"MixedLoad.config({json.dumps(config)}).run();\n")
    for args, text in (
            (["engine", f"--run-scenario={mixed}", "--run-id=77"], "load.op.retry is unavailable for a mixed step"),
            (engine("list", "--item-type=path", "--item-input-path=/fixture", *retry()), "load.op.retry is unavailable for a LIST step"),
            (on("read", items, None, *retry(-1)), "load.op.retryLimit needs a whole number that is not negative"),
            (data.create(3, work.with_name("none.csv"), *retry(), "--item-data-ranges-threshold=5MB", size="6MB"), "larger than item.data.ranges.threshold")):
        r = run(args, objects=objects)
        assert r.code in (1, 2) and text in r.output and not r.count["GET"] and not r.count["PUT"], (args, r.output)
    # These are not that large.
    out, = names(work, "out")
    for more in [], [NIC]:
        out.unlink(missing_ok=True)
        r = run(data.create(20, out, *retry(), "--item-data-ranges-threshold=5MB", *more), mode=first(1))
        assert r.code == 0 and r.done()[:2] == (20, 0) and sent(r, "PUT") > 20, r.output


@case
def more_failures_than_successes_end_a_step(run, work):
    def fails(method, path, n):
        # The storage breaks after some time.
        fails.seen += 1
        time.sleep(0.005)
        return 503 if fails.seen > 300 and fails.seen % 10 else None
    for more, limit in ([], True), ([NIC], True), ([], False):
        fails.seen = 0
        r = run(engine("create", "--item-output-path=/fixture", "--item-data-size=1KB", "--load-step-limit-time=5s", "--load-op-limit-fail-count=1000000",
                       f"--load-op-limit-fail-rate={str(limit).lower()}", *more), mode=Faults(fails))
        counts = r.custody()
        assert r.code == 0 and counts["stop"] == ("FailureLimit" if limit else "Deadline") and counts["accepted"] >= 300, (r.output, counts)
        text = "the step stopped as more operations failed ("
        assert (text in r.says()) == limit and (r.seconds < 4.5) == limit, (r.seconds, r.says())
    # The other limit says so, too.
    r = run(engine("create", "--item-output-path=/fixture", "--item-data-size=1KB", "--load-op-limit-count=500", "--load-op-limit-fail-count=5"), mode=first(9))
    assert r.custody()["stop"] == "FailureLimit" and "operations failed, more than load.op.limit.fail.count=5 allows" in r.says(), r.says()

    def late_one(method, path, n):
        late_one.seen += 1
        time.sleep(1.5 if late_one.seen == 5 else 0.02)
        return 503 if late_one.seen > 1 else None
    late_one.seen = 0
    # What fails while the step waits for its end is no reason for that.
    r = run(engine("create", "--item-output-path=/fixture", "--item-data-size=1KB", "--load-step-limit-time=9s", "--load-op-limit-fail-count=3",
                   "--load-op-limit-fail-rate=true", threads=1), mode=Faults(late_one))
    assert r.custody()["stop"] == "FailureLimit" and "the step stopped as more operations failed (" in r.says(), r.says()


@case
def workers_and_loads_look_at_their_own_failures(run, work):
    with fleet(work) as workers:
        r = run(engine("create", "--item-output-path=/fixture", "--item-data-size=1KB", "--load-step-limit-time=20s", "--load-op-limit-fail-count=1000000",
                       "--load-op-limit-fail-rate=true", *workers.args), mode=Faults(lambda _, path, n: 0.01 if chosen(path, 5) else 503))
        counts = r.custody()
        assert r.code == 0 and counts["stop"] == "FailureLimit" and counts["failed"] > counts["accepted"] > 0 and r.seconds < 15, (r.output, counts)
    bad = load("read", input=file(listed(work, stored(5))))
    bad["load"]["op"] |= {"recycle": {"mode": True}, "limit": {"fail": {"rate": True, "count": 1000000}}}
    bad["load"]["op"]["weight"] = 50
    good = stages.weighted("create", 50)
    r = run(stages.script(work, "Weighted", [good, bad], limits={"time": "20s"}), objects=stored(5), mode=Faults(lambda method, path, n: 503 if method == "GET" and n else 0.005))
    # The reads that fail are left out, so they end before that.
    assert r.code == 0 and r.seconds < 21 and r.succeeded()[0][1] > 0, r.output
    # What fails while a load waits for its end is no reason for that either.
    loads = [limited(stages.weighted("create", 50, naming={"prefix": name}), count=50, fail={"count": most}) for name, most in (("fast-", 1), ("slow-", 2))]

    def what(method, path, n):
        time.sleep(0.2 if "fast-" in path else 1.5)
        return 503
    r = run(stages.script(work, "Weighted", loads), mode=Faults(what))
    says = r.says()
    assert r.code == 1 and says.count("more than load.op.limit.fail.count=1 allows") == 1, says
    assert says.count("stopped as another load reached a limit for failures") == 1 and "fail.count=2" not in says, says


@case
def a_list_can_have_every_success(run, work):
    out, = names(work, "out")
    objects = stored(5)
    items = listed(work, objects)
    often = ["--load-op-recycle-mode=true", "--load-op-limit-count=23"]
    for more, found in ([], 5), (["--load-op-output-duplicates=true"], 23), (["--load-op-output-duplicates=true", NIC], 23):
        out.unlink(missing_ok=True)
        r = run(on("read", items, out, *often, *more), objects=objects)
        assert r.code == 0 and r.done()[0] == 23 and len(rows(out)) == found and {row[0] for row in rows(out)} == set(objects), (r.output, rows(out))
    # What a later step reads from it comes as often.
    r = run(on("read", out), objects=objects)
    assert r.code == 0 and r.done()[0] == 23, r.output
    out.unlink()
    with fleet(work) as workers:
        r = run(on("read", items, out, "--load-op-recycle-mode=true", "--load-op-limit-count=60", "--load-op-output-duplicates=true", *workers.args), objects=objects)
        assert r.code == 0 and r.done()[0] == 60 and len(rows(out)) == 60, r.output
    last = work.with_name(f"{work.name}-last.csv")
    both = [load("read", input=file(items)), repeated("stat", 40, output=file(last))]
    both[1]["load"]["op"]["output"] = {"duplicates": True}
    r = run(stages.script(work, "Pipeline", both), objects=objects)
    assert r.code == 0 and r.succeeded() == [("READ", 5), ("STAT", 40)] and len(rows(last)) == 40, (r.output, rows(last))
    last.unlink()
    both[0]["load"]["op"] |= {"recycle": {"mode": True}, "output": {"duplicates": True}}
    r = run(stages.script(work, "Pipeline", both), objects=objects)
    assert r.code == 1 and "load.op.output.duplicates is unavailable for a load of a pipeline that hands on" in r.output and not r.count["GET"], r.output
    out.unlink()
    # Nothing comes twice here.
    r = run(on("read", items, out, "--load-op-output-duplicates=true"), objects=objects)
    assert r.code == 0 and len(rows(out)) == 5
    r = run(on("update", items, work.with_name("none.csv"), *often, "--load-op-output-duplicates=true", random=1), objects=objects)
    assert r.code == 2 and "load.op.output.duplicates is unavailable for a load that changes the data" in r.output and not r.count["UPDATE"], r.output


@case
def a_step_can_leave_its_last_operations(run, work):
    objects = stored(200)
    items = listed(work, objects)
    slow = lambda: Faults(lambda method, path, n: 3.0 if int(path[-3:]) >= 20 else None)
    for more in [], [NIC]:
        r = run(on("read", items, None, "--load-step-limit-time=1s", "--load-op-wait-finish=false", *more), objects=objects, mode=slow())
        counts = custody(r)
        assert r.code == 0 and counts["stop"] == "Deadline" and counts["accepted"] >= 16, (r.output, counts)
        assert counts["unresolved"] == counts["cut"] == 4 and counts["failed"] == 0 and counts["reconciled"], counts
        assert r.done() == (counts["accepted"], 0, 1000 * counts["accepted"]) and r.seconds < 4, (r.done(), r.seconds)
    # All of them end before a step without other limits does.
    r = run(on("read", items, None, "--load-op-wait-finish=false"), objects=objects, mode=Faults(lambda *_: 0.02))
    assert r.code == 0 and r.done()[0] == 200 and "cut" not in r.custody(), r.output
    with fleet(work) as workers:
        r = run(on("read", items, None, "--load-step-limit-time=1s", "--load-op-wait-finish=false", *workers.args), objects=objects, mode=slow())
        counts = custody(r)
        assert r.code == 0 and counts["unresolved"] == counts["cut"] and 4 <= counts["cut"] <= 12 and counts["failed"] == 0, (r.output, counts)
    # Nobody knows whether the last objects of a mixed step are there.
    mixed = work.with_name(f"{work.name}-mixed.js")
    config = {"load": {"op": {"wait": {"finish": False}, "weights": {"put": 99, "delete": 1, "get": 0, "stat": 0}}, "step": {"limit": {"time": "1s"}}}, "item": {"output": {"path": "/fixture"}}}
    mixed.write_text(f"MixedLoad.config({json.dumps(config)}).run();\n")
    late_ones = Faults(lambda method, path, n: 3.0 if len(late_ones.seen) > 8 else None)
    r = run(["engine", f"--run-scenario={mixed}", "--run-id=77"], mode=late_ones)
    left = custody(r)["unresolved"]
    assert r.code == 0 and left and f"It left {left} operations without waiting for their end, which can have created others" in r.says(), (r.output, r.says())
    for args in (integrity.create(work, 5), integrity.read(integrity.inventory(work, integrity.stored(3)))):
        r = run([*args, "--load-op-wait-finish=false"])
        assert r.code == 2 and "load.op.wait.finish=false is unavailable" in r.output and not r.count["PUT"], r.output


@case
def every_load_can_take_its_objects_in_another_order(run, work):
    made, out = names(work, "made", "out")
    kept = run(data.create(60, made)).objects
    shuffle = ["--load-op-shuffle=true", "--load-batch-size=20", "--storage-driver-limit-concurrency=1"]
    listed_ = [row[0] for row in rows(made)]
    for op, method, how in (("read", "GET", {}), ("stat", "HEAD", {}), ("update", "PUT", {}), ("update", "PUT", {"random": 2}), ("delete", "DELETE", {})):
        r = run(on(op, made, None, *shuffle, **how), objects=kept, mode=Faults(lambda *_: None))
        asked = list(r.server.mode.attempts(method))
        assert r.code == 0 and r.done()[:2] == (60, 0), r.output
        # It stays within each batch.
        assert asked != listed_ and all(sorted(asked[i:i + 20]) == sorted(listed_[i:i + 20]) for i in (0, 20, 40)), (op, asked)
    r = run(data.create(50, out, *shuffle, "--item-naming-type=serial", "--item-naming-seed=99", "--item-naming-step=1", "--item-naming-radix=10"),
            mode=Faults(lambda *_: None))
    asked = [int(path.rpartition("/")[2]) for path in r.server.mode.attempts("PUT")]
    assert r.code == 0 and asked != sorted(asked) and [sorted(asked[i:i + 20]) for i in (0, 20, 40)] == [[*range(100 + i, min(120 + i, 150))] for i in (0, 20, 40)], asked
    r = run(engine("list", "--item-type=path", "--item-input-path=/fixture", *shuffle))
    assert r.code == 2 and "load.op.shuffle is unavailable for a LIST step" in r.output, r.output
    mixed = work.with_name(f"{work.name}-mixed.js")
    config = {"load": {"op": {"shuffle": True, "weights": {"put": 60, "delete": 40, "get": 0, "stat": 0}, "limit": {"count": 30}}}, "item": {"output": {"path": "/fixture"}}}
    mixed.write_text(f"MixedLoad.config({json.dumps(config)}).run();\n")
    r = run(["engine", f"--run-scenario={mixed}", "--run-id=77"])
    assert r.code == 0 and "load.op.shuffle has no effect on a mixed step" in r.says(), r.says()


@case
def a_read_can_take_any_object(run, work):
    out, = names(work, "out")
    everything = stored(20)
    items = listed(work, everything)
    objects = {path: each for path, each in everything.items() if path[-1] != "7"}
    random = ["--load-op-randomItems=true", "--load-op-limit-count=600"]
    sdk = type("Sdk", (ROUTES["aws"][1]["by"],), {"storage": type("Storage", (Faulty, data.Storage), {})})
    for name, (more, how) in (ROUTES | {"aws": ([], {"by": sdk})}).items():
        out.unlink(missing_ok=True)
        r = run(on("read", items, out, *random, *more), objects=objects, mode=Faults(lambda *_: None), **how)
        asked, counts = r.server.mode.attempts("GET"), r.custody()
        # Those that are missing stay among them. Each of the 20 comes 30 times on average.
        assert r.code == 0 and sum(asked.values()) == 600 and set(asked) == set(everything), (name, r.output, asked)
        assert len(set(asked.values())) > 1 and all(5 < n < 70 for n in asked.values()), (name, asked)
        assert counts["failed"] == sum(asked[path] for path in everything if path not in objects), (name, counts)
        assert "not used again" not in r.says(), (name, r.says())
        # The list has each result.
        assert Counter(row[0] for row in rows(out)) == {path: asked[path] for path in objects}, (name, rows(out))
    # Nothing but a limit ends it.
    r = run(on("read", items, None, random[0], "--load-step-limit-time=1s", "--load-op-limit-rate=200"), objects=objects)
    assert r.code == 0 and 100 < r.done()[0] and r.custody()["stop"] == "Deadline" and 0.9 < r.seconds < 5, (r.output, r.done())
    r = run(on("read", items, None, *random, "--load-op-limit-fail-count=3"), objects={})
    assert r.code == 1 and r.custody()["stop"] == "FailureLimit" and 4 <= r.custody()["failed"] <= 7, r.output
    # Every attempt is about the same one.
    r = run(on("read", items, None, *random, *retry()), objects=everything, mode=first(2))
    assert r.code == 0 and r.done()[:2] == (600, 0) and told(r)[0] == 2 * sum(map(chosen, everything)), (r.output, told(r))
    # So are all requests of one in parts.
    r = run(on("read", items, None, *random, "--item-data-ranges-threshold=300"), objects=objects, mode=Faults(lambda *_: None))
    asked = r.server.mode.attempts("GET")
    assert r.code == 0 and r.done()[0] == sum(asked[path] for path in objects) / 4 and 400 < r.done()[0] < 600, (r.output, asked)
    # And ranges do not change what it chooses from.
    source = work.with_name(f"{work.name}-ranges.js")
    config = {"load": {"op": {"type": "read", "randomItems": True, "limit": {"count": 600}, "read": {"range": {"size": "100"}}}}, "item": {"input": file(items)}}
    source.write_text(f"Load.config({json.dumps(config)}).run();\n")
    r = run(["engine", f"--run-scenario={source}", "--run-id=77"], objects=objects, mode=Faults(lambda *_: None))
    asked = r.server.mode.attempts("GET")
    assert r.code == 0 and sum(asked.values()) == 600 and r.custody()["failed"] == sum(asked[path] for path in everything if path not in objects) > 20, (r.output, asked)
    # Beside other loads too.
    loads = [load("read", 300, input=file(items)), load("create", 300)]
    loads[0]["load"]["op"]["randomItems"] = True
    for one in loads:
        one["load"]["op"]["weight"] = 50
    r = run(stages.script(work, "Weighted", loads), objects=objects, mode=Faults(lambda *_: None))
    asked = {path: n for path, n in r.server.mode.attempts("GET").items() if path in everything}
    assert r.code == 0 and sum(asked.values()) == 300 and len(asked) > 15 and len(set(asked.values())) > 1, (r.output, asked)


@case
def workers_choose_from_their_own_objects(run, work):
    everything = stored(20)
    items, two = listed(work, everything), listed(work, stored(2), "two")
    random = ["--load-op-randomItems=true", "--load-op-limit-count=600"]
    out, = names(work, "out")
    with fleet(work) as workers:
        r = run(on("read", items, out, *random, *workers.args), objects=everything, mode=Faults(lambda *_: None))
        asked = r.server.mode.attempts("GET")
        assert r.code == 0 and r.done()[0] == 600 == len(rows(out)) and set(asked) == set(everything) and len(set(asked.values())) > 1, (r.output, asked)
        for limit in random[1], "--load-step-limit-time=5s":
            r = run(on("read", two, None, random[0], limit, *workers.args), objects=everything)
            assert r.code == 1 and "load.op.randomItems needs an object for each worker" in r.output and not r.count["GET"], r.output
            # The controller knows before the step has a directory.
            assert not r.steps, r.steps


@case
def workers_leave_no_object_out(run, work):
    with fleet(work) as workers:
        for n, op in (6, "read"), (7, "read"), (7, "stat"), (8, "read"):
            everything = stored(n)
            items, (out,) = listed(work, everything, f"{op}-{n}"), names(work, f"out-{op}-{n}")
            r = run(on(op, items, out, "--load-op-limit-count=7", *workers.args), objects=everything, mode=Faults(lambda *_: None))
            asked = r.server.mode.attempts("GET" if op == "read" else "HEAD")
            assert r.code == 0 and r.done()[0] == min(n, 7) == len(rows(out)) == len(asked) and set(asked.values()) == {1}, (n, op, r.output, asked)
        # Nor do the later loads of a pipeline, whether the first one has a count or not.
        items = listed(work, everything := stored(7), "pipeline")
        for count in 7, 0:
            r = run(stages.script(work, "Pipeline", [load("read", count, input=file(items)), load("delete", 7)], *workers.args), objects=everything)
            assert r.code == 0 and r.succeeded() == [("READ", 7), ("DELETE", 7)] and not r.objects, (count, r.output, r.succeeded())
        # Nor if they may do more than there is, or the first one repeats its objects.
        items = listed(work, everything := stored(6), "fewer")
        for first in load("create", 6), load("read", 7, input=file(items)), repeated("read", 9, input=file(items)):
            new = first["load"]["op"]["type"] == "create"
            r = run(stages.script(work, "Pipeline", [first, load("delete", 7)], *workers.args), objects={} if new else everything)
            assert r.code == 0 and r.succeeded()[1] == ("DELETE", 6) and not r.objects, (first, r.output, r.succeeded())
        # A DELETE of several objects asks as often as in v5, and so for all of these.
        buckets = deletes.held(2, "/aaa/o") | deletes.held(4, "/bbb/o") | deletes.held(2, "/ccc/o")
        r = run(deletes.delete(work, buckets, 2, *workers.args, op={"limit": {"count": 7}}), objects=buckets, storage=deletes.Storage)
        assert r.code == 0 and not r.objects, (r.output, sorted(r.objects))


@case
def not_every_load_can_take_any_object(run, work):
    objects = stored(5)
    items = listed(work, objects)
    random, often = "--load-op-randomItems=true", "--load-op-limit-count=50"
    for args, reason in (
            (data.create(5, f"{work}-out.csv", random), "load.op.randomItems is only for READ, not CREATE"),
            (on("stat", items, None, random, often), "load.op.randomItems is only for READ, not STAT"),
            (on("read", items, None, random, often, "--load-op-recycle-mode=true"), "load.op.randomItems needs load.op.recycle.mode=false"),
            (on("read", items, None, random, often, "--load-op-shuffle=true"), "load.op.randomItems is unavailable with load.op.shuffle"),
            (integrity.read(integrity.inventory(work, integrity.stored(3)), random), "load.op.randomItems is unavailable with storage.integrity.mode=metadata")):
        r = run(args, objects=objects)
        assert r.code == 2 and reason in r.output and not r.count["GET"] and not r.count["PUT"], (reason, r.output)
    loads = [load("read", 50, input=file(items)), load("stat")]
    loads[0]["load"]["op"]["randomItems"] = True
    r = run(stages.script(work, "Pipeline", loads), objects=objects)
    assert r.code == 1 and "load.op.randomItems is unavailable for the loads of a pipeline" in r.output and not r.count["GET"], r.output
    # A manifest can name versions, which reads without versioning do not ask for.
    for version, code in ("v1", 2), ("", 0):
        manifest = integrity.inventory(work, {path: [(version, each[-1][1], {})] for path, each in objects.items()}, f"versions-{code}")
        r = run(on("read", manifest, None, random, often), objects=objects)
        assert r.code == code and ("cannot read the versions of objects" in r.output) == (code == 2) and bool(r.count["GET"]) == (code == 0), r.output
    mixed = work.with_name(f"{work.name}-mixed.js")
    config = {"load": {"op": {"randomItems": True, "weights": {"put": 60, "delete": 40, "get": 0, "stat": 0}, "limit": {"count": 30}}}, "item": {"output": {"path": "/fixture"}}}
    mixed.write_text(f"MixedLoad.config({json.dumps(config)}).run();\n")
    r = run(["engine", f"--run-scenario={mixed}", "--run-id=77"])
    assert r.code == 0 and "load.op.randomItems has no effect on a mixed step" in r.says(), r.says()


@case
def what_has_no_use_is_said(run, work):
    out, = names(work, "out")
    r = run(data.create(5, out, "--item-output-delay=2s"))
    assert r.code == 0 and r.seconds < 2 and "item.output.delay has no effect" in r.says(), r.says()
    out.unlink()
    r = run(data.create(5, out, "--item-output-delay=0s"))
    assert r.code == 0 and "item.output.delay" not in r.says(), r.says()
    r = run(data.create(5, f"{out}-none", "--item-output-delay=later"))
    assert r.code == 2 and "invalid item.output.delay" in r.output and not r.count["PUT"], r.output
    loads = [load("create", 5, output={"delay": "1s"}), load("read", output={"delay": "1s"})]
    for loads, times in (loads, 1), (loads[:1], 1), ([loads[0], load("read")], 0):
        r = run(stages.script(work, "Pipeline", loads))
        assert r.code == 0 and r.says().count("item.output.delay has no effect") == times, (times, r.says())
    out.unlink()
    for args, text in ((["--storage-driver-limit-concurrency=0"], "storage.driver.limit.concurrency=0, for no limit, is unavailable"),
                       (["--output-metrics-threshold=0.9"], "output.metrics.threshold is unavailable")):
        r = run(data.create(5, out, *args))
        assert r.code == 2 and text in r.output and not r.count["PUT"], r.output


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
