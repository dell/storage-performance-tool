"""Steps of several loads, run by the unmodified binary against a loopback S3 server.

The server notes every request and when it came. In a pipeline
each load may only touch what the load before it has finished, weighted loads
have to keep their shares, and each row has to be what the server counted.
"""

import csv
import json
import threading
import time
import xml.etree.ElementTree as xml
from collections import Counter

import integrity
import mixed
import rdma_integrity
from integrity import fleet, stored
from mixed import NAMES, listing
from rdma_integrity import fake, prepare

LIFE = "operation.lifecycle.csv"


class Storage(mixed.Storage):
    def mark(self, kind):
        with self.server.lock:
            self.server.log.append((kind, self.target()[0], time.monotonic()))

    def reply(self, *args, **settings):
        if self.command == "GET":
            # Before the client knows, so nothing can follow yet.
            self.mark("SENT")
        super().reply(*args, **settings)

    def do_PUT(self):
        self.mark("PUT AT")
        super().do_PUT()

    def do_GET(self):
        self.mark("GET AT")
        if self.server.mode == "slow-reads":
            time.sleep(0.02)
        super().do_GET()


class Run(rdma_integrity.Run):
    storage = Storage

    def rows(self, step=-1):
        """The totals of each load, once all files of the step agree on them."""
        custody, step = self.custody(step), self.steps[step]
        with (step / "metrics.total.csv").open(newline="") as f:
            rows = list(csv.DictReader(f))
        results = xml.fromstring((step / "result.xml").read_text()).findall("result")
        assert [result.attrib["operation"] for result in results] == [row["OpType"] for row in rows], results
        with (step / LIFE).open(newline="") as f:
            nodes = list(csv.DictReader(f))
        assert {row["NodeCount"] for row in rows} == {str(len(nodes))}, rows
        loads = custody.get("loads", [custody])
        assert {row["contexts"] for row in nodes} == {str(len(loads))}, nodes
        for key in ("selected", "accepted", "failed", "unattempted", "unresolved"):
            assert sum(load[key] for load in loads) == custody[key], custody
            if key in nodes[0]:
                assert sum(int(row[key]) for row in nodes) == custody[key], (nodes, custody)
        if len(rows) == len(loads):
            done = [(int(row["CountSucc"]), int(row["CountFail"])) for row in rows]
            assert done == [(load["accepted"], load["failed"]) for load in loads], (rows, custody)
        return rows

    def succeeded(self, step=-1):
        return [(row["OpType"], int(row["CountSucc"])) for row in self.rows(step)]

    def loads(self):
        """How each load stopped."""
        return [load["stop"] for load in self.custody()["loads"]]


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def load(op=None, count=0, **item):
    op = {"type": op} if op else {}
    return {"load": {"op": op | ({"limit": {"count": count}} if count else {})}, "item": item}


def repeated(op, count=0, **item):
    settings = load(op, count, **item)
    settings["load"]["op"]["recycle"] = {"mode": True}
    return settings


def limited(settings, **limit):
    settings["load"]["op"].setdefault("limit", {}).update(limit)
    return settings


def weighted(op, weight, count=0, id=None, **item):
    settings = load(op, count, **item)
    settings["load"]["op"]["weight"] = weight
    if id:
        settings["load"]["step"] = {"id": id}
    return settings


def script(work, kind, loads, *args, limits=None, size="10KB", **more):
    """A step of several loads in an own script, on the engine command."""
    config = {"load": {"step": {"id": "several", "limit": limits or {}}},
              "item": {"data": {"size": size}, "output": {"path": "/fixture"}}, **more}
    source = work.with_name(work.name + ".js")
    appended = "".join(f".append({json.dumps(load)})" for load in loads)
    source.write_text(f"{kind}Load.config({json.dumps(config)}){appended}.run();\n")
    return ["engine", f"--run-scenario={source}", "--run-id=77", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args]


def file(path):
    return {"file": str(path)}


def listed(path):
    with path.open(newline="") as f:
        return [row[0] for row in csv.reader(f)]


def requests(run, method):
    return [path for kind, path, _ in run.log if kind == method]


def contexts(run, step=-1):
    return json.loads((run.steps[step] / "event.loops.json").read_text())["contexts"]


@case
def each_object_goes_through_all_loads(run, work):
    r = run(script(work, "Pipeline", [load("create", 300), load("read"), load("delete")]))
    assert r.code == 0 and not r.objects, r.output
    assert r.succeeded() == [("CREATE", 300), ("READ", 300), ("DELETE", 300)]
    assert r.loads() == ["Exhausted"] * 3 and [c["context_index"] for c in contexts(r)] == [0, 1, 2]
    places = {}
    for i, (kind, path, _) in enumerate(r.log):
        places.setdefault(kind, {})[path] = i
    assert set(places["PUT"]) == set(places["GET"]) == set(places["DELETE"]) and len(places["PUT"]) == 300
    for path, put in places["PUT"].items():
        assert put < places["GET"][path] < places["SENT"][path] < places["DELETE"][path], path
    # They run at the same time, and not one after the other.
    assert min(places["DELETE"].values()) < max(places["PUT"].values())
    notes = (r.steps[0] / "messages.log").read_text()
    for n in (2, 3):
        assert f"load {n} got 300 objects from load {n - 1} and attempted 300 operations" in notes, notes


@case
def the_same_operation_can_come_twice(run, work):
    r = run(script(work, "Pipeline", [load("create", 50), load("read"), load("read")]))
    assert r.code == 0 and r.succeeded() == [("CREATE", 50), ("READ", 50), ("READ", 50)], r.output
    assert len(r.objects) == 50 and set(Counter(requests(r, "GET")).values()) == {2}


@case
def a_pipeline_can_start_from_a_list(run, work):
    objects = stored(60)
    chosen = sorted(objects)[:40]
    last = work.with_name(work.name + "-left.csv")
    r = run(script(work, "Pipeline", [load("read", input=file(listing(work, objects, chosen, "chosen"))),
                                      load("delete", output=file(last))]), objects=objects)
    assert r.code == 0 and r.succeeded() == [("READ", 40), ("DELETE", 40)], r.output
    assert set(r.objects) == set(objects) - set(chosen) and sorted(listed(last)) == chosen


@case
def a_failed_operation_hands_nothing_over(run, work):
    r = run(script(work, "Pipeline", [load("create", 90), load("read")]), mode="refuse-some")
    assert r.code == 0 and r.succeeded() == [("CREATE", 60), ("READ", 60)], r.output
    assert [int(row["CountFail"]) for row in r.rows()] == [30, 0]
    assert sorted(requests(r, "GET")) == sorted(requests(r, "PUT")) and not set(requests(r, "REFUSED")) & set(requests(r, "GET"))
    assert "Load 1: 30 storage operations failed. First error: " in (r.steps[0] / "errors.log").read_text()


@case
def a_delay_holds_back_every_object(run, work):
    r = run(script(work, "Pipeline", [load("create", 30, output={"delay": "1s"}), load("read")]))
    assert r.code == 0 and r.succeeded() == [("CREATE", 30), ("READ", 30)], r.output
    begun = {(kind, path): at for kind, path, at in r.log}
    waits = [begun["GET AT", path] - begun["PUT AT", path] for path in r.objects]
    assert len(waits) == 30 and min(waits) >= 1 and max(waits) < 5, waits


@case
def a_short_handoff_slows_the_first_load(run, work):
    """Four lanes and a queue of two objects are all that the PUTs can be ahead."""
    r = run(script(work, "Pipeline", [load("create", 120, output={"queue": {"limit": 2}}), load("read")]), mode="slow-reads")
    assert r.code == 0 and r.succeeded() == [("CREATE", 120), ("READ", 120)], r.output
    ahead = most = 0
    for kind, path, _ in r.log:
        ahead += {"PUT": 1, "GET": -1}.get(kind, 0)
        most = max(most, ahead)
    assert most <= 2 + 4 + 4, most


@case
def the_last_load_starts_again_with_the_first_object(run, work):
    r = run(script(work, "Pipeline", [load("create", 20), repeated("read")], limits={"time": "2s"}))
    rows = r.succeeded()
    assert r.code == 0 and rows[0] == ("CREATE", 20) and rows[1][1] > 200, (r.output, rows)
    asked = Counter(requests(r, "GET"))
    assert len(asked) == 20 and max(asked.values()) < 1.2 * min(asked.values()), asked
    assert r.loads() == ["Exhausted", "Deadline"]


@case
def a_repeated_object_waits_for_its_time(run, work):
    r = run(script(work, "Pipeline", [load("create", 1, output={"delay": "5s"}), repeated("read", 4)], limits={"time": "1s"}))
    assert r.code == 0 and r.succeeded() == [("CREATE", 1), ("READ", 0)] and not requests(r, "GET"), r.output


@case
def new_objects_go_on_at_once_in_a_step_that_repeats(run, work):
    r = run(script(work, "Pipeline", [repeated("create"), repeated("read")], limits={"time": "2s"}))
    (_, created), (_, read) = r.succeeded()
    assert r.code == 0 and created > 0 and read > 0, r.output
    # Then the limit of a later load ends it, as in any other step.
    r = run(script(work, "Pipeline", [repeated("create"), repeated("read", 10)]))
    assert r.code == 0 and r.succeeded()[1] == ("READ", 10), r.output


@case
def an_object_that_fails_is_not_repeated(run, work):
    """A load without any other object ends."""
    gone = stored(3)
    missing = listing(work, gone, gone, "missing")
    r = run(script(work, "Weighted", [repeated("read", 2000, input=file(missing)), load("create", 20)]))
    assert r.code == 0 and r.succeeded() == [("READ", 0), ("CREATE", 20)], r.output
    assert sorted(requests(r, "GET")) == sorted(gone) and r.loads() == ["Exhausted"] * 2
    # The first GET of each of the two objects fails or both of one do.
    r = run(script(work, "Pipeline", [load("create", 2), repeated("read", 500), load("delete")]),
            damage=lambda number, *_: "broken" if number <= 2 else None)
    left, (kept,) = Counter(requests(r, "GET")), [int(row["CountFail"]) for row in r.rows() if row["OpType"] == "READ"]
    assert r.code == 0 and kept == 2 and sum(left.values()) == (2 if len(left) == 2 else 500) and not requests(r, "DELETE"), left


@case
def a_repeated_object_is_listed_once(run, work):
    objects, out = stored(6), work.with_name(work.name + "-out.csv")
    pool, other = listing(work, objects, objects, "pool"), work.with_name(work.name + "-other.csv")
    both = repeated("read", 24, input=file(pool), output=file(out)), weighted("create", 1, 30, output=file(other))
    alone = ["--load-op-type=read", "--load-op-recycle-mode=true", "--load-op-limit-count=24",
             f"--item-input-file={pool}", f"--item-output-file={out}"]
    with fleet(work) as workers:
        for more in ([], workers.args):
            for kind, loads, args in (("Weighted", both, []), ("", [], alone), ("Pipeline", [
                    load("read", input=file(pool)), repeated("read", 24, output=file(out))], [])):
                [path.unlink(missing_ok=True) for path in (out, other)]
                r = run(script(work, kind, loads, *args, *more), objects=objects)
                assert r.code == 0 and ("READ", 24) in r.succeeded(), r.output
                assert sorted(listed(out)) == sorted(objects) and r.custody()["listed"] == len(objects), listed(out)
                assert kind != "Weighted" or sorted(listed(other)) == sorted(requests(r, "PUT")), listed(other)
    # An earlier operation on the first object ends after its last one has failed.
    out.unlink()
    begun, seen = threading.Event(), Counter()
    def slow_then_broken(_, path, *rest):
        seen[path] += 1
        if path != min(objects):
            # Nobody asks for the first object again before its first request is here.
            assert begun.wait(30)
        elif seen[path] > 1:
            return "broken"
        else:
            begun.set()
            time.sleep(0.5)
    r = run(script(work, "", [], *alone[:2], "--load-op-limit-count=8", *alone[3:]), objects=objects, damage=slow_then_broken)
    assert r.code == 0 and sorted(listed(out)) == sorted(objects)[1:], r.output
    # Its last operation has failed. Only one lane asks for the objects in order.
    out.unlink()
    r = run(script(work, "", [], *alone, "--storage-driver-limit-concurrency=1"), objects=objects,
            damage=lambda number, path, *_: "broken" if number > 18 and path == min(objects) else None)
    assert r.code == 0 and sorted(listed(out)) == sorted(objects)[1:], r.output


@case
def a_single_load_leaves_out_what_failed(run, work):
    everything = stored(12)
    pool, out = listing(work, everything, everything, "pool"), work.with_name(work.name + "-out.csv")
    gone = set(sorted(everything)[::4])
    objects = {path: version for path, version in everything.items() if path not in gone}
    alone = ["--load-op-type=read", "--load-op-recycle-mode=true", f"--item-input-file={pool}"]
    device = fake(Run.options)
    routes = ([], ["--storage-net-interfaces=lo"], ["--storage-driver-type=s3-aws"],
              ["--storage-driver-type=s3-rdma", "--storage-net-interfaces=lo", "--storage-rdma-thresholdBytes=0"])
    with fleet(work, 2) as workers:
        for route in routes:
            for more in ([], workers.args) if len(route) < 2 else ([],):
                out.unlink(missing_ok=True)
                args = [*alone, *route, *more]
                r = run(script(work, "", [], *args, "--load-op-limit-count=100", f"--item-output-file={out}"), objects=objects, device=device)
                seen, (row,) = Counter(requests(r, "GET")), r.rows()
                failed = int(row["CountFail"])
                # Another lane can ask for one of them before the first answer about it.
                assert r.code == 0 and 3 <= failed <= 6 and int(row["CountSucc"]) == 100 - failed, (route, r.output)
                assert sum(seen[path] for path in gone) == failed and r.custody()["stop"] == "Exhausted", seen
                # The others take turns all the same.
                logs = "".join(path.read_text() for path in r.steps[-1].glob("messages*.log"))
                assert more or "3 of 12 objects were not used again" in logs, logs
                left = [seen[path] for path in objects]
                assert sum(left) == 100 - failed and (more or max(left) - min(left) <= 4), (route, left)
                assert sorted(listed(out)) == sorted(objects), (route, listed(out))
                # Without any object left, the load ends, also if it has a time limit or the lanes wait for their turns.
                since = time.monotonic()
                for rate in "0", "4":
                    r = run(script(work, "", [], *args, f"--load-op-limit-rate={rate}", limits={"time": "60s"}), device=device)
                    counts = r.custody()
                    # While the last ones have no answer yet, the four lanes ask for them again.
                    assert r.code == 1 and 12 <= counts["failed"] <= 24 and counts["stop"] == "Exhausted", (route, rate, r.output, counts)
                assert time.monotonic() - since < 40, route


@case
def each_object_has_a_turn_before_any_repeats(run, work):
    everything = stored(6)
    paths = sorted(everything)
    pool = listing(work, everything, paths, "pool")
    def read(count, *args, broken=None, objects=everything, lanes=1):
        r = run(script(work, "", [], "--load-op-type=read", "--load-op-recycle-mode=true", f"--item-input-file={pool}",
                       f"--load-op-limit-count={count}", f"--storage-driver-limit-concurrency={lanes}", *args), objects=objects, damage=broken)
        return r, requests(r, "GET")
    for route in ([], ["--storage-net-interfaces=lo"]):
        for gone in paths[0], paths[1], paths[5]:
            left = {path: version for path, version in everything.items() if path != gone}
            for more in ([], ["--load-op-shuffle=true", "--load-batch-size=4"]):
                for count in 2, 6, 15:
                    r, asked = read(count, *route, *more, objects=left)
                    first, seen = asked[:6], Counter(asked)
                    assert r.code == 0 and len(asked) == count and len(set(first)) == min(count, 6), (route, gone, count, r.output, asked)
                    assert more or first == paths[:count], asked
                    assert seen[gone] == (gone in first) and max(seen[path] - seen[other] for path in left for other in left) <= 1, asked
    # After a failure in a later round, it goes on with the next one.
    seen = Counter()
    def broken(_, path, *rest):
        seen[path] += 1
        return "broken" if path == paths[4] and seen[path] == 2 else None
    r, asked = read(15, broken=broken)
    assert r.code == 0 and asked == [*paths, *paths[:5], paths[5], *paths[:3]], asked


@case
def a_failure_limit_ends_the_step(run, work):
    gone = stored(5)
    read = limited(weighted("read", 50, input=file(listing(work, gone, gone, "missing"))), fail={"count": 1})
    create = limited(weighted("create", 50, 300), rate=100)
    for loads in ([read, create], [create, read]):
        r = run(script(work, "Weighted", loads, "--storage-driver-limit-concurrency=1"))
        assert r.code == 0 and r.count["GET"] == 2 and 0 < r.count["PUT"] < 100, (r.output, r.count)
        assert r.loads() == ["FailureLimit"] * 2 and r.custody()["stop"] == "FailureLimit", r.custody()
    loads = [limited(load("create", 300), rate=100), limited(load("read"), fail={"count": 1}), load("delete")]
    r = run(script(work, "Pipeline", loads, "--storage-driver-limit-concurrency=1"), damage=lambda *_: "broken")
    assert r.code == 0 and r.count["GET"] == 2 and r.count["DELETE"] == 0 and 2 <= r.count["PUT"] < 100, (r.output, r.count)
    assert r.loads() == ["Exhausted", "FailureLimit", "Exhausted"], r.custody()


@case
def a_failure_limit_does_not_wait_for_a_slow_operation(run, work):
    """The others start nothing while it ends."""
    objects = stored(3)
    here = min(objects)
    read = limited(weighted("read", 50, input=file(listing(work, objects, objects, "some"))), fail={"count": 1})
    create = limited(weighted("create", 50, 25), rate=15)
    r = run(script(work, "Weighted", [read, create]), objects={here: objects[here]}, damage=lambda *_: time.sleep(2))
    assert r.code == 0 and r.count["GET"] == 3 and r.count["PUT"] < 10, (r.output, r.count)
    assert r.loads() == ["FailureLimit"] * 2, r.custody()


@case
def an_operation_that_never_ends_takes_its_object_along(run, work):
    """Its first one has succeeded, and nobody knows how the second one ends."""
    objects, out = stored(1), work.with_name(work.name + "-out.csv")
    ((_, body, _),), = objects.values()
    pool = listing(work, objects, objects, "one")
    read = repeated("read", input=file(pool))
    read["load"]["op"]["wait"] = {"limit": 1}
    alone = ["--load-op-type=read", "--load-op-recycle-mode=true", f"--item-input-file={pool}", f"--item-output-file={out}",
             "--load-op-wait-limit=1", "--load-step-limit-time=1s"]
    for route in ([], ["--storage-net-interfaces=lo"]):
        for kind, loads, more in (("Pipeline", [read, load("delete")], []), ("", [], alone)):
            out.unlink(missing_ok=True)
            r = run(script(work, kind, loads, *more, *route, "--storage-driver-limit-concurrency=1", limits={"time": "1s"}),
                    objects=objects, damage=lambda number, *_: time.sleep(3) if number == 2 else None)
            custody = json.loads((r.steps[-1] / "custody.json").read_text())
            assert r.code == 1 and custody["unresolved"] == 1 and r.count["GET"] == 2, (r.output, custody)
            assert not r.count["DELETE"] and (loads or (custody["listed"], listed(out)) == (0, [])), custody


@case
def a_stopped_step_deletes_nothing_that_was_still_read(run, work):
    """The first load would hand over all objects at its own end."""
    objects = stored(50)
    read = repeated("read", input=file(listing(work, objects, objects, "pool")))
    loads = [drive | {"storage": {"driver": {"limit": {"concurrency": n}, "threads": n}}} for drive, n in ((read, 1), (load("delete"), 16))]
    for stop, code, reason in ((None, 0, "Deadline"), (lambda server: server.count["GET"] > 50, 1, "Cancelled")):
        r = run(script(work, "Pipeline", loads, limits={"time": "3s" if code == 0 else "60s"}), objects=objects, stop=stop)
        assert r.code == code and r.loads() == [reason] * 2 and r.count["GET"] > 50, (r.output, r.custody())
        assert not r.count["DELETE"] and len(r.objects) == 50, r.count


@case
def a_load_without_any_object_left_ends_at_once(run, work):
    """It does not wait until a slower one takes its share."""
    gone = stored(50)
    read = weighted("read", 50, 200, input=file(listing(work, gone, gone, "missing")))
    read["load"]["op"]["recycle"] = {"mode": True}
    steady = {"output": {"metrics": {"steady": {"min": {"duration": 0, "turnovers": 1}}}}}
    r = run(script(work, "Weighted", [read, limited(weighted("create", 50, 80), rate=25)], "--storage-driver-limit-concurrency=1",
                   "--storage-driver-limit-queue-input=1", **steady))
    with (r.steps[0] / "metrics.steady.total.csv").open(newline="") as f:
        reads, creates = csv.DictReader(f)
    assert r.code == 0 and r.count["GET"] == 50 and r.succeeded() == [("READ", 0), ("CREATE", 80)], r.output
    assert float(reads["StepDuration[s]"]) < 2 < float(creates["StepDuration[s]"]), (reads, creates)


@case
def a_finished_load_ends_those_before_it(run, work):
    """The one after it still gets what is finished."""
    r = run(script(work, "Pipeline", [load("create"), load("read"), load("read", 30), load("delete")]))
    created, read, *rest = r.succeeded()
    assert r.code == 0 and rest == [("READ", 30), ("DELETE", 30)] and created[1] >= read[1] >= 30, r.output
    assert r.loads() == ["Exhausted"] * 4 and len(r.objects) == created[1] - 30
    # Also if its lanes wait, for room or for the rate limit.
    for first in (load("create", 100_000, output={"queue": {"limit": 5}}), limited(load("create", 100_000), rate=20)):
        begun = time.monotonic()
        r = run(script(work, "Pipeline", [first, load("read", 10)]))
        created, read = r.succeeded()
        assert r.code == 0 and read[1] == 10 and created[1] < 1000 and time.monotonic() - begun < 20, r.output
    with fleet(work) as workers:
        r = run(script(work, "Pipeline", [load("create"), load("read", 30)], *workers.args))
        assert r.code == 0 and r.succeeded()[1] == ("READ", 30), r.output


@case
def the_steady_window_lasts_until_the_last_operation_starts(run, work):
    steady = {"output": {"metrics": {"steady": {"min": {"duration": 0, "turnovers": 1}}}}}
    r = run(script(work, "Pipeline", [load("create", 8), limited(load("read"), rate=8)], **steady))
    with (r.steps[0] / "metrics.steady.total.csv").open(newline="") as f:
        (row,) = (row for row in csv.DictReader(f) if row["OpType"] == "READ")
    assert r.code == 0 and int(row["CountSucc"]) >= 5 and float(row["StepDuration[s]"]) > 0.6, row


@case
def a_time_limit_ends_all_loads(run, work):
    r = run(script(work, "Pipeline", [load("create"), load("read"), load("delete")], limits={"time": "1s"}))
    (_, puts), (_, gets), (_, deletes) = r.succeeded()
    assert r.code == 0 and puts >= gets >= deletes > 0 and len(r.objects) == puts - deletes, r.output
    custody = r.custody()
    assert custody["stop"] == "Deadline" and custody["unresolved"] == 0, custody


@case
def an_interrupted_step_accounts_for_all_loads(run, work):
    for kind, loads in (("Pipeline", [load("create"), load("read"), load("delete")]),
                        ("Weighted", [weighted("create", 50), weighted("create", 50)])):
        r = run(script(work, kind, loads, limits={"time": "60s"}), stop=lambda server: server.count["PUT"] > 100)
        done = sum(n for _, n in r.succeeded())
        assert r.code == 1 and r.custody()["stop"] == "Cancelled", r.output
        assert r.custody()["unresolved"] == 0 and done == r.count["PUT"] + r.count["GET"] + r.count["DELETE"]


@case
def weights_share_the_operations(run, work):
    objects = stored(50)
    pool = listing(work, objects, objects, "pool")
    read = weighted("read", 80, input=file(pool))
    read["load"]["op"]["recycle"] = {"mode": True}
    r = run(script(work, "Weighted", [weighted("create", 20), read], "--storage-driver-limit-queue-input=10", limits={"time": "2s"}),
            objects=objects)
    (_, puts), (_, gets) = r.succeeded()
    assert r.code == 0 and puts == r.count["PUT"] and gets == r.count["GET"] and puts > 100, (r.output, puts, gets)
    # The step can end within a round of 100 operations.
    assert abs(gets - 4 * puts) <= 100, (puts, gets)
    assert set(requests(r, "GET")) == set(objects) and not set(requests(r, "PUT")) & set(objects)
    assert "Weights" not in (r.steps[0] / "messages.log").read_text()


@case
def a_weight_of_zero_never_runs(run, work):
    r = run(script(work, "Weighted", [weighted("create", 0), weighted("create", 5, 40)], limits={"time": "20s"}))
    assert r.code == 0 and r.succeeded() == [("CREATE", 0), ("CREATE", 40)], r.output
    notes = (r.steps[0] / "messages.log").read_text()
    assert "Weights [0, 5]: the positive ones sum below 100, so the weight throttle uses [0, 100]" in notes, notes
    # Nor does it create a bucket.
    with fleet(work) as workers:
        for more in ([], workers.args):
            loads = [weighted("create", 0, 5, output={"path": "/new"}), weighted("create", 5, 40)]
            r = run(script(work, "Weighted", loads, *more))
            assert r.code == 0 and r.succeeded() == [("CREATE", 0), ("CREATE", 40)], r.output
            assert len(r.objects) == 40 and "/new" not in [path for _, path, _ in r.log], r.log[:9]


@case
def weighted_loads_can_have_ids_and_files_of_their_own(run, work):
    outputs = [work.with_name(f"{work.name}-{i}.csv") for i in range(2)]
    loads = [weighted("create", 50, n, id=id, output=file(out)) for n, id, out in zip((30, 40), ("first", "last"), outputs)]
    r = run(script(work, "Weighted", loads, "--output-metrics-average-period=1"))
    # The last load names the step.
    assert r.code == 0 and [step.name for step in r.steps] == ["first", "last"], r.output
    totals = {}
    for step in r.steps:
        with (step / "metrics.total.csv").open(newline="") as f:
            (row,) = csv.DictReader(f)
        (result,) = xml.fromstring((step / "result.xml").read_text()).findall("result")
        assert result.attrib["id"] == step.name, result.attrib
        totals[step.name] = int(row["CountSucc"])
        with (step / "metrics.csv").open(newline="") as f:
            times = [row["DateTimeISO8601"] for row in csv.DictReader(f)]
        assert times and len(times) == len(set(times)), times
        config = (step / "config.yaml").read_text()
        assert [other for other in totals if f"id: {other}\n" in config] == [step.name], config
    assert totals == {"first": 30, "last": 40}, totals
    assert not (r.steps[0] / "custody.json").exists() and r.custody()["accepted"] == 70
    created = [listed(path) for path in outputs]
    assert list(map(len, created)) == [30, 40] and sorted(sum(created, [])) == sorted(r.objects)
    # Nothing may be added to the results of an earlier step.
    again = run(script(work, "Weighted", loads), directory=r.work)
    assert again.code == 1 and not again.log, again.output


@case
def equal_settings_never_give_equal_names(run, work):
    naming = {"naming": {"type": "serial", "seed": 5}}
    r = run(script(work, "Weighted", [weighted("create", 50, 200, **naming), weighted("create", 50, 200, **naming)]))
    puts = requests(r, "PUT")
    assert r.code == 0 and len(puts) == len(set(puts)) == 400, r.output
    # Nor do two steps with one load each.
    steps = [requests(run(script(work, "Weighted", [weighted("create", 50, 20, **naming)])), "PUT") for _ in range(2)]
    assert len(set(sum(steps, []))) == 40, steps


@case
def a_list_is_never_one_of_the_results(run, work):
    """These are written last, and would replace it."""
    first, last = weighted("create", 50, 5, id="first"), weighted("create", 50, 5, id="last")
    for i, name in enumerate(["first/metrics.total.csv", "last/result.xml", "first/../last/metrics.csv", "several/Custody.json",
                              "last/operation.lifecycle.node-000.csv", "first/metrics.bucket.total.csv", "first/objects.csv"]):
        home = work / str(i)
        out = home / "log" / name
        if name.startswith("several"):
            command = script(work, "", [], "--load-op-type=create", "--load-op-limit-count=5", f"--item-output-file={out}")
        else:
            last["item"]["output"] = file(out)
            command = script(work, "Weighted", [first, last])
        r = run(command, directory=home)
        if name == "first/objects.csv":
            assert r.code == 0 and len(listed(out)) == 5, r.output
        else:
            assert r.code == 1 and "cannot be a result file of a step" in r.output and not requests(r, "PUT"), (name, r.output)
    # Links lead there as well, even if nothing is there before the step.
    for i, name in enumerate(["link/../first/metrics.total.csv", "link/result.xml", "none/result.xml"]):
        home = work / f"linked-{i}"
        home.mkdir()
        (home / "link").symlink_to("log/last")
        last["item"]["output"] = file(home / name)
        r = run(script(work, "Weighted", [first, last]), directory=home)
        reason = "cannot create fresh item output" if name.startswith("none") else "cannot be a result file of a step"
        assert r.code == 1 and reason in r.output and not requests(r, "PUT"), (name, r.output)


@case
def steps_that_cannot_work_are_refused(run, work):
    objects = stored(5)
    some = listing(work, objects, objects, "some")
    same = {"output": file(work / "same.csv")}
    again = {"input": file(some), "output": {"path": "/fixture/a,b"}}
    bare = work.with_name("bare.csv")
    bare.write_text("k,0,5,0/0\n")
    bare = file(bare) | {"path": "/fixture/a,b"}
    for kind, loads, more, reason in [
            ("Pipeline", [], {}, "needs 1 to 64 loads, add each with append()"),
            ("Weighted", [], {}, "needs 1 to 64 loads, add each with append()"),
            ("Pipeline", [load("create", 1)] * 65, {}, "needs 1 to 64 loads"),
            ("Pipeline", [load("create", 5), load("create")], {}, "load 2: only the first load of a pipeline can be a CREATE"),
            ("Pipeline", [load("create", 5), load("blow")], {}, "load 2: "),
            # Nobody could list what the last load has deleted.
            ("Pipeline", [load("create", 3, naming={"prefix": "a,b"}), load("delete", output=file(work / "gone.csv"))], {},
             "load 1: item.naming.prefix and item.output.path cannot have a comma"),
            ("Pipeline", [load("create", **again), load("read", output=file(work / "gone.csv"))], {},
             "load 1: item.naming.prefix and item.output.path cannot have a comma"),
            ("Weighted", [weighted("create", 50, **again | {"output": again["output"] | file(work / "gone.csv")})], {},
             "load 1: item.naming.prefix and item.output.path cannot have a comma"),
            ("Pipeline", [load("read", input=bare), load("delete", output=file(work / "gone.csv"))], {},
             "load 1: item.input.path cannot have a comma"),
            ("Pipeline", [load("read", input=bare, output=file(work / "gone.csv"))], {}, "load 1: item.input.path cannot have a comma"),
            ("Weighted", [weighted("create", 0, 5), weighted("create", -3, 5)], {}, "load.op.weight above 0"),
            ("Weighted", [weighted("create", 50, 5, **same), weighted("create", 50, 5, **same)], {}, "an item.output.file of its own"),
            ("Weighted", [weighted("create", 50, 5)], {"storage": {"integrity": {"mode": "metadata"}}}, "load 1: ")]:
        r = run(script(work, kind, loads, **more), objects=objects)
        assert r.code == 1 and reason in r.output and not r.log, (kind, loads[:2], r.code, r.output)


@case
def only_a_name_without_a_path_needs_the_input_path(run, work):
    objects = stored(4)
    items, out = (work.with_name(f"{work.name}-{name}.csv") for name in ("items", "out"))
    rows = [f"{path},0,{len(v[-1][1])},0/0\n" for path, v in objects.items()]
    with fleet(work) as workers:
        for more in ([], workers.args):
            for bare in (False, True):
                out.unlink(missing_ok=True)
                items.write_text("".join(rows) + "k,0,5,0/0\n" * bare)
                step = ["--load-op-type=read", f"--item-input-file={items}", "--item-input-path=/fixture/a,b", f"--item-output-file={out}"]
                r = run(script(work, "", [], *step, *more), objects=objects)
                if bare:
                    assert r.code == 1 and "item.input.path cannot have a comma" in r.output and not r.log, r.output
                else:
                    assert r.code == 0 and sorted(listed(out)) == sorted(objects), r.output


@case
def the_path_of_a_mock_is_not_in_its_item_list(run, work):
    items, out = (work.with_name(f"{work.name}-{name}.csv") for name in ("items", "out"))
    items.write_text("".join(f"k{i},0,10,0/0\n" for i in range(6)))
    with fleet(work) as workers:
        for more in ([], workers.args):
            for names in ("--load-op-limit-count=6", f"--item-input-file={items}"):
                out.unlink(missing_ok=True)
                item = {"data": {"size": "10KB"}, "output": {"path": "/fixture/a,b", "file": str(out)}}
                r = run(script(work, "", [], names, *more, item=item, storage={"driver": {"type": "dummy-mock"}}))
                assert r.code == 0 and len(listed(out)) == 6, (names, r.output)
                assert not any("/" in name for name in listed(out)), listed(out)
        items.write_text("k0,0,10,0/0\n/,0,10,0/0\n"), out.unlink()
        r = run(script(work, "", [], f"--item-input-file={items}", *workers.args, item=item,
                       storage={"driver": {"type": "dummy-mock"}}))
        assert r.code == 1 and "an object without a name" in r.output and not out.exists(), r.output


@case
def bound_paths_do_the_same(run, work):
    device = fake(Run.options)
    objects = stored(20, 20000)
    pool = listing(work, objects, objects, "pool")
    steps = [("Pipeline", [load("create", 80), load("read"), load("delete")], [80, 80, 80]),
             ("Weighted", [weighted("create", 50, 40), weighted("read", 50, input=file(pool))], [40, 20])]
    for kind, loads, expected in steps:
        for route in (["--storage-net-interfaces=lo"], rdma_integrity.ENGINE):
            rdma = route is rdma_integrity.ENGINE
            r = run(script(work, kind, loads, *route, size="20KB"), objects=objects, device=device if rdma else None)
            assert r.code == 0 and [n for _, n in r.succeeded()] == expected, r.output
            assert r.count["token"] == (r.count["GET"] + r.count["PUT"] if rdma else 0), r.count
            with (r.steps[0] / "nic.paths.csv").open(newline="") as f:
                rows = list(csv.DictReader(f))
            assert [row["context_index"] for row in rows if row["row"] == "none"] == [str(i) for i in range(len(loads))], rows
            for i, n in enumerate(expected):
                assert sum(int(row["succeeded"]) for row in rows if row["context_index"] == str(i)) == n, rows
            end = rows[-1]
            assert end["row"] == "end" and end["complete"] == "true" and int(end["succeeded"]) == sum(expected), end
            assert end["rdma_succeeded"] == (str(r.count["token"]) if rdma else ""), end
            assert {c["route"] for c in contexts(r)} == {"nic_set"}


@case
def workers_share_every_load(run, work):
    objects = stored(40)
    pool = sorted(objects)[:10]
    left = work.with_name(work.name + "-left.csv")
    outputs = [work.with_name(f"{work.name}-{i}.csv") for i in range(2)]
    device = fake(Run.options)
    with fleet(work) as workers:
        for more in ([], ["--storage-net-interfaces=lo"]):
            left.unlink(missing_ok=True), [path.unlink(missing_ok=True) for path in outputs]
            r = run(script(work, "Pipeline", [load("create", 100), load("read"), load("read", output=file(left))], *more, *workers.args))
            assert r.code == 0 and r.succeeded() == [("CREATE", 100), ("READ", 100), ("READ", 100)], r.output
            assert sorted(listed(left)) == sorted(r.objects) and len(r.objects) == 100
            parts = []
            for i in range(3):
                with (r.steps[0] / f"metrics.total.node-{i:03}.csv").open(newline="") as f:
                    parts.append([int(row["CountSucc"]) for row in csv.DictReader(f)])
            assert [sum(part) for part in zip(*parts)] == [100] * 3 and all(len(set(part)) == 1 for part in parts), parts
            # Two objects are not enough for three workers, which have other work.
            loads = [weighted("create", 5, 60, id="puts", output=file(outputs[0])),
                     weighted("read", 3, input=file(listing(work, objects, pool[:2], "two"))),
                     weighted("delete", 2, id="last", input=file(listing(work, objects, sorted(objects)[10:], "old")), output=file(outputs[1]))]
            r = run(script(work, "Weighted", loads, *more, *workers.args), objects=objects)
            assert r.code == 0 and [step.name for step in r.steps] == ["last", "puts", "several"], r.output
            assert [n for n in (r.custody(0)["loads"][i]["accepted"] for i in range(3))] == [60, 2, 30], r.custody(0)
            assert sorted(listed(outputs[0])) == sorted(requests(r, "PUT")) and sorted(listed(outputs[1])) == sorted(objects)[10:]
            assert sorted(requests(r, "GET")) == pool[:2]
            for step, expected in zip(r.steps, ([("DELETE", 30)], [("CREATE", 60)], [("READ", 2)])):
                with (step / "metrics.total.csv").open(newline="") as f:
                    assert [(row["OpType"], int(row["CountSucc"])) for row in csv.DictReader(f)] == expected, step
            notes = (r.steps[0] / "messages.log").read_text()
            assert notes.count("Weights [5, 3, 2]: ") == notes.count("uses [50, 30, 20]") == 1, notes
        # All loads belong to one run.
        r = run(script(work, "Weighted", [weighted("create", 1, 9) | {"run": {"id": 78}}, weighted("create", 1, 9)], *workers.args))
        assert r.code == 0 and r.succeeded() == [("CREATE", 9)] * 2, r.output


@case
def a_worker_without_objects_stays_idle(run, work):
    objects = stored(2)
    with fleet(work) as workers:
        for more in ([], ["--storage-net-interfaces=lo"]):
            r = run(script(work, "Pipeline", [load("read", input=file(listing(work, objects, objects, "two"))), load("delete")],
                           *more, *workers.args), objects=objects)
            assert r.code == 0 and r.succeeded() == [("READ", 2), ("DELETE", 2)] and not r.objects, r.output
            stops = [json.loads((r.steps[0] / f"custody.node-{i:03}.json").read_text())["stop"] for i in range(3)]
            assert stops == ["Exhausted", "Exhausted", "Idle"], stops
            # Nobody else would do its share of a count.
            loads = [load("read", input=file(listing(work, objects, objects, "two"))), repeated("read", 20)]
            r = run(script(work, "Pipeline", loads, *more, *workers.args), objects=objects)
            assert r.code == 1 and "requires an item per participant" in r.output and not requests(r, "GET"), r.output


@case
def a_lost_worker_fails_the_step(run, work):
    with fleet(work) as workers:
        r = run(script(work, "Pipeline", [load("create"), load("read")], *workers.args, limits={"time": "30s"}),
                stop=lambda server: server.count["GET"] > 100, act=workers.kill_one)
        assert r.code == 1 and "incomplete worker evidence" in r.output, r.output
        assert not (r.steps[0] / "custody.json").exists(), list(r.steps[0].iterdir())


@case
def the_display_shows_when_everything_is_done(run, work):
    objects = stored(3)
    for kind, loads in (("Pipeline", [load("create", 1), repeated("read", 10), load("delete")]),
                        ("Pipeline", [load("read", input=file(listing(work, objects, objects, "pool"))), load("delete")]),
                        ("Weighted", [weighted("create", 0, 40), weighted("create", 5, 40)])):
        command = script(work, kind, loads, storage={"driver": {"type": "dummy-mock"}})
        r = run(["--scenario", command[1].partition("=")[2]])
        shown = [line for line in r.output.splitlines() if "success=" in line]
        assert r.code == 0 and "100%" in shown[-1], r.output


@case
def a_mock_run_deletes_what_it_created(run, work):
    r = run(["mock", "-n", "500", "-t", "4", "--cleanup"])
    assert r.code == 0 and r.succeeded() == [("CREATE", 500), ("DELETE", 500)] and not r.log, r.output
    # The display counts both towards the end of the step.
    shown = [line for line in r.output.splitlines() if "success=" in line][-2:]
    assert all("success=500" in line and "100%" in line for line in shown), r.output
    with fleet(work) as workers:
        r = run(["mock", "-n", "500", "-t", "4", "--cleanup", *workers.args])
        assert r.code == 0 and r.succeeded() == [("CREATE", 500), ("DELETE", 500)], r.output


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
