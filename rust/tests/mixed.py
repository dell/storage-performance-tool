"""Mixed steps of the unmodified binary against a loopback S3 server.

The server notes every request. GET and STAT may only ask for objects of the
pool, a DELETE takes the oldest object that is still there, and the results of
each operation have to be what the server counted.
"""

import csv
import json
import time
import xml.etree.ElementTree as xml
from collections import Counter

import integrity
import rdma_integrity
from integrity import fleet, inventory, stored
from rdma_integrity import fake, prepare

NAMES = {"READ": "GET", "CREATE": "PUT", "DELETE": "DELETE", "STAT": "HEAD"}


class Storage(rdma_integrity.Storage):
    def reply(self, status, *args, **settings):
        if self.command == "PUT":
            # Before the client knows, so nothing can happen to the object yet.
            with self.server.lock:
                self.server.log.append(("PUT" if status == 200 else "REFUSED", *self.target()))
        super().reply(status, *args, **settings)

    def note(self, kind=None):
        path, version = self.target()
        with self.server.lock:
            self.server.log.append((kind or self.command, path, version))
            self.server.count[self.command] += 1
        return path

    def do_HEAD(self):
        if "/" not in self.target()[0][1:]:
            return self.reply(404 if self.target()[0] in ("/gone", "/new") else 200)
        path = self.note()
        self.reply(200 if path in self.server.objects else 404)

    def do_GET(self):
        with self.server.lock:
            self.server.log.append((self.command, *self.target()))
        super().do_GET()

    def do_PUT(self):
        if self.server.mode == "seeds only" and self.server.count["PUT"] >= 9:
            self.receive()
            return self.reply(403)
        super().do_PUT()

    def do_DELETE(self):
        path, version = self.note(), self.target()[1]
        with self.server.lock:
            # Without a version, all of them. A marker would only hide them.
            held = self.server.objects.pop(path, [])
            left = [entry for entry in held if version and entry[0] != version]
            if left:
                self.server.objects[path] = left
            self.server.log.append(("REMOVED" if len(left) < len(held) else "ABSENT", path, ""))
        self.reply(204)


class Run(rdma_integrity.Run):
    storage = Storage

    def __init__(self, *args, **settings):
        super().__init__(*args, **settings)
        replaced = {path for kind, path, _ in self.log if kind in ("PUT", "REFUSED")} & set(settings.get("objects") or {})
        assert not replaced, f"wrote to objects that it only reads or deletes: {replaced}"

    def rows(self, step=-1):
        """The totals of each operation, once all files agree on them."""
        step = self.steps[step]
        with (step / "metrics.total.csv").open(newline="") as f:
            lines = list(csv.DictReader(f))
        rows = {row["OpType"]: row for row in lines}
        assert [row["OpType"] for row in lines] == [op for op in NAMES if op in rows], lines
        if (step / "metrics.csv").exists():
            with (step / "metrics.csv").open(newline="") as f:
                assert {row["OpType"] for row in csv.DictReader(f)} == set(rows)
        results = xml.fromstring((step / "result.xml").read_text()).findall("result")
        assert [result.attrib["operation"] for result in results] == list(rows), results
        # One row for each host, whatever the number of operations.
        with (step / "operation.lifecycle.csv").open(newline="") as f:
            assert {str(len(list(csv.DictReader(f))))} == {row["NodeCount"] for row in rows.values()}
        done = sum(int(row["CountSucc"]) for row in rows.values())
        custody = json.loads((step / "custody.json").read_text())
        assert custody["terminally_reconciled"] and custody["accepted"] == done, (custody, done)
        return rows

    def succeeded(self, step=-1):
        return {op: int(row["CountSucc"]) for op, row in self.rows(step).items()}

    def created(self, step=-1):
        with (self.steps[step] / "put-remaining.csv").open(newline="") as f:
            return [row[0] for row in csv.reader(f)]


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def script(work, weights, limits, *args, pool=None, path=None, deletes=None, more=None, output="/fixture"):
    """A mixed step of an own script, on the engine command."""
    op = {"weights": {"get": 0, "put": 0, "delete": 0, "stat": 0} | weights}
    if deletes:
        op["delete"] = {"input": {"file": str(deletes)}}
    item = {"data": {"size": "10KB"}, "output": {"path": output}}
    if pool:
        item["input"] = {"file": str(pool), **({"path": path} if path else {})}
    config = {"load": {"op": op, "step": {"id": "mix", "limit": limits}}, "item": item, **(more or {})}
    source = work.with_name(work.name + ".js")
    source.write_text(f"MixedLoad.config({json.dumps(config)}).run();\n")
    return ["engine", f"--run-scenario={source}", "--run-id=77", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args]


def listing(work, objects, names, name):
    """An items file without a header, as an earlier step saves it."""
    path = work.with_name(f"{work.name}-{name}.csv")
    path.write_text("".join(f"{key},0,{len(objects[key][-1][1])},0/0\n" for key in names))
    return path


def requests(run, *kinds):
    return [path for kind, path, _ in run.log if kind in kinds]


@case
def a_run_removes_everything_that_it_creates(run, work):
    r = run(["mixed", "-d", "1s", "--seed-objects", "40", "-t", "4", "-o", "10KB", "--cleanup"])
    assert r.code == 0 and not r.objects, r.output
    assert [step.name.split("-", 3)[3] for step in r.steps] == ["seed", "mixed", "cleanup-seed", "cleanup-put"]
    done = r.succeeded(1)
    created = r.created(1)
    puts = requests(r, "PUT")
    assert sorted(created) == sorted(puts[40:]) and len(created) == done["CREATE"] > 0, done
    assert set(requests(r, "GET", "HEAD")) <= set(puts[:40])
    assert (r.count["GET"], r.count["HEAD"]) == (done["READ"], done["STAT"]), done
    assert r.count["DELETE"] == 40 + len(created) + done["DELETE"] and done["DELETE"] > 0, done
    # The cleanup asks for all of them again, as in v5.
    assert len(requests(r, "ABSENT")) == done["DELETE"]
    assert all(int(row["CountFail"]) == 0 for row in r.rows(1).values())
    notes = (r.steps[1] / "messages.log").read_text()
    assert "schedule {CREATE=15, READ=45, DELETE=10, STAT=30}" in notes, notes
    assert "loaded 40 seed items" in notes and f"lists all {len(created)} items the step created" in notes, notes


@case
def each_operation_gets_its_share(run, work):
    objects = stored(300)
    pool, deletes = sorted(objects)[:50], sorted(objects)[50:]
    weights = {"get": 45, "put": 15, "delete": 10, "stat": 30}
    r = run(script(work, weights, {}, "--load-op-limit-count=2000", pool=listing(work, objects, pool, "pool"),
                   deletes=listing(work, objects, deletes, "deletes")), objects=objects)
    assert r.code == 0 and r.succeeded() == {"READ": 900, "CREATE": 300, "DELETE": 200, "STAT": 600}, r.output
    asked = Counter(requests(r, "GET", "HEAD"))
    assert set(asked) == set(pool) and max(asked.values()) < 90, asked
    # Each object is deleted once, and those of the file come first.
    assert sorted(requests(r, "REMOVED")) == sorted(requests(r, "DELETE"))
    assert set(requests(r, "DELETE")) == set(deletes[:200])
    assert len(r.objects) == 300 + 300 - 200
    sizes = {op: int(row["Size"]) for op, row in r.rows().items()}
    assert sizes["CREATE"] == 300 * 10240 and sizes["DELETE"] == sizes["STAT"] == 0, sizes
    assert 900 * 5000 <= sizes["READ"] < 900 * 5300, sizes


@case
def an_input_path_completes_the_names_of_both_files(run, work):
    objects = stored(20)
    pool, deletes = sorted(objects)[:10], sorted(objects)[10:]
    files = [listing(work, objects, names, name) for name, names in (("pool", pool), ("deletes", deletes))]
    for file in files:
        file.write_text(file.read_text().replace("/fixture/", ""))
    r = run(script(work, {"get": 40, "put": 30, "delete": 30}, {}, "--load-op-limit-count=100", pool=files[0],
                   path="/fixture", deletes=files[1]), objects=objects)
    read = set(requests(r, "GET"))
    assert r.code == 0 and read and read <= set(pool), r.output
    assert all(int(row["CountFail"]) == 0 for row in r.rows().values()), r.rows()
    assert set(deletes) <= set(requests(r, "REMOVED")) and not requests(r, "ABSENT"), r.log


@case
def the_oldest_object_is_deleted_first(run, work):
    objects = stored(3)
    old = sorted(objects, reverse=True)
    r = run(script(work, {"put": 50, "delete": 50}, {}, "--load-op-limit-count=200",
                   "--storage-driver-limit-concurrency=1", deletes=listing(work, objects, old, "old")), objects=objects)
    assert r.code == 0, r.output
    deleted, created = requests(r, "DELETE"), requests(r, "PUT")
    assert len(deleted) > 50 and deleted == (old + created)[:len(deleted)], deleted
    done = r.succeeded()
    # Nothing was left to delete at times, so a PUT took the place.
    assert done == {"CREATE": len(created), "DELETE": len(deleted)} and sum(done.values()) == 200, done
    assert r.created() == created and not requests(r, "ABSENT")


@case
def only_a_delete_names_a_version(run, work):
    objects = {path: [("old/+=", data, meta), ("new", data[:9], {})]
               for path, ((_, data, meta),) in stored(40).items()}
    pool = {path: objects[path][1:] for path in sorted(objects)[:10]}
    deletes = {path: objects[path][:1] for path in sorted(objects)[10:]}
    r = run(script(work, {"get": 25, "stat": 25, "put": 25, "delete": 25}, {}, "--load-op-limit-count=200",
                   pool=inventory(work, pool, "pool"), deletes=inventory(work, deletes, "deletes")),
            objects=objects, versioned=True)
    assert r.code == 0, r.output
    versions = {kind: {version for k, path, version in r.log if k == kind and path in objects}
                for kind in ("GET", "HEAD", "DELETE")}
    assert versions == {"GET": {""}, "HEAD": {""}, "DELETE": {"old/+="}}, versions
    assert {version for k, path, version in r.log if k == "DELETE" and path not in objects} == {""}
    for path in set(requests(r, "REMOVED")) & set(objects):
        assert r.objects[path] == objects[path][1:], r.objects[path]


@case
def a_refused_object_is_never_deleted(run, work):
    r = run(script(work, {"put": 60, "delete": 40}, {}, "--load-op-limit-count=300"), mode="refuse-some")
    assert r.code == 0, r.output
    refused, created = requests(r, "REFUSED"), requests(r, "PUT")
    rows = r.rows()
    assert int(rows["CREATE"]["CountFail"]) == len(refused) > 50 and int(rows["DELETE"]["CountFail"]) == 0, rows
    assert not set(refused) & set(requests(r, "DELETE")) and not requests(r, "ABSENT")
    assert sorted(r.created()) == sorted(created) and set(r.objects) <= set(created)
    assert "HTTP 503" in (r.steps[0] / "errors.log").read_text()


@case
def a_refused_payload_never_reaches_an_object_to_read(run, work):
    """One lane does all of it, so a GET follows many of the refused PUTs."""
    device = fake(Run.options)
    objects = stored(3, 20000)
    for route in ([], ["--storage-net-interfaces=lo"], rdma_integrity.ENGINE):
        pool = listing(work, objects, objects, "pool")
        r = run(script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=200", *route, rdma_integrity.ONE, pool=pool),
                objects=objects, mode="refuse-some", device=device if route is rdma_integrity.ENGINE else None)
        assert r.code == 0, r.output
        done, created, refused = r.succeeded(), requests(r, "PUT"), requests(r, "REFUSED")
        assert done == {"READ": r.count["GET"], "CREATE": len(created)}, (done, r.count)
        assert sum(done.values()) + len(refused) == 200 and len(refused) > 20 and sorted(r.created()) == sorted(created)
        assert all(r.objects[path] == objects[path] for path in objects)


@case
def a_fixed_naming_seed_leaves_the_seeded_objects(run, work):
    r = run(["mixed", "-d", "1s", "--seed-objects", "20", "-t", "4", "-o", "1KB", "--engine-override=item.naming.seed=5"])
    assert r.code == 0, r.output
    puts, rows = requests(r, "PUT"), r.rows()
    assert len(set(puts)) == len(puts) == 20 + int(rows["CREATE"]["CountSucc"]) > 20, rows
    assert not set(puts[:20]) & set(requests(r, "DELETE")) and not requests(r, "ABSENT")
    assert all(int(row["CountFail"]) == 0 for row in rows.values()), rows


@case
def seeds_leave_the_objects_to_delete(run, work):
    """An earlier run with the same naming settings has created them."""
    objects = {f"/fixture/a/{n}": body for n, body in zip(range(6, 16), stored(10).values())}
    naming = {"type": "serial", "seed": 5, "prefix": "a/"}
    old = listing(work, objects, objects, "old")
    for given in "--delete-items-file", "--engine-override=load.op.delete.input.file":
        r = run(["mixed", "-d", "1s", "-t", "2", "-o", "1KiB", "--seed-objects", "10", "--prefix-shards", "0",
                 f"{given}={old}", "--engine-override=load.op.limit.count=200",
                 *(f"--engine-override=item.naming.{key}={value}" for key, value in naming.items())], objects=objects)
        puts, rows = requests(r, "PUT"), r.rows()
        assert r.code == 0 and all(int(row["CountFail"]) == 0 for row in rows.values()), (r.output, rows)
        assert set(requests(r, "GET", "HEAD")) <= set(puts[:10]) and not set(puts) & set(objects), puts
        assert all(path.startswith("/fixture/a/") for path in puts), puts


@case
def the_last_config_names_the_list_to_delete(run, work):
    """Whether it names the setting with a path or with objects."""
    objects = stored(30)
    parts = [sorted(objects)[i:i + 10] for i in (0, 10, 20)]
    pool, old, new = (listing(work, objects, part, name) for part, name in zip(parts, ("pool", "old", "new")))
    args = script(work, {"get": 50, "delete": 50}, {}, pool=pool)
    source = work.with_name(work.name + ".js")
    step = source.read_text().removesuffix(".run();\n")
    flat = {"load-op-delete-input-file": str(old), "load-op-limit-count": 50}
    nested = {"load": {"op": {"delete": {"input": {"file": str(new)}}, "limit": {"count": 40}}}}
    for first, last, count, listed in ((flat, nested, 40, parts[2]), (nested, flat, 50, parts[1])):
        source.write_text(f"{step}.config({json.dumps(first)}).config({json.dumps(last)}).run();\n")
        r = run(args, objects=objects)
        assert r.code == 0 and r.count["GET"] + r.count["DELETE"] == count, (r.output, r.count)
        assert set() < set(requests(r, "REMOVED")) <= set(listed), r.log


@case
def equal_settings_never_give_equal_names(run, work):
    """Each of three steps with the same naming seed leaves alone what the one before has created."""
    # Serial numbers below zero give the same names as those above.
    for naming in ({"type": "random", "seed": 5}, {"type": "serial", "seed": 5},
                   {"type": "serial", "seed": -2500, "radix": 10, "length": 4}):
        seeds = work.with_name(work.name + "-" + "-".join(map(str, naming.values())) + ".csv")
        args = script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=1000", pool=seeds,
                      *(f"--item-naming-{key}={value}" for key, value in naming.items()))
        source = work.with_name(work.name + ".js")
        mix = source.read_text()
        seed = {"load": {"step": {"id": "seed"}, "op": {"limit": {"count": 50}}},
                "item": {"data": {"size": "10KB"}, "output": {"path": "/fixture", "file": str(seeds)}}}
        again = "log/mix/put-remaining.csv"
        source.write_text(f"CreateLoad.config({json.dumps(seed)}).run();\n" + mix +
                          mix.replace('"mix"', '"next"').replace(str(seeds), again))
        r = run(args)
        puts, read = requests(r, "PUT"), requests(r, "GET")
        assert r.code == 0 and len(puts) == len(set(puts)) == 1050 and len(read) == 1000, r.output
        assert set(read[:500]) <= set(puts[:50]) and set(read[500:]) <= set(puts[50:550]), (puts, read)


@case
def every_bucket_is_checked_before_the_first_operation(run, work):
    objects = stored(5)
    gone = work.with_name(work.name + "-gone.csv")
    gone.write_text("/gone/a,0,1,0/0\n")
    r = run(script(work, {"get": 50, "delete": 50}, {}, "--load-op-limit-count=10",
                   pool=listing(work, objects, objects, "pool"), deletes=gone), objects=objects)
    assert r.code == 1 and 'target bucket "gone" does not exist; ' in r.output and not r.log, (r.output, r.log)
    # Nor does the step create a bucket for its own objects before that.
    r = run(script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=10", pool=gone, output="/new",
                   more={"storage": {"targetBucket": {"provision": True}}}), objects=objects)
    assert r.code == 1 and 'target bucket "gone" does not exist; ' in r.output and not r.log, (r.output, r.log)


@case
def a_cleanup_needs_nothing_to_clean(run, work):
    """None of the PUTs has succeeded, which fails the run but not its cleanup."""
    r = run(["mixed", "-d", "1s", "--seed-objects", "9", "-t", "4", "--cleanup", "--get-distrib", "40",
             "--stat-distrib", "30", "--put-distrib", "30", "--delete-distrib", "0"], mode="seeds only")
    assert r.code == 1 and not r.objects and len(r.steps) == 3, r.output
    assert "every CREATE request of phase Mixed failed" in r.output, r.output
    assert r.created(1) == [] and int(r.rows(1)["CREATE"]["CountFail"]) > 0, r.rows(1)


@case
def lists_are_checked_before_any_request(run, work):
    objects = stored(5)
    some, none = listing(work, objects, objects, "some"), listing(work, objects, [], "none")
    reads, writes = {"get": 50, "put": 50}, {"put": 50, "delete": 50}
    for weights, args, reason in [
            (reads, {}, "an engine has no seed items"),
            (reads, {"pool": none}, "an engine has no seed items"),
            (reads, {"pool": work / "gone.csv"}, "seed items file"),
            (writes, {"deletes": none}, "delete items file has no items"),
            (writes, {"deletes": work / "gone.csv"}, "delete items file"),
            ({"get": 100}, {"pool": some}, "at least 2 non-zero op weights"),
            ({"get": "many", "put": 50}, {"pool": some}, "invalid int for load-op-weights-get")]:
        r = run(script(work, weights, {}, "--load-op-limit-count=10", **args), objects=objects)
        assert r.code == 1 and reason in r.output, (weights, args, r.code, r.output)
        assert not r.log, (weights, args, r.log[:3])


@case
def an_interrupted_step_knows_what_it_created(run, work):
    objects = stored(20)
    r = run(script(work, {"get": 20, "put": 50, "delete": 30}, {"time": "60s"}, pool=listing(work, objects, objects, "pool")),
            objects=objects, mode="slow", stop=lambda server: server.count["PUT"] > 100)
    created = requests(r, "PUT")
    assert r.code == 1 and sorted(r.created()) == sorted(created), r.output
    assert set(r.objects) == (set(objects) | set(created)) - set(requests(r, "REMOVED"))
    assert not requests(r, "ABSENT") and r.custody()["unresolved"] == 0, r.custody()


@case
def workers_share_both_lists(run, work):
    objects = stored(40)
    pool, deletes = sorted(objects)[:10], sorted(objects)[10:]
    with fleet(work) as workers:
        r = run(["mixed", "-d", "2s", "-t", "2", "-o", "10KB", "--delete-distrib", "25", "--get-distrib", "30",
                 f"--read-items-file={listing(work, objects, pool, 'pool')}",
                 f"--delete-items-file={listing(work, objects, deletes, 'deletes')}", *workers.args], objects=objects)
        assert r.code == 0 and len(r.steps) == 1, r.output
        done, created = r.succeeded(), requests(r, "PUT")
        assert {NAMES[op]: n for op, n in done.items()} == {op: r.count[op] for op in NAMES.values()}, (done, r.count)
        assert set(requests(r, "GET", "HEAD")) == set(pool) and sorted(r.created()) == sorted(created)
        assert not requests(r, "ABSENT") and len(set(created)) == len(created) == done["CREATE"]
        removed = requests(r, "REMOVED")
        assert set(removed) <= set(deletes) | set(created), removed
        assert set(r.objects) == (set(objects) | set(created)) - set(removed)
        parts = []
        for i in range(3):
            with (r.steps[0] / f"metrics.total.node-{i:03}.csv").open(newline="") as f:
                parts.append({row["OpType"]: int(row["CountSucc"]) for row in csv.DictReader(f)})
        assert {op: sum(part[op] for part in parts) for op in NAMES} == done, parts
        assert {row["NodeCount"] for row in r.rows().values()} == {"3"}
        # One list needs the path, the other one names everything.
        bare = listing(work, objects, pool, "bare")
        bare.write_text(bare.read_text().replace("/fixture/", ""))
        r = run(script(work, {"get": 60, "delete": 40}, {}, "--load-op-limit-count=60", *workers.args, pool=bare, path="/fixture",
                       deletes=inventory(work, {path: objects[path] for path in deletes}, "manifest")), objects=objects)
        # Each worker has its own order, so 20 operations can have any shares.
        assert r.code == 0 and r.count["GET"] + r.count["DELETE"] == 60 and not requests(r, "ABSENT"), r.output
        assert set() < set(requests(r, "GET")) <= set(pool) and set() < set(requests(r, "REMOVED")) <= set(deletes), r.log
        # Every worker needs an object to read.
        r = run(["mixed", "-d", "1s", f"--read-items-file={listing(work, objects, pool[:2], 'two')}", *workers.args],
                objects=stored(40))
        assert r.code != 0 and "each engine needs at least one" in r.output and not r.log, r.output


@case
def bound_paths_do_the_same(run, work):
    device = fake(Run.options)
    objects = stored(60, 20000)
    pool, deletes = sorted(objects)[:30], sorted(objects)[30:]
    lists = [f"--read-items-file={listing(work, objects, pool, 'pool')}", f"--delete-items-file={listing(work, objects, deletes, 'old')}"]
    args = ["mixed", "-d", "1s", "-t", "4", "-o", "20KB", *lists, "--interfaces", "lo"]
    for more in ([], ["--use-rdma", "--rdma-threshold", "0"]):
        r = run([*args, *more], objects=objects, device=device if more else None)
        assert r.code == 0, r.output
        done, created = r.succeeded(), requests(r, "PUT")
        assert {NAMES[op]: n for op, n in done.items()} == {op: r.count[op] for op in NAMES.values()}, (done, r.count)
        assert set(requests(r, "GET", "HEAD")) <= set(pool) and sorted(r.created()) == sorted(created)
        assert not requests(r, "ABSENT") and requests(r, "DELETE")[0] in deletes
        # Only operations with a payload move one over RDMA.
        assert r.count["token"] == (r.count["GET"] + r.count["PUT"] if more else 0), r.count
        with next(r.steps[0].glob("nic.paths.*csv")).open(newline="") as f:
            end = next(row for row in csv.DictReader(f) if row["row"] == "end")
        assert int(end["succeeded"]) == sum(done.values()), end
        assert end["rdma_succeeded"] == (str(r.count["token"]) if more else ""), end


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
