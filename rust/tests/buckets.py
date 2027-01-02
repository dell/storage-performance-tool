"""Steps over several buckets, run by the unmodified binary against a loopback S3 server.

The server has only the buckets that a case gives it and those that a step
creates. An object can only be in a bucket that is there.
"""

import csv
import itertools
import json
import math
import re
import signal
import threading
import time
from collections import Counter

import deletes
import integrity
import mixed
import ranges
import stages
from integrity import fleet, stored
from rdma_integrity import prepare


class Has(dict):
    """The buckets that are there, and replies to requests about one: `Has("ab", {("PUT", "b"): 500})`. A reply can
    also be a function of the number of such requests."""
    __hash__ = object.__hash__

    def __init__(self, there=(), replies=()):
        super().__init__(replies)
        self.there = set(there)


class Storage(deletes.Storage):

    def bucket(self):
        """What the request is about, and how often there was one. None if it is about an object."""
        name, _, key = self.target()[0][1:].partition("/")
        if key:
            with self.server.lock:
                assert name in self.server.mode.there, f"an object in {name}, which is not there"
            return None, 0
        with self.server.lock:
            self.server.log.append((f"{self.command} BUCKET", name, time.monotonic()))
            self.server.count[self.command, name] += 1
            return name, self.server.count[self.command, name]

    def refused(self, name, number):
        status = self.server.mode.get((self.command, name))
        status = status(number) if callable(status) else status
        if status:
            self.reply(status, b"<Error/>" if self.command != "HEAD" else b"")
        return status

    def do_HEAD(self):
        name, number = self.bucket()
        if name is None:
            return super().do_HEAD()
        if not self.refused(name, number):
            self.reply(200 if name in self.server.mode.there else 404)

    def do_PUT(self):
        name, number = self.bucket()
        if name is None:
            return super().do_PUT()
        self.receive()
        if not self.refused(name, number):
            with self.server.lock:
                self.server.mode.there.add(name)
            self.reply(200)

    def do_GET(self):
        self.bucket()
        super().do_GET()

    def do_DELETE(self):
        self.bucket()
        super().do_DELETE()


class Ranged(Storage, ranges.Storage):
    pass


class Run(deletes.Run):
    storage = Storage

    def asked(self):
        """The requests about buckets, in their order."""
        return [(kind.split()[0], name) for kind, name, _ in self.log if kind.endswith(" BUCKET")]

    def spread(self):
        """How many objects each bucket has."""
        return Counter(path.split("/")[1] for path in self.objects)

    def told(self, step=-1, name="messages.log"):
        """What the log of a step says about its buckets."""
        lines = (self.steps[step] / name).read_text().splitlines()
        return [line.split(" | ")[-1] for line in lines if "TargetBucketProvisioning" in line]

    def measured(self, members, step=-1, nodes=1):
        """What the step has for each operation and bucket. Everything that is in none of these `members` is at ""."""
        assert self.steps, self.output
        step, found = self.steps[step], {TOTAL: [], STEADY: []}
        with (step / "metrics.total.csv").open(newline="") as f:
            totals = list(csv.DictReader(f))
        places = [*(("member", str(n), name) for n, name in enumerate(members)), ("catch-all", "", "")]
        for name in found:
            with (step / name).open(newline="") as f:
                rows = list(csv.DictReader(f))
            assert len(rows) == len(totals) * len(places), (rows, totals)
            for i, total in enumerate(totals):
                own = rows[i * len(places):][:len(places)]
                assert [(row["BucketKind"], row["MemberIndex"], row["Bucket"]) for row in own] == places, own
                assert {tuple(row[key] for key in ("OpType", "NodesExpected", "NodesReceived", "BucketData")) for row in own} == {
                    (total["OpType"], str(nodes), str(nodes), "complete")}, own
                assert all(None not in row and None not in row.values() for row in own), own
                if name == TOTAL:
                    add_up(own, total)
                found[name].append({row["Bucket"]: row for row in own})
        notes = [line for line in (step / "messages.log").read_text().splitlines() if "bucket-metrics" in line]
        assert len(notes) == 2 * len(totals), notes
        for note, (total, name) in zip(notes, ((total, name) for total in totals for name in found)):
            text = f" | INFO | MetricsManagerImpl | main | bucket-metrics file={name} step={step.name} opType={total['OpType']} "
            assert text in note and note.endswith(" missing=[] data=complete"), (note, text)
        return found[TOTAL], found[STEADY]


TOTAL, STEADY = "metrics.bucket.total.csv", "metrics.bucket.steady.total.csv"


def add_up(rows, total):
    """Every operation is in one bucket, with the same numbers."""
    sums = lambda name: math.fsum(float(row[name]) for row in rows if row[name])
    for name in "CountSucc", "CountFail", "CountCorrupt", "Size":
        assert sums(name) == float(total[name]), (name, rows, total)
    for name in "DurationSum[s]", "TPAvg[op/s]", "BWAvg[MiB/s]":
        assert math.isclose(sums(name), float(total[name]), rel_tol=1e-9, abs_tol=1e-9), (name, rows, total)
    assert {row["StepDuration[s]"] for row in rows} == {total["StepDuration[s]"]}, (rows, total)
    for name in "Duration", "Latency", "Ttfb":
        for which, text in (min, "Min"), (max, "Max"):
            values = [int(row[f"{name}{text}[us]"]) for row in rows if row[f"{name}{text}[us]"]]
            expected = total[f"{name}{text}[us]"]
            assert which(values, default=0) == int(expected or 0), (name, text, rows, total)


def counted(rows, name="CountSucc"):
    return {bucket: int(row[name]) for bucket, row in rows.items() if int(row[name])}


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def engine(op, n, *args, path="/ps", threads=4):
    return ["engine", f"--load-op-type={op}", "--load-step-id=linear", "--run-id=77", f"--load-op-limit-count={n}",
            f"--item-output-path={path}", "--item-data-size=1KB", f"--storage-driver-limit-concurrency={threads}",
            "--output-metrics-average-period=0", *args]


def count(n):
    return f"--storage-targetBucket-count={n}"


def listed(*names):
    return f"--storage-targetBucket-names={','.join(names)}"


KEEP = "--storage-targetBucket-provision=false"


def numbered(n, base="ps"):
    return [f"{base}-{i}" for i in range(n)]


@case
def new_objects_go_to_every_bucket(run, work):
    names = numbered(12)
    for args, has in (([count(12)], names), ([listed(*reversed(names))], names[::-1])):
        r = run(engine("create", 240, *args, "--item-naming-type=serial", path="/ps/a/b"), mode=Has(names[3:5]))
        assert r.code == 0 and r.spread() == {name: 20 for name in names}, (r.output, r.spread())
        assert all(path.split("/")[2:4] == ["a", "b"] for path in r.objects)
        # Each bucket once, in the order of the set, and before any object.
        assert [name for kind, name in r.asked() if kind == "HEAD"] == has, r.asked()
        assert sorted(name for kind, name in r.asked() if kind == "PUT") == sorted({*names} - {*names[3:5]})
        assert [kind for kind, *_ in r.log].index("PUT AT") > max(i for i, (kind, *_) in enumerate(r.log) if "BUCKET" in kind)
        what = lambda name: "using existing" if name in names[3:5] else "created"
        assert r.told() == [f'linear: {what(name)} target bucket "{name}"' for name in has], r.told()
    # One name takes the place of the bucket of the path.
    r = run(engine("create", 5, listed("other"), path="/ps/a"), mode=Has(["other"]))
    assert r.code == 0 and r.spread() == {"other": 5} and all(path.startswith("/other/a/") for path in r.objects), r.output


@case
def a_bucket_that_cannot_be_used_prevents_the_step(run, work):
    names = numbered(3)
    for text, args, mode, asked in (
            ('target bucket "ps-1" does not exist and target-bucket provisioning is disabled', [KEEP],
             Has(names[:1]), 2),
            ('target bucket "ps-1" is not accessible (HTTP 403)', [], Has(names, {("HEAD", "ps-1"): 403}), 2),
            ('target bucket "ps-1" is not accessible (HTTP 301)', [KEEP], Has(names, {("HEAD", "ps-1"): 301}), 2),
            ('failed to create target bucket "ps-1" (HTTP 500); it is still not accessible (not found)', [],
             Has(["ps-0", "ps-2"], {("PUT", "ps-1"): 500}), 4),
            ('failed to create target bucket "ps-1" (HTTP 409); it is still not accessible (HTTP 403)', [],
             Has(["ps-0"], {("PUT", "ps-1"): 409, ("HEAD", "ps-1"): lambda n: 404 if n == 1 else 403}), 4)):
        r = run(engine("create", 30, count(3), *args), mode=mode)
        assert r.code == 1 and text in r.output and not r.objects and len(r.asked()) == asked, (r.output, r.asked())
        assert text in (r.steps[0] / "errors.log").read_text()
        # It says what it has found by then.
        assert r.told() == ['linear: using existing target bucket "ps-0"'], r.told()
    # Somebody else was faster.
    r = run(engine("create", 30, count(3)), mode=Has(names, {("PUT", "ps-0"): 409, ("HEAD", "ps-0"): lambda n: n == 1 and 404}))
    assert r.code == 0 and [kind for kind, name in r.asked()] == ["HEAD", "PUT", "HEAD", "HEAD", "HEAD"], (r.output, r.asked())
    assert r.told() == [f'linear: using existing target bucket "{name}"' for name in names], r.told()


@case
def an_expression_has_to_name_a_bucket(run, work):
    """Otherwise a directory of the objects would take its place."""
    refused = "the initialization expression in the bucket segment of item.output.path must yield one bucket name"
    for given in "%{string:format('')}", "%{string:format('x/y')}", "x%{string:format('/')}y":
        for path in f"/{given}/archive", f"{given}/archive", f"/{given}", f"//{given}/archive":
            for args in [], [count(2)]:
                r = run(engine("create", 5, *args, path=path), mode=Has(["archive"]))
                assert r.code == 2 and refused in r.output and not r.asked() and not r.objects, (path, r.output, r.asked())
        # A list names the buckets, so nobody needs this one.
        r = run(engine("create", 10, listed("b", "a"), path=f"/{given}/archive"), mode=Has())
        assert r.code == 0 and set(r.spread()) <= {"a", "b"}, (r.output, r.spread())
        assert all(path.split("/")[2] == "archive" for path in r.objects) and len(r.objects) == 10, r.objects
    r = run(engine("create", 10, count(2), path="/%{string:format('p')}s/%{string:format('x/y')}/z"), mode=Has())
    assert r.code == 0 and set(r.spread()) <= set(numbered(2)), (r.output, r.spread())
    assert all(path.split("/")[2:5] == ["x", "y", "z"] for path in r.objects), r.objects
    r = run(engine("create", 5, "--storage-driver-type=dummy-mock", path="/%{string:format('')}/archive"))
    assert r.code == 0, r.output
    # A script can choose the storage afterwards.
    script = work.with_name("later.js")
    script.write_text('CreateLoad.config({storage: {driver: {type: "s3"}}}).run();')
    args = ["--storage-driver-type=dummy-mock", f"--run-scenario={script}"]
    r = run(engine("create", 5, *args, path="/%{string:format('x/y')}/archive"), mode=Has(["x"]))
    assert r.code == 1 and refused in r.output and not r.asked() and not r.objects, (r.output, r.asked())
    # Nobody takes what the expression gives for another one.
    script.write_text('const path = config.stringVal("item-output-path"); print(path);'
                      'CreateLoad.config({"storage-driver-type": "s3", "item-output-path": path}).run();')
    given = "/%{string:format('2026/12')}/archive"
    r = run(engine("create", 5, *args, path=given), mode=Has())
    assert r.code == 1 and "string:format" in r.output and refused in r.output and not r.asked(), (r.output, r.asked())
    for name, there in ("base}name/extra", False), ("%{1+1}", False), ("base}na{me", True):
        for more in [], [listed("one")], [listed("b", "a")]:
            r = run(engine("create", 5, *more, path="/%{env:get('ITEM_OUTPUT_PATH')}/archive"), mode=Has(), env={"ITEM_OUTPUT_PATH": name})
            buckets = {"one"} if "one" in str(more) else {"a", "b"} if more else {name}
            assert r.code == (0 if more or there else 2) and set(r.spread()) <= buckets, (r.output, r.objects)
            assert bool(r.objects) == (not r.code) and all(path.split("/")[2] == "archive" for path in r.objects), r.objects
    # As in v5, each step has its own.
    script.write_text('CreateLoad.config({}).run(); CreateLoad.config({}).run();')
    r = run([arg for arg in engine("create", 5, f"--run-scenario={script}") if "path" not in arg and "step-id" not in arg], mode=Has())
    assert r.code == 0 and sorted(r.spread().values()) == [5, 5], (r.output, r.spread())
    # The loads of a step share it.
    loads = [stages.load("create", 10), stages.load("read"), stages.load("delete")]
    r = run(stages.script(work, "Pipeline", loads, "--item-naming-prefix=x", item={"output": {"path": "/%{string:format('a')}b%{rnd.nextInt(1000)}/c"}}),
            mode=Has())
    assert r.code == 0 and len(set(r.asked())) == 2 and not r.objects, (r.output, r.asked())
    # The name of a list is relative if the path is.
    for path in "source/dir", "%{string:format('source')}/dir":
        r = run(engine("create", 5, listed("dest"), "--item-naming-prefix=dest/dir/", path=path), mode=Has())
        assert r.code == 0 and {path.rpartition("/")[0] for path in r.objects} == {"/dest/dir"}, (path, r.output, r.objects)
    # The only name of a list takes the place of an empty one too.
    for path in "//source/dir", "//%{string:format('source')}/dir":
        r = run(engine("create", 5, listed("dest"), path=path), mode=Has())
        assert r.code == 0 and {path.rpartition("/")[0] for path in r.objects} == {"/dest/source/dir"}, (path, r.output, r.objects)
    for path in "/%{foo}/archive", "//%{foo}", "${foo}", "/a#{foo}/b":
        r = run(engine("read", 5, f"--item-input-path={path}", path=""), mode=Has())
        assert r.code == 2 and "the bucket segment of item.input.path must be static" in r.output and not r.asked(), r.output


@case
def only_new_objects_need_the_output_path(run, work):
    refused = "the initialization expression in the bucket segment of item.output.path must yield one bucket name"
    wrong = "/%{string:format('Up/x')}/archive"
    for op in "CREATE", "Create":
        for args in [], [count(2)]:
            r = run(engine(op, 5, *args, path=wrong), mode=Has())
            assert r.code == 2 and refused in r.output and not r.asked() and not r.objects, (op, r.output, r.asked())
    objects = {f"/ps-{i % 2}/o{i:03}": held for i, held in enumerate(stored(20).values())}
    items = mixed.listing(work, objects, objects, "items")
    for path in wrong, "/%{string:format('')}/archive", "/%{string:format('a')}":
        for op in "read", "READ":
            r = run(engine(op, 20, count(2), f"--item-input-file={items}", path=path), objects=objects, mode=Has(numbered(2)))
            assert r.code == 0 and r.count["GET"] == 20, (path, r.output)
            # As in v5, nobody knows which buckets the set has.
            (total,), _ = r.measured([])
            assert total[""]["CountSucc"] == "20", total
            assert f"path: {path}\n" in (r.steps[0] / "config.yaml").read_text(), path
    weights = {"get": 50, "stat": 50, "put": 0, "delete": 0}
    for put, code in (0, 0), (10, 1):
        given = {"item": {"input": {"file": str(items)}, "output": {"path": wrong}}, "load": {"op": {"type": "read", "weights": weights | {"put": put}}}}
        script = work.with_name("mixed.js")
        script.write_text(f"MixedLoad.config({json.dumps(given)}).run();")
        r = run(engine("read", 20, count(2), f"--run-scenario={script}"), objects=objects, mode=Has(numbered(2)))
        assert r.code == code and (refused in r.output) == bool(code), (put, r.output)
    # The settings of a pipeline have the path of its new objects.
    loads = [stages.load("create", 10), stages.load("read")]
    r = run(stages.script(work, "Pipeline", loads, item={"output": {"path": "%{string:format('b')}%{rnd.nextInt(1000)}/c"}}), mode=Has())
    found, = {path.rpartition("/")[0] for path in r.objects}
    assert r.code == 0 and f"path: {found}\n" in (r.steps[0] / "config.yaml").read_text(), (found, r.output)
    # Loads with a path of their own do not share what it gives.
    each = {"output": {"path": "/b%{rnd.nextInt(1000000000)}/c"}}
    r = run(stages.script(work, "Weighted", [stages.weighted("create", 50, 20, **each), stages.weighted("create", 50, 20, **each)]), mode=Has())
    assert r.code == 0 and len(r.spread()) == 2, (r.output, r.spread())


@case
def every_load_measures_the_same_buckets(run, work):
    objects = {f"/ps-{i % 2}/o{i:03}": held for i, held in enumerate(stored(20).values())}
    items = mixed.listing(work, objects, objects, "items")
    loads = [stages.load("create", 6), stages.load("read"), stages.load("delete")]
    serial = "--item-naming-type=serial"
    for path in "/ps/a", "/p%{string:format('s')}/a", "%{string:format('ps')}":
        r = run(stages.script(work, "Pipeline", loads, serial, item={"output": {"path": path}}, storage={"targetBucket": {"count": 2}}), mode=Has())
        assert r.code == 0 and r.count["DELETE"] == 6, (path, r.output)
        totals, _ = r.measured(numbered(2))
        assert [{name: row["CountSucc"] for name, row in total.items()} for total in totals] == [{"ps-0": "3", "ps-1": "3", "": "0"}] * 3, totals
    path = "/ps/%{env:get('ITEM_OUTPUT_PATH')}"
    r = run(engine("create", 20, count(2), serial, path=path), mode=Has(), env={"ITEM_OUTPUT_PATH": "%{1+1}"})
    assert r.code == 2 and "a configuration expression gives another one in item-output-path" in r.output and not r.objects, (r.output, r.objects)
    r = run(engine("create", 20, count(2), serial, path=path), mode=Has(), env={"ITEM_OUTPUT_PATH": "1+1}"})
    assert r.code == 0 and {path.split("/")[2] for path in r.objects} == {"1+1}"}, (r.output, r.objects)
    assert r.measured(numbered(2))[0][0]["ps-1"]["CountSucc"] == "10"
    # A step that only reads does not need it, whatever is wrong with it.
    for path in "/ps/%{rnd.nextInt(env:get('COUNT_LIMIT'))}", "/ps/%{nothing}":
        r = run(engine("read", 20, count(2), f"--item-input-file={items}", path=path), objects=objects, mode=Has(numbered(2)))
        assert r.code == 0 and r.measured(numbered(2))[0][0]["ps-1"]["CountSucc"] == "10", (path, r.output)
        r = run(engine("create", 20, count(2), path=path), mode=Has())
        assert r.code == 2 and "in item-output-path" in r.output and not r.asked(), (path, r.output)
    spaces = " " * 9000
    r = run(engine("create", 20, count(2), path="/%{" + spaces + "string:format('ps')}/%{" + spaces + "1+1}"), mode=Has())
    assert r.code == 2 and "expression too large in item-output-path" in r.output and not r.asked(), r.output
    # Loads that have the path of the step themselves do not share what it gives.
    each = {"output": {"path": "/b%{rnd.nextInt(1000000000)}/c"}}
    loads = [stages.weighted("create", 50, 20, **item) for item in (each, each, {}, {})]
    r = run(stages.script(work, "Weighted", loads, item=each), mode=Has())
    assert r.code == 0 and sorted(r.spread().values()) == [20, 20, 40], (r.output, r.spread())
    # Only the load that has a list of its own goes by it.
    loads = [stages.weighted("create", 0, 20) | {"storage": {"targetBucket": {"names": ["unused"]}}}, stages.weighted("create", 50, 20)]
    r = run(stages.script(work, "Weighted", loads, item={"output": {"path": "/%{string:format('real')}/c"}}), mode=Has())
    assert r.code == 0 and r.spread() == {"real": 20}, (r.output, r.spread())
    paths = re.findall(r"^ +path: (/\S+)$", (r.steps[0] / "config.yaml").read_text(), re.M)
    assert paths == ["/real/c", "/unused/c", "/real/c"], paths
    # A load that never runs does not need the path.
    loads = [stages.weighted("create", 0, 20), stages.weighted("read", 50, 20, input=stages.file(items))]
    for storage in {}, {"targetBucket": {"count": 2}}:
        r = run(stages.script(work, "Weighted", loads, item={"output": {"path": "/%{nothing}/c"}}, storage=storage), objects=objects,
                mode=Has(numbered(2)))
        assert r.code == 0 and r.count["GET"] == 20, r.output
    # Nobody has looked at the name that a list replaces.
    own = {"storage": {"targetBucket": {"count": 1, "names": ["a", "b"]}}}
    r = run(stages.script(work, "Pipeline", [stages.load("create", 6) | own, stages.load("read")], serial,
                          item={"output": {"path": "/%{string:format('Upper')}/c"}}, storage={"targetBucket": {"count": 2}}), mode=Has())
    assert r.code == 0 and r.spread() == {"a": 3, "b": 3}, (r.output, r.spread())
    rows = csv.DictReader((r.steps[0] / TOTAL).read_text().splitlines())
    counts = {(row["OpType"], row["Bucket"]): row["CountSucc"] for row in rows}
    assert counts == {("CREATE", "a"): "3", ("CREATE", "b"): "3", ("CREATE", ""): "0", ("READ", ""): "6"}, counts


@case
def only_a_path_makes_a_step_create_a_bucket(run, work):
    for path in "", "/":
        for given in "archive/", "%{env:get('S3_BUCKET')}/archive/":
            args = engine("create", 5, f"--item-naming-prefix={given}", path=path)
            r = run(args, mode=Has())
            assert r.code == 1 and r.asked() == [("HEAD", "archive")] and not r.objects, (r.output, r.asked())
            assert 'target bucket "archive" does not exist; it comes from item.naming.prefix' in r.output
            r = run(args, mode=Has(["archive"]))
            assert r.code == 0 and r.spread() == {"archive": 5}, (r.output, r.objects)


@case
def a_cancelled_step_creates_no_more_buckets(run, work):
    for kind, after in ("HEAD", ["HEAD"]), ("PUT", ["HEAD", "PUT"]):
        goes_on = threading.Event()
        def reply(n):
            assert goes_on.wait(20)
            return 404 if kind == "HEAD" else 503
        def act(process):
            process.send_signal(signal.SIGINT)
            time.sleep(0.3)
            goes_on.set()
        r = run(engine("create", 30, count(3)), mode=Has((), {(kind, "ps-0"): reply}),
                stop=lambda server: server.count[kind, "ps-0"] == 1, act=act)
        assert r.code and r.asked() == [(kind, "ps-0") for kind in after] and not r.objects, (r.output, r.asked())


@case
def objects_of_a_list_can_be_created_where_they_were(run, work):
    """Without a path for new objects, the list names their buckets. Those have to be there."""
    names = ["b", "a", "c"]
    paths = [f"/{names[i % 3]}/o{i:03}" for i in range(30)]
    items = mixed.listing(work, dict(zip(paths, stored(30).values())), paths, "items")
    for path in "", "/":
        args = engine("create", 30, f"--item-input-file={items}", path=path)
        r = run(args, mode=Has(names))
        assert r.code == 0 and sorted(r.objects) == sorted(paths), (r.output, r.objects.keys())
        assert r.asked() == [("HEAD", name) for name in names], r.asked()
        r = run(args, mode=Has(names[:2]))
        assert r.code == 1 and r.asked() == [("HEAD", name) for name in names] and not r.objects, (r.output, r.asked())
        assert 'target bucket "c" does not exist; this step uses existing objects only and never creates a bucket' in r.output
    # Otherwise the path has to name one.
    for path in "//dest/dir", "//":
        r = run(engine("create", 30, f"--item-input-file={items}", path=path), mode=Has())
        assert r.code == 1 and "missing target bucket" in r.output and not r.asked() and not r.objects, (r.output, r.asked())
    r = run(engine("create", 30, f"--item-input-file={items}", path="/dest/dir"), mode=Has())
    assert r.code == 0 and r.asked() == [("HEAD", "dest"), ("PUT", "dest")] and r.spread() == {"dest": 30}, (r.output, r.asked())


@case
def steps_use_the_buckets_of_their_objects(run, work):
    names = ["b", "a", "c"]
    objects = {f"/{names[i % 3]}/o{i:03}": held for i, held in enumerate(stored(30).values())}
    items = mixed.listing(work, objects, objects, "items")
    for op, kind in ("read", "GET"), ("delete", "DELETE"):
        r = run(engine(op, 30, f"--item-input-file={items}", path=""), objects=objects, mode=Has(names))
        assert r.code == 0 and r.count[kind] == 30, r.output
        assert r.asked() == [("HEAD", name) for name in names], r.asked()
        r = run(engine(op, 30, f"--item-input-file={items}", path=""), objects=objects, mode=Has(names[:2]))
        assert r.code == 1 and len(r.asked()) == 3 and not r.count[kind], r.output
        assert 'target bucket "c" does not exist; this step uses existing objects only and never creates a bucket' in r.output
    # A mixed step creates nothing either if an object that it reads has no bucket.
    settings = {"storage": {"targetBucket": {"count": 2, "provision": True}}}
    script = mixed.script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=40", pool=items, output="/new", more=settings)
    r = run(script, objects=objects, mode=Has(names[1:]))
    assert r.code == 1 and r.asked() == [("HEAD", "b")] and not r.count["GET"] + r.count["PUT"], (r.output, r.asked())
    r = run(script, objects=objects, mode=Has(names))
    created = ["new-0", "new-1"]
    assert r.code == 0 and r.asked() == [("HEAD", name) for name in names] + [(kind, name) for name in created for kind in ("HEAD", "PUT")]
    spread = r.spread()
    assert spread["new-0"] and spread["new-1"] and spread["new-0"] + spread["new-1"] == r.count["PUT"], (r.output, spread)


@case
def each_load_of_a_step_has_its_buckets(run, work):
    pipeline = [stages.load("create", 30), stages.load("read"), stages.load("delete")]
    several = {"storage": {"targetBucket": {"count": 3}}}
    r = run(stages.script(work, "Pipeline", pipeline, **several), mode=Has())
    assert r.code == 0 and not r.objects and r.count["GET"] == r.count["DELETE"] == 30, r.output
    reads = Counter(path.split("/")[1] for kind, path, _ in r.log if kind == "GET AT")
    assert set(reads) == set(numbered(3, "fixture")), reads
    # A run names each bucket only once.
    assert sorted(r.told()) == [f'several: created target bucket "{name}"' for name in numbered(3, "fixture")], r.told()
    weighted = [stages.weighted("create", 50, 20), stages.weighted("create", 50, 20, output={"path": "/other"})]
    r = run(stages.script(work, "Weighted", weighted, **several), mode=Has())
    assert r.code == 0 and set(r.spread()) == {*numbered(3, "fixture"), *numbered(3, "other")}, (r.output, r.spread())
    # Nothing is created if another load misses a bucket.
    objects = stored(20)
    items = mixed.listing(work, objects, objects, "items")
    reading = stages.weighted("read", 50, 20, input=stages.file(items))
    for loads in [weighted[1], reading], [reading, weighted[1]]:
        script = stages.script(work, "Weighted", loads, **several)
        r = run(script, objects=objects, mode=Has())
        assert r.code == 1 and r.asked() == [("HEAD", "fixture")] and r.count["GET"] == 0, (r.output, r.asked())
        r = run(script, objects=objects, mode=Has(["fixture"]))
        assert r.code == 0 and r.asked()[0] == ("HEAD", "fixture") and len(r.asked()) == 7, (r.output, r.asked())
    # Each place in the order is as good for the load that creates a bucket.
    copying = stages.weighted("create", 50, 20, input=stages.file(items), output={"path": ""})
    for loads in itertools.permutations([stages.weighted("create", 50, 20), copying]):
        r = run(stages.script(work, "Weighted", loads), mode=Has())
        assert r.code == 0 and r.asked() == [("HEAD", "fixture"), ("PUT", "fixture"), ("HEAD", "fixture")], (r.output, r.asked())
    # A load that may not create the bucket does not help it.
    keeping = stages.weighted("create", 50, 20) | {"storage": {"targetBucket": {"provision": False}}}
    for loads in [weighted[1], reading, keeping], [keeping, weighted[1]]:
        r = run(stages.script(work, "Weighted", loads, ), objects=objects, mode=Has())
        assert r.code == 1 and r.asked() == [("HEAD", "fixture")] and r.count["PUT"] == 0, (r.output, r.asked())


@case
def workers_share_the_buckets(run, work):
    with fleet(work) as workers:
        r = run(engine("create", 90, count(5), *workers.args), mode=Has(["ps-2"]))
        assert r.code == 0 and len(r.objects) == 90 and set(r.spread()) == set(numbered(5)), (r.output, r.spread())
        # The entry creates them, and the others only look.
        assert Counter(r.asked()) == {**{("HEAD", name): 3 for name in numbered(5)},
                                      **{("PUT", name): 1 for name in numbered(5) if name != "ps-2"}}, r.asked()
        last = max(i for i, (kind, _) in enumerate(r.asked()) if kind == "PUT")
        assert last == 8, r.asked()
        what = lambda name: "using existing" if name == "ps-2" else "created"
        assert r.told() == [f'linear: {what(name)} target bucket "{name}"' for name in numbered(5)], r.told()
        for text, mode in (
                ('target bucket "ps-1" is not accessible (HTTP 403)', {("HEAD", "ps-1"): 403}),
                # The second request of this kind is that of another worker.
                ('target bucket "ps-1" is not accessible (HTTP 403) (worker ', {("HEAD", "ps-1"): lambda n: n > 1 and 403}),
                ('target bucket "ps-1" does not exist for this worker, although the entry node has found or created it (worker ',
                 {("HEAD", "ps-1"): lambda n: n > 1 and 404})):
            r = run(engine("create", 90, count(3), *workers.args), mode=Has(numbered(3), mode))
            assert r.code == 1 and text in r.output and not r.objects, (r.output, text)
            assert text in (r.steps[0] / "errors.log").read_text()
        objects = {f"/{'abc'[i % 3]}/o{i:03}": held for i, held in enumerate(stored(30).values())}
        items = mixed.listing(work, objects, objects, "items")
        r = run(engine("read", 30, f"--item-input-file={items}", *workers.args, path=""), objects=objects, mode=Has("abc"))
        # Every third object is for the same worker, which looks at no other bucket.
        assert r.code == 0 and r.count["GET"] == 30, r.output
        assert sorted(r.asked()) == [("HEAD", name) for name in "abc"], r.asked()


@case
def the_command_spreads_what_it_creates(run, work):
    """Later phases find the buckets, and create none of them."""
    for given, names in (["--bucket-count", "3"], numbered(3, "fixture")), (["--buckets", "c,a,b"], ["c", "a", "b"]):
        note = f"Buckets: 3 ({names[0]} ... {names[2]})"
        for args, kinds in (
                (["write", "-n", "30", "-o", "1KB"], {"PUT": 30}),
                (["write", "-n", "30", "-o", "1KB", "--cleanup"], {"PUT": 30, "DELETE": 30}),
                (["read", "--seed-objects", "30", "-n", "60", "-o", "1KB", "--cleanup", "--read-phase-pause-seconds", "1"],
                 {"PUT": 30, "GET": 60, "DELETE": 30}),
                (["write-verify", "-n", "30", "-o", "1KB", "--cleanup"], {"PUT": 30, "GET": 30, "DELETE": 30}),
                (["delete", "-n", "30", "--delete-batch-size", "1", "--verify", "--cleanup"], {"PUT": 30, "DELETE": 30})):
            r = run([*args, "-t", "4", *given], mode=Has())
            assert r.code == 0 and note in r.output, (args, r.output)
            assert kinds.items() <= r.count.items(), (args, r.count)
            assert r.spread().keys() == (set(names) if len(kinds) == 1 else set()), (args, r.spread())
            # Each step looks at all of them, and only the first one misses any.
            assert sorted(name for kind, name in r.asked() if kind == "PUT") == sorted(names), r.asked()
            assert {name for kind, name in r.asked()[6:]} <= set(names) and len(r.asked()) == 3 + 3 * len(r.steps), r.asked()
    r = run(["mixed", "-d", "1s", "--seed-objects", "30", "-t", "2", "-o", "1KB", "--cleanup", *given], mode=Has())
    written = Counter(path.split("/")[1] for kind, path, _ in r.log if kind == "PUT AT")
    assert r.code == 0 and not r.objects and set(written) == set(names) and r.count["PUT"] > 30, (r.output, written)
    assert sum(kind == "PUT" for kind, _ in r.asked()) == 3, r.asked()


@case
def the_command_mixes_old_objects_with_new_ones(run, work):
    objects = stored(20)
    items = mixed.listing(work, objects, objects, "items")
    r = run(["mixed", "-d", "1s", "-t", "2", "-o", "1KB", "--read-items-file", str(items), "-b", "new", "--bucket-count", "2"],
            objects=objects, mode=Has(["fixture"]))
    written = {path.split("/")[1] for kind, path, _ in r.log if kind == "PUT AT"}
    assert r.code == 0 and written == {"new-0", "new-1"} and r.spread()["fixture"] == 20, (r.output, written, r.spread())
    assert r.asked() == [("HEAD", "fixture"), *((kind, name) for name in numbered(2, "new") for kind in ("HEAD", "PUT"))]


@case
def workers_of_the_command_share_the_buckets(run, work):
    with fleet(work) as workers:
        r = run(["write-verify", "-n", "60", "-o", "1KB", "-t", "2", "--cleanup", "--bucket-count", "4", *workers.args], mode=Has())
    assert r.code == 0 and not r.objects and r.count["PUT"] == r.count["GET"] == r.count["DELETE"] == 60, (r.output, r.count)
    assert sum(kind == "PUT" for kind, _ in r.asked()) == 4, r.asked()


@case
def every_bucket_has_rows_of_its_own(run, work):
    names = numbered(3)
    args = [count(3), "--item-naming-type=serial"]
    r = run(engine("create", 90, *args), mode=Has())
    (total,), (steady,) = r.measured(names)
    assert r.code == 0 and counted(total) == {name: 30 for name in names}, (r.output, total)
    assert counted(total, "Size") == {name: 30 * 1024 for name in names}, total
    assert {row["SteadyStatus"] for row in steady.values()} == {"short"}, steady
    # An items file can also name others.
    objects = {f"/{name}/o{i:03}": held for i, held in enumerate(stored(40).values()) for name in [[*names, "ps"][i % 4]]}
    items = mixed.listing(work, objects, objects, "items")
    there = {path: held for path, held in objects.items() if not path.endswith("9")}
    for op in "read", "delete":
        refuse = op == "delete" and (lambda op, n, path, version: 403 if path.endswith("9") else None)
        r = run(engine(op, 40, f"--item-input-file={items}", count(3), path="/ps"), objects=there, damage=refuse, mode=Has([*names, "ps"]))
        (total,), _ = r.measured(names)
        lost = {name: sum(path.endswith("9") for path in objects if path.startswith(f"/{name}/")) for name in [*names, "ps"]}
        lost[""] = lost.pop("ps")
        assert counted(total, "CountFail") == {name: n for name, n in lost.items() if n}, (op, total, lost)
        assert counted(total) == {name: 10 - n for name, n in lost.items()}, (op, total, lost)


@case
def every_way_to_work_measures_the_buckets(run, work):
    names = ["bb", "a", "c"]
    objects = {f"/{names[i % 3]}/o{i:03}": held for i, held in enumerate(stored(60, 2000).values())}
    items = mixed.listing(work, objects, objects, "items")
    some = {"storage": {"targetBucket": {"names": names}}}
    refusals = {"DELETE": 403, "POST": ("AccessDenied", "no")}
    for route in ([], ["--storage-net-interfaces=lo"], ["--storage-net-endpoint-selection=round-robin"]):
        # Ranges of objects.
        load = ranges.ranged("1000", input={"file": str(items)})
        r = run(ranges.alone(work, load, *route, **some), objects=objects, mode=Has(names), storage=Ranged)
        (total,), _ = r.measured(names)
        assert r.code == 0 and counted(total, "Size") == {name: 20_000 for name in names}, (route, r.output, total)
        # Several loads at once, and one after the other.
        several = [stages.weighted("read", 50, 30, input={"file": str(items)}), stages.weighted("create", 50, 30)]
        r = run(stages.script(work, "Weighted", several, *route, **some), objects=objects, mode=Has(names))
        (reads, creates), _ = r.measured(names)
        assert r.code == 0 and sum(counted(reads).values()) == sum(counted(creates).values()) == 30, (route, r.output)
        several = [stages.load("create", 30), stages.load("read"), stages.load("delete")]
        r = run(stages.script(work, "Pipeline", several, *route, **some), mode=Has(names))
        rows, _ = r.measured(names)
        assert r.code == 0 and len(rows) == 3 and counted(rows[0]) == counted(rows[1]) == counted(rows[2]), (route, r.output, rows)
        # All operations in one load.
        script = mixed.script(work, {"get": 50, "put": 50}, {}, "--load-op-limit-count=90", *route, pool=items, more=some)
        r = run(script, objects=objects, mode=Has(names))
        rows, _ = r.measured(names)
        at = lambda method: Counter(path.split("/")[1] for kind, path, _ in r.log if kind == method)
        assert r.code == 0 and [counted(row) for row in rows] == [at("GET"), at("PUT")], (route, r.output, rows, at("GET"), at("PUT"))
        # A request for several objects is one operation in their bucket.
        for batch, each in (1, 20), (10, 2):
            r = run(deletes.delete(work, objects, batch, *route, threads=3, storage=some["storage"]), objects=objects, mode=Has(names),
                    damage=lambda op, n, path, version: refusals.get(op) if path == "/a/o001" else None)
            (total,), _ = r.measured(names)
            assert counted(total) == {"bb": each, "a": each - 1, "c": each}, (route, batch, r.output, total)
            assert counted(total, "CountFail") == {"a": 1}, (route, batch, total)


@case
def the_last_cuts_change_nothing(run, work):
    """Those of many buckets take a while, in which the load neither goes on nor seems to be slow."""
    names = numbered(1000)
    window = [f"--output-metrics-steady-{name}=0" for name in ("min-duration", "min-turnovers")]
    r = run(engine("create", 0, count(1000), *window, "--load-step-limit-time=1s"), mode=Has(names))
    (total,), (steady,) = r.measured(names)
    assert r.code == 0 and sum(counted(steady).values()) > 100, r.output
    for name, row in steady.items():
        end = float(row["SteadyStart[s]"]) + float(row["StepDuration[s]"])
        # Some of these times have only whole milliseconds.
        assert 1 <= end <= float(total[name]["StepDuration[s]"]) + 0.002, (row, total[name])
        assert 0 <= float(row["EndDelay[ms]"]) < 20, row
    puts = [at for kind, _, at in r.log if kind == "PUT AT"]
    assert puts[-1] - puts[0] < 1.05, puts[-1] - puts[0]
    # A lane that has 2 KB does not go on either.
    slow = ["--load-step-limit-size=2KB", "--load-op-limit-rate=100"]
    r = run(engine("create", 0, count(1000), *slow, threads=1), mode=Has(names))
    (total,), _ = r.measured(names)
    assert r.code == 0 and 2 <= sum(counted(total).values()) <= 4, (r.output, counted(total))


@case
def workers_measure_the_buckets_together(run, work):
    names, each = numbered(4), ["--item-naming-type=serial", "--output-metrics-steady-min-duration=0"]
    with fleet(work) as workers:
        r = run(engine("create", 1200, count(4), *each, "--output-metrics-steady-min-turnovers=1", *workers.args), mode=Has())
        (total,), (steady,) = r.measured(names, nodes=3)
        assert r.code == 0 and counted(total) == {name: 300 for name in names}, (r.output, total)
        with (r.steps[0] / "metrics.steady.total.csv").open(newline="") as f:
            (window,) = csv.DictReader(f)
        assert window["SteadyStatus"] == "valid", window
        for name in names:
            row = steady[name]
            number = lambda key: float(row[key])
            assert row["SteadyStatus"] == "valid" and 0 < number("CountSucc") < 300, row
            # Its own window begins and ends soon after that of the step.
            assert [row[key] for key in ("SteadyTurnovers", "SteadyTrend[%]", "SteadyCV")] == [
                window[key] for key in ("SteadyTurnovers", "SteadyTrend[%]", "SteadyCV")], (row, window)
            assert 0 <= number("SteadyStart[s]") - float(window["SteadyStart[s]"]) < 2, (row, window)
            assert abs(number("StepDuration[s]") - float(window["StepDuration[s]"])) < 2, (row, window)
            assert all(0 <= number(key) < 2000 for key in ("StartDelay[ms]", "EndDelay[ms]", "PassDuration[ms]")), row
        assert steady[""]["SteadyStatus"] == "short" and steady[""]["CountSucc"] == "0", steady[""]
        # One worker has nothing to do, and the others have no window together with it.
        objects = {f"/{names[i]}/o": held for i, held in enumerate(stored(2).values())}
        items = mixed.listing(work, objects, objects, "items")
        # A count limit would have to give every worker an operation.
        args = [arg for arg in engine("read", 2, count(4), f"--item-input-file={items}", *each, *workers.args) if "limit-count" not in arg]
        r = run(args, objects=objects, mode=Has(names))
        (total,), (steady,) = r.measured(names, nodes=3)
        assert r.code == 0 and counted(total) == {name: 1 for name in names[:2]}, (r.output, total)
        assert {(row["SteadyStatus"], row["CountSucc"], row["StartDelay[ms]"]) for row in steady.values()} == {
            ("not-reached", "", "")}, steady
        # Every load has its rows, in the directory with its ID.
        several = [stages.weighted("create", 50, 30, id="one"), stages.weighted("create", 50, 30, id="two", output={"path": "/other"})]
        r = run(stages.script(work, "Weighted", several, *workers.args, storage={"targetBucket": {"count": 2}}), mode=Has())
        by_id = {step.name: n for n, step in enumerate(r.steps)}
        for id, base in ("one", "fixture"), ("two", "other"):
            (total,), _ = r.measured(numbered(2, base), step=by_id[id], nodes=3)
            assert sum(counted(total).values()) == 30 and "" not in counted(total), (r.output, total)


@case
def a_damaged_object_counts_in_its_bucket(run, work):
    names = numbered(3, "fixture")
    args = ["write-verify", "-n", "30", "-o", "1KB", "-t", "4", "--bucket-count", "3"]
    wrong = lambda kind, path, data, meta: ((data[:-1] + bytes([data[-1] ^ 1]), meta)
                                            if kind != "PUT" and path.startswith("/fixture-1/") else None)
    for route in [], ["--interfaces", "lo"]:
        r = run([*args, *route], mode=Has(), damage=wrong)
        (total,), _ = r.measured(names)
        spread = Counter(path.split("/")[1] for path in r.objects)
        assert r.code == 20 and counted(total, "CountCorrupt") == {"fixture-1": spread["fixture-1"]}, (route, r.output, total)
        del spread["fixture-1"]
        assert counted(total) == spread, (route, total, spread)


@case
def only_several_buckets_have_files(run, work):
    for args, options in (
            (["--output-metrics-bucket-enabled=false"], [count(2)]), (["--output-metrics-summary-persist=false"], [count(2)]),
            ([], [count(1)]), ([], [listed("fixture")])):
        r = run(engine("create", 10, *args, *options, path="/fixture"), mode=Has())
        found = [path.name for path in r.steps[0].iterdir() if "bucket" in path.name]
        assert r.code == 0 and not found and "bucket-metrics" not in (r.steps[0] / "messages.log").read_text(), (args, options, found)
    r = run(["write", "-n", "10", "-o", "1KB", "--bucket-count", "2", "--bucket-metrics=false"], mode=Has())
    assert r.code == 0 and not (r.steps[0] / TOTAL).exists() and len(r.spread()) == 2, r.output
    r = run(["write", "-n", "10", "-o", "1KB", "--bucket-count", "2"], mode=Has())
    (total,), _ = r.measured(numbered(2, "fixture"))
    assert r.code == 0 and counted(total) == r.spread(), (r.output, total)
    r = run(engine("create", 10, count(2), path="//ps/a"), mode=Has())
    (total,), _ = r.measured(numbered(2))
    assert r.code == 0 and counted(total) == r.spread(), (r.output, total)


@case
def settings_are_checked_before_any_request(run, work):
    objects = stored(3)
    items = f"--item-input-file={mixed.listing(work, objects, objects, 'items')}"
    for text, args in (
            ("storage.targetBucket.count must be between 1 and 1000, not 0", engine("create", 5, count(0))),
            ("must be between 1 and 1000, not 1001", engine("create", 5, count(1001))),
            ('names[2] "a" repeats an earlier name', engine("create", 5, listed("a", "b", "a"))),
            ('names[1] "b/c" must not contain \'/\'', engine("create", 5, listed("a", "b/c"))),
            ("lists 2 buckets and cannot be combined with storage.targetBucket.count 2",
             engine("create", 5, listed("a", "b"), count(2))),
            ('the generated bucket name "Ps-0" is not a valid bucket name: it may contain only lowercase letters',
             engine("create", 5, count(2), path="/Ps")),
            ("requires item.output.path to name a base bucket", engine("create", 5, count(2), path="")),
            ('requires the s3, s3-rdma or s3-aws storage driver, not "dummy-mock"',
             engine("create", 5, count(2), "--storage-driver-type=dummy-mock")),
            ("the bucket count applies only to newly generated objects", engine("create", 3, count(2), items)),
            ("storage.targetBucket.names (2 names) cannot be combined with item.input.path in a CREATE step",
             engine("create", 3, listed("a", "b"), "--item-input-path=/old")),
            ('the target bucket cannot be ".."', engine("create", 3, path="/../a")),
            ("--bucket-count 3 is not supported for mock workload", ["mock", "-n", "3", "--bucket-count", "3"]),
            ("--buckets with 2 buckets is not supported for mock workload", ["mock", "-n", "3", "--buckets", "a,b"])):
        r = run(args, mode=Has(["fixture"]))
        assert r.code == 2 and text in r.output and not r.asked(), (text, r.code, r.output)
    for args in [], ["--bucket-count", "1"], ["--buckets", "a"]:
        r = run(["mock", "-n", "3", *args], env={"S3_BUCKETS": "a,b"})
        assert r.code == 0 and not r.asked(), (args, r.output)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
