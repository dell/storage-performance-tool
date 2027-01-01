"""Steps over several buckets, run by the unmodified binary against a loopback S3 server.

The server has only the buckets that a case gives it and those that a step
creates. An object can only be in a bucket that is there.
"""

import json
import re
import time
from collections import Counter

import deletes
import integrity
import mixed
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
    assert r.code == 0 and set(r.spread()) == {"fixture", "new-0", "new-1"}, (r.output, r.spread())
    assert r.asked() == [("HEAD", "fixture"), *((kind, name) for name in numbered(2, "new") for kind in ("HEAD", "PUT"))]


@case
def workers_of_the_command_share_the_buckets(run, work):
    with fleet(work) as workers:
        r = run(["write-verify", "-n", "60", "-o", "1KB", "-t", "2", "--cleanup", "--bucket-count", "4", *workers.args], mode=Has())
    assert r.code == 0 and not r.objects and r.count["PUT"] == r.count["GET"] == r.count["DELETE"] == 60, (r.output, r.count)
    assert sum(kind == "PUT" for kind, _ in r.asked()) == 4, r.asked()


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
            ('requires the s3 or s3-rdma storage driver, not "dummy-mock"',
             engine("create", 5, count(2), "--storage-driver-type=dummy-mock")),
            ("the bucket count applies only to newly generated objects", engine("create", 3, count(2), items)),
            ("storage.targetBucket.names (2 names) cannot be combined with item.input.path in a CREATE step",
             engine("create", 3, listed("a", "b"), "--item-input-path=/old"))):
        r = run(args, mode=Has(["fixture"]))
        assert r.code == 2 and text in r.output and not r.asked(), (text, r.code, r.output)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
