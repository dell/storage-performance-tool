"""Steps whose objects are files.

Named pipes stand for files that are slow or never answer, and `/dev/full` is a
disk without room. No request may reach the server, which the other suites need.
"""

import csv
import json
import os
import stat
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import integrity
import stages
from integrity import fleet

KB = 1024


class Run(integrity.Run):
    def __init__(self, *args, **settings):
        super().__init__(*args, **settings)
        assert not self.count, self.count

    def said(self, name="messages.log", step=-1):
        return (self.steps[step] / name).read_text()

    def row(self, step=-1):
        with (self.steps[step] / "metrics.total.csv").open(newline="") as f:
            (row,) = csv.DictReader(f)
        return row

    def done(self, step=-1):
        """Successes, failures and bytes."""
        return tuple(self.total(column, step) for column in ("CountSucc", "CountFail", "Size"))


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def files(op, *args, threads=4):
    return ["engine", "--storage-driver-type=fs", f"--load-op-type={op}", f"--load-step-id={op}", "--run-id=77",
            f"--storage-driver-limit-concurrency={threads}", "--output-metrics-average-period=0", *args]


def create(target, n, *args, size="10KB", **settings):
    return files("create", f"--item-output-path={target}", f"--item-data-size={size}", f"--load-op-limit-count={n}", *args, **settings)


def listed(path, files):
    """A list of these files and the sizes that they should have."""
    path.write_text("".join(f"{name},0,{size},0/0\n" for name, size in files))
    return f"--item-input-file={path}"


def fill(top, n, size=5000):
    top.mkdir(parents=True, exist_ok=True)
    made = []
    for i in range(n):
        path = top / f"f{i:03}"
        path.write_bytes(os.urandom(size + i))
        made.append((path, size + i))
    return made


def rows(path):
    with path.open(newline="") as f:
        return [(row[0], int(row[2])) for row in csv.reader(f)]


@contextmanager
def pipes(top, n):
    """Files that wait for somebody at the other end."""
    top.mkdir(parents=True, exist_ok=True)
    paths = [top / f"p{i:03}" for i in range(n)]
    for path in paths:
        os.mkfifo(path)
    try:
        yield paths
    finally:
        for path in paths:
            path.unlink(missing_ok=True)


@case
def files_are_created_read_and_deleted(run, work):
    top, out = work.with_name(f"{work.name}-data"), work.with_suffix(".csv")
    r = run(create(top / "a/b", 30, f"--item-output-file={out}"))
    assert r.code == 0 and r.done() == (30, 0, 300 * KB), r.output
    made = rows(out)
    assert len(made) == 30 and {Path(name) for name, _ in made} == set((top / "a/b").iterdir()), made
    assert all(size == 10 * KB == Path(name).stat().st_size for name, size in made)
    row = r.row()
    assert row["Concurrency"] == "4" and float(row["LatencyAvg[us]"]) > 0, row
    r = run(files("read", f"--item-input-file={out}", f"--item-output-file={out}.read"))
    assert r.code == 0 and r.done() == (30, 0, 300 * KB), r.output
    assert sorted(rows(Path(f"{out}.read"))) == sorted(made)
    r = run(files("noop", f"--item-input-file={out}"))
    assert r.code == 0 and r.done() == (30, 0, 0) and len(list((top / "a/b").iterdir())) == 30, r.output
    r = run(files("delete", f"--item-input-file={out}"))
    assert r.code == 0 and r.done() == (30, 0, 0) and not list((top / "a/b").iterdir()), r.output


@case
def a_file_has_the_bytes_of_its_object(run, work):
    """Files have several pieces, whose sizes say nothing about the data."""
    tops = [work.with_name(f"{work.name}-{name}") for name in "ab"]
    same = ["--item-naming-type=serial", "--item-naming-seed=5", "--item-naming-prefix=x/y-"]
    for size in ("0", "1", "3000KB", "1MB", "1025KB"):
        for top, threads in zip(tops, (1, 3)):
            r = run(create(top / size, 3, *same, size=size, threads=threads))
            assert r.code == 0 and r.total("CountSucc") == 3, r.output
        one, other = ({p.name: p.read_bytes() for p in (top / size / "x").iterdir()} for top in tops)
        assert one == other and len(one) == 3, size
        bytes_ = {"0": 0, "1": 1, "3000KB": 3000 * KB, "1MB": KB * KB, "1025KB": 1025 * KB}[size]
        assert {len(data) for data in one.values()} == {bytes_}, size
        if bytes_ > 1:
            assert len(set(one.values())) == 3, size
    # A longer file that is there already is not one afterwards.
    (path,) = [p for p in (tops[0] / "1" / "x").iterdir()][:1]
    path.write_bytes(b"much longer")
    r = run(create(tops[0] / "1", 3, *same, size="1"))
    assert r.code == 0 and path.stat().st_size == 1, r.output


@case
def a_file_can_have_another_size_than_its_list_says(run, work):
    made = fill(work.with_name(f"{work.name}-data"), 4)
    (short, size), (long, _) = made[:2]
    items = listed(work.with_suffix(".items"), [(short, size + 700), (long, 100), *made[2:]])
    out = work.with_suffix(".csv")
    r = run(files("read", items, f"--item-output-file={out}"))
    total = size + 100 + sum(size for _, size in made[2:])
    assert r.code == 0 and r.done() == (4, 0, total), r.output
    found = sorted([(str(short), size), (str(long), 100), *((str(p), n) for p, n in made[2:])])
    assert sorted(rows(out)) == found, rows(out)
    # So do a step that repeats them, and a later load that gets them from the one that has read them.
    again = f"{out}.again"
    r = run(files("read", items, "--load-op-recycle-mode=true", "--load-op-limit-count=8", f"--item-output-file={again}"))
    assert r.code == 0 and r.done() == (8, 0, 2 * total) and sorted(rows(Path(again))) == found, (r.output, rows(Path(again)))
    last = f"{out}.last"
    loads = [stages.load("read", input={"file": items.partition("=")[2]}), stages.load("delete", output={"file": last})]
    r = run(stages.script(work, "Pipeline", loads, "--storage-driver-type=fs"))
    assert r.code == 0 and sorted(rows(Path(last))) == found and not short.exists(), (r.output, rows(Path(last)))


@case
def a_failure_names_the_file_and_the_reason(run, work):
    top = work.with_name(f"{work.name}-data")
    made = fill(top, 3)
    (top / "blocked").mkdir()
    missing = (top / "missing", 10)
    for op in ("read", "delete"):
        out = work.with_suffix(f".{op}")
        r = run(files(op, listed(work.with_suffix(".items"), [missing, *made]), f"--item-output-file={out}"))
        assert r.code == 0 and r.done()[:2] == (3, 1), r.output
        act = "open" if op == "read" else "delete"
        text = f"1 storage operations failed. First error: cannot {act} {missing[0]}: No such file or directory"
        assert text in r.said("errors.log"), r.said("errors.log")
        assert sorted(rows(out)) == sorted((str(path), size) for path, size in made), rows(out)
    # What is not a file, or has no room.
    r = run(files("read", listed(work.with_suffix(".items"), [(top / "blocked", 10)])))
    assert r.code == 1 and "Is a directory" in r.said("errors.log"), r.said("errors.log")
    r = run(create("/dev", 1, listed(work.with_suffix(".items"), [("full", 3 * KB * KB)])))
    assert r.code == 1 and r.done() == (0, 1, 0), r.output
    assert "cannot write /dev/full: No space left on device" in r.said("errors.log"), r.said("errors.log")
    # A file instead of a directory.
    fill(top, 1)
    r = run(create(top / "f000", 2, "--load-op-limit-fail-count=1"))
    assert r.code == 1 and "cannot open" in r.said("errors.log") and "Not a directory" in r.said("errors.log"), r.said("errors.log")
    if os.getuid():
        (top / "blocked").chmod(0o500)
        try:
            r = run(create(top / "blocked/new", 1))
            assert r.code == 1 and "Permission denied" in r.said("errors.log"), r.said("errors.log")
        finally:
            (top / "blocked").chmod(0o700)


@case
def every_lane_has_an_operation_of_its_own(run, work):
    """More operations than processors wait for their files, and the other lanes go on."""
    n = 3 * (os.cpu_count() or 1) + 5
    with pipes(work.with_name(f"{work.name}-pipes"), n) as paths:
        met = []

        def feed():
            # Somebody reads each of them before one gets its first byte.
            ends = []
            for path in paths:
                while True:
                    try:
                        ends.append(os.open(path, os.O_WRONLY | os.O_NONBLOCK))
                        break
                    except OSError:
                        time.sleep(0.005)
            met.append(len(ends))
            for end in ends:
                os.write(end, b"x" * 100)
                os.close(end)
        feeder = threading.Thread(target=feed, daemon=True)
        feeder.start()
        items = listed(work.with_suffix(".items"), [(path, 1000) for path in paths])
        r = run(files("read", items, "--storage-driver-threads=2", threads=n))
        feeder.join(5)
    assert met == [n] and r.code == 0 and r.done() == (n, 0, 100 * n), (met, r.output)


@case
def a_file_that_never_answers_ends_with_the_step(run, work):
    with pipes(work.with_name(f"{work.name}-pipes"), 1) as paths:
        made = fill(work.with_name(f"{work.name}-data"), 5)
        items = listed(work.with_suffix(".items"), [(paths[0], 1000), *made])
        r = run(files("read", items, "--load-step-limit-time=1s", "--load-op-wait-limit=1"))
    counts = json.loads((r.steps[0] / "custody.json").read_text())
    assert r.code == 1 and counts["unresolved"] == 1 and counts["accepted"] == 5, (r.output, counts)
    assert "WARN" in r.said() and "1 operations on files have not ended 10 s after the others" in r.said(), r.said()
    assert 11 <= r.seconds < 30, r.seconds


@case
def a_stop_ends_a_long_file(run, work):
    """Somebody takes all that is written, but there is no end."""
    with pipes(work.with_name(f"{work.name}-pipes"), 1) as paths:
        took = []

        def drain():
            total = 0
            with paths[0].open("rb", buffering=0) as f:
                while data := f.read(1 << 20):
                    total += len(data)
                    time.sleep(0.01)
            took.append(total)
        drainer = threading.Thread(target=drain, daemon=True)
        drainer.start()
        items = listed(work.with_suffix(".items"), [(paths[0].name, 1 << 40)])
        r = run(create(paths[0].parent, 1, items, "--load-step-limit-time=1s", "--load-op-wait-limit=1"))
        drainer.join(5)
    counts = json.loads((r.steps[0] / "custody.json").read_text())
    assert r.code == 1 and counts["unresolved"] == 1 and "have not ended" not in r.said(), (r.output, counts)
    assert len(took) == 1 and took[0] > 1 << 20 and r.seconds < 8, (took, r.seconds)


@case
def several_loads_share_their_files(run, work):
    top, out = work.with_name(f"{work.name}-data"), work.with_suffix(".csv")
    path = work.with_suffix(".js")
    settings = json.dumps({"item": {"output": {"path": str(top)}, "data": {"size": "10KB"}},
                           "load": {"step": {"id": "chain"}}, "storage": {"driver": {"type": "fs", "limit": {"concurrency": 3}}}})
    create_ = '.append({load: {op: {type: "create", limit: {count: 40}}}})'
    read = '.append({load: {op: {type: "read"}}})'
    path.write_text(f"PipelineLoad.config({settings}){create_}{read}.append({{load: {{op: {{type: \"delete\"}}}}}}).run();\n")
    r = run(["engine", f"--run-scenario={path}"])
    assert r.code == 0 and not list(top.iterdir()), r.output
    path.write_text(f"PipelineLoad.config({settings}){create_}.append({{item: {{output: {{file: \"{out}\"}}}}, load: {{op: {{type: \"read\"}}}}}}).run();\n")
    r = run(["engine", f"--run-scenario={path}"])
    assert r.code == 0 and {(name, size) for name, size in rows(out)} == {(str(p), 10 * KB) for p in top.iterdir()}, r.output
    with (r.steps[0] / "metrics.total.csv").open(newline="") as f:
        found = {row["OpType"]: (row["CountSucc"], row["CountFail"], row["Size"]) for row in csv.DictReader(f)}
    assert found == {"CREATE": ("40", "0", str(400 * KB)), "READ": ("40", "0", str(400 * KB))}, found
    # The first load names the files, and no other driver looks at their names.
    items = listed(work.with_suffix(".items"), [(top / "a", 1)])
    loads = [{"storage": {"driver": {"type": "dummy-mock"}}, "item": {"input": {"file": items.partition("=")[2]}},
              "load": {"op": {"type": "read"}}}, {"load": {"op": {"type": "delete"}}}]
    r = run(stages.script(work, "Pipeline", loads, "--storage-driver-type=fs"))
    assert r.code == 1 and "needs storage.driver.type=fs in its first load" in r.output and not r.steps, r.output


@case
def a_mixed_step_works_on_files(run, work):
    top = work.with_name(f"{work.name}-data")
    made = fill(top / "old", 10)
    listed(work.with_suffix(".items"), made)
    path = work.with_suffix(".js")

    def mix(weights, **more):
        settings = {"item": {"output": {"path": str(top / "new")}, "data": {"size": "10KB"}, "input": {"file": str(work.with_suffix(".items"))}},
                    "load": {"step": {"id": "mix", "limit": {}}, "op": {"weights": {"get": 0, "put": 0, "delete": 0, "stat": 0} | weights}},
                    "storage": {"driver": {"type": "fs"}}}
        path.write_text(f"MixedLoad.config({json.dumps(settings)}).run();\n")
        return ["engine", f"--run-scenario={path}", "--run-id=77", "--storage-driver-limit-concurrency=4",
                "--output-metrics-average-period=0", "--load-op-limit-count=300"]
    r = run(mix({"get": 50, "put": 30, "delete": 20}))
    assert r.code == 0, r.output
    with (r.steps[0] / "metrics.total.csv").open(newline="") as f:
        found = {row["OpType"]: (int(row["CountSucc"]), int(row["CountFail"]), int(row["Size"])) for row in csv.DictReader(f)}
    puts, gets, deletes = (found[op] for op in ("CREATE", "READ", "DELETE"))
    assert puts[0] + gets[0] + deletes[0] == 300 and puts[1] == gets[1] == deletes[1] == 0, found
    assert puts[2] == puts[0] * 10 * KB and deletes[0] <= puts[0] and 5000 * gets[0] <= gets[2] <= 5009 * gets[0], found
    left = {str(path) for path in (top / "new").iterdir()}
    assert len(left) == puts[0] - deletes[0] and len(list((top / "old").iterdir())) == 10, (found, len(left))
    # As in v5, those that the step has deleted are on its list too.
    created = {name for name, _ in rows(r.steps[0] / "put-remaining.csv")}
    assert left <= created and len(created) == puts[0], (found, len(created))
    r = run(mix({"get": 50, "stat": 50}))
    assert r.code == 1 and "the fs storage driver has no STAT operation" in r.output and not r.steps, r.output


@case
def workers_create_files_of_their_own(run, work):
    top, out = work.with_name(f"{work.name}-data"), work.with_suffix(".csv")
    with fleet(work) as workers:
        r = run(create(top, 31, f"--item-output-file={out}", *workers.args))
        assert r.code == 0 and r.done() == (31, 0, 310 * KB), r.output
        assert {name for name, _ in rows(out)} == {str(path) for path in top.iterdir()} and len(rows(out)) == 31
        r = run(files("read", f"--item-input-file={out}", *workers.args))
        assert r.code == 0 and r.done() == (31, 0, 310 * KB), r.output
        victim = next(top.iterdir())
        victim.unlink()
        r = run(files("delete", f"--item-input-file={out}", *workers.args))
        assert r.code == 0 and r.done() == (30, 1, 0) and not list(top.iterdir()), r.output


@case
def settings_are_checked_before_the_first_file(run, work):
    top = work.with_name(f"{work.name}-data")
    items = listed(work.with_suffix(".items"), [(top / "a", 1)])
    new = create(top, 1)
    for args, text in [
        (files("stat", items), "has no STAT operation"),
        (files("list"), "fs"),
        (files("update", items, "--storage-object-tagging-enabled=true"), "has no versions or tags of objects"),
        (files("update", "--load-op-limit-count=1"), "needs item.input.file, a list of the files to update"),
        (create("", 1), "needs item.output.path, the directory of new files"),
        (files("read", "--load-op-limit-count=1"), "needs item.input.file, a list of the files to read"),
        (files("delete", "--load-op-limit-count=1"), "item"),
        ([*new, "--item-data-ranges-threshold=1KB"], "needs item.data.ranges.threshold=0"),
        ([*new, "--storage-object-versioning=true"], "has no versions or tags of objects"),
        ([*new, "--storage-net-http-versioning=true"], "has no versions or tags of objects"),
        ([*new, "--storage-object-tagging-enabled=true"], "has no versions or tags of objects"),
        (files("read", items, "--storage-net-http-read-metadata-only=true"), "has no metadata to read"),
        ([*new, "--storage-integrity-mode=metadata"], "needs storage.driver.type s3, s3-rdma or s3-aws"),
        ([*new, "--storage-net-interfaces=lo"], "NIC Sets require an S3 object workload"),
        ([*new, "--storage-net-endpoint-selection=round-robin"], "needs storage.driver.type=s3"),
        ([*new, "--storage-targetBucket-count=2"], "requires the s3, s3-rdma or s3-aws storage driver"),
        (files("read", items, "--load-op-read-range-size=1"), "needs storage.driver.type=s3"),
        ([*new, "--storage-targetBucket-names=other"], "has no buckets and needs an empty storage.targetBucket.names"),
        ([*new, "--storage-checksum-enabled=true"], "has no checksums"),
        (files("delete", items, "--item-input-path=data"), "needs a whole path in item.input.path"),
        ([*new, "--storage-driver-type=http"], "unknown storage-driver-type"),
    ]:
        r = run(args)
        assert r.code == 2 and text in r.output and not r.steps, (args, r.code, r.output)
    assert not top.exists()


if __name__ == "__main__":
    integrity.main(CASES, launch=Run)
