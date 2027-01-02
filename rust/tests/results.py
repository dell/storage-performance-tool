"""What a run leaves for its reader, by the unmodified binary.

A loopback S3 server counts the requests, and the summary has to have the same
numbers. Cases with workers start a private loopback sshd and need its client.
"""

import json
import os
import pty
import re
import stat
import subprocess

import deletes
import integrity
import listing
import mixed
import rdma_integrity
import stages
from integrity import SECRET, fleet
from rdma_integrity import LO, fake, prepare

CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


class Run(rdma_integrity.Run):
    def __init__(self, options, work, *args, **settings):
        self.binary = options.binary
        super().__init__(options, work, *args, **settings)

    def sent(self):
        """The requests by their method."""
        return {name: count for name, count in self.count.items() if name.isupper()}

    def json(self, name):
        return json.loads((self.work / name).read_text())

    def params(self):
        return self.json("spt_run_params.json")

    def text(self):
        """The saved summary, which was printed too."""
        text = self.report().read_text()
        assert f"Auto-results: summary saved to {self.report()}" in self.output, self.output
        assert SECRET not in text
        return text

    def value(self, label):
        """What the summary says behind a label."""
        (value,) = re.findall(rf"^  • {re.escape(label)} +(.*)$", self.text(), re.M)
        return value

    def rows(self, first):
        """The cells of the table with this heading in its second column."""
        tables = re.findall(r"^┌.*?^└", self.text(), re.M | re.S)
        (table,) = [table for table in tables if first in table.split("\n")[1]]
        rows = [[cell.strip() for cell in line.strip("│").split(" │ ")] for line in table.split("\n") if line[0] == "│"]
        return {row[0]: dict(zip(rows[0], row)) for row in rows[1:]}

    def warnings(self):
        return re.findall(r"^  (?:⚠|•) (.*)$", self.text().partition("Warnings")[2], re.M)


def write(n, *args, size="10KB"):
    return ["write", "--label=pair", "-n", str(n), "-o", size, "--threads=2", *args]


def spt(r, *args, code=0, cwd=None, env=(), before=()):
    done = subprocess.run([*before, r.binary, *map(str, args)], cwd=cwd or r.work.parent, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=60, check=False, restore_signals=False,
                          env={"HOME": str(r.work), "PATH": os.defpath, **dict(env)})
    output = done.stdout.decode()
    assert done.returncode == code, (args, done.returncode, output)
    return output


@case
def a_run_is_summed_up(run, work):
    r = run(write(30, "--cleanup", "--prefix=a/b"))
    assert r.code == 0 and r.sent() == {"PUT": 30, "DELETE": 30}, r.output
    text = r.text()
    assert text in r.output and not r.warnings(), r.output
    assert r.value("Workload") == "Write" and r.value("Object size") == "10.00 KiB (30 objects)", text
    assert r.value("Bucket") == "fixture" and r.value("Options") == "cleanup" and r.value("Threads") == "2", text
    assert r.value("Data moved") == "300.00 KiB" and "1 participant, consistency verified" in r.value("Engine"), text
    rows = r.rows("Object Size")
    assert [(name, row["Success"], row["Data Moved"], row["Failed"]) for name, row in rows.items()] == [
        ("Create", "30", "300.00 KiB", "0"), ("Delete", "30 logical API requests", "—", "0")], rows
    params, index, engine = r.params(), r.json("index.json"), r.json("engine.info.json")
    steps = [step.name for step in r.steps]
    assert steps == params["expectedStepIds"] == [step["stepId"] for step in index["steps"]], (steps, params, index)
    for step, path in zip(index["steps"], r.steps):
        files = {f["name"]: (f["size"], f["status"]) for f in step["files"]}
        assert files == {f"log/{path.name}/{p.name}": (p.stat().st_size, "ok") for p in path.iterdir()}, files
    assert {f["name"] for f in index["runFiles"]} == integrity.DESCRIPTION and "integrity" not in index, index
    asked = params["scenarioParams"]
    assert (asked["Bucket"], asked["Prefix"], asked["ObjectCount"], asked["Cleanup"]) == ("fixture", "a/b", 30, True), asked
    assert params["lifecycle"] == {"workload": {"state": "COMPLETED"}} and params["workloadType"] == "write", params
    assert params["resultsRoot"] == str(r.work) and asked["RunID"] == engine["run_id"], (params, engine)
    (build,), (host,) = engine["builds"], engine["participants"]
    assert (build["revision"], host["role"]) == (params["cli"]["revision"], "standalone"), engine
    modes = {p.name: stat.S_IMODE(p.stat().st_mode) for p in r.work.iterdir() if p.is_file()}
    assert modes.pop(r.report().name) == 0o644 and set(modes.values()) == {0o600} and not r.extra(), modes


@case
def each_run_makes_its_own_directory(run, work):
    r = run(write(5))
    home = r.work / "home"
    home.mkdir()
    mock = ["run", "mock", "-n", "20", "-o", "4KB", "--headless"]
    assert "cannot read results" in spt(r, "results", cwd=home, code=1)
    spt(r, *mock, cwd=home)
    (first,) = (home / "results").iterdir()
    spt(r, *mock, "--label=other", "--results-dir=results", cwd=home)
    (second,) = set((home / "results").iterdir()) - {first}
    assert first.name.startswith("mt-") and second.name.startswith("other-"), (first, second)
    for listed in (spt(r, "results", cwd=home), spt(r, "results", home / "results")):
        rows = [line.strip("│ ").split(" │ ") for line in listed.split("\n") if line.startswith("│")]
        rows = [[cell.strip() for cell in row] for row in rows]
        assert [(row[0], *row[2:]) for row in rows[1:]] == [
            (second.name, "mock", "COMPLETED"), (first.name, "mock", "COMPLETED")], listed
    (stored,) = second.glob("spt_*_results_summary.txt")
    assert stored.name == f"spt_{second.name}_results_summary.txt"
    text = stored.read_text()
    assert spt(r, "results", second) == text and f"SPT Run Summary  •  {second.name}  •" in text, text
    # It can be made again, also without the index.
    stored.unlink()
    assert spt(r, "results", second) == text
    (second / "index.json").unlink()
    assert spt(r, "results", second) == text
    # This is how v5 has the files.
    index = json.loads((first / "index.json").read_text())
    text = spt(r, "results", first)
    (first / f"spt_{first.name}_results_summary.txt").unlink()
    for step in index["steps"]:
        for file in step["files"]:
            old = first / file["name"]
            file["name"] = f"{step['stepId']}.{old.name}"
            old.rename(first / file["name"])
    (first / "index.json").write_text(json.dumps(index))
    assert spt(r, "results", first) == text
    assert "has no results of a run" in spt(r, "results", first / "log", code=1)
    assert "Usage: spt results [DIR]" in spt(r, "results", "-x", code=2)
    assert "Usage: spt results [DIR]" in spt(r, "results", "--help")
    # An engine leaves no summary, but its files are enough for one.
    spt(r, "engine", f"--log-dir={home / 'engine'}", "--load-op-limit-count=20", "--load-step-id=alone")
    assert not (home / "engine/index.json").exists() and "│ Alone " in spt(r, "results", home / "engine")


@case
def a_read_has_a_seed(run, work):
    r = run(["read", "--label=pair", "-n", "40", "--seed-objects=10", "-o", "10KB", "--threads=2", "--cleanup",
             "--read-phase-pause-seconds=1"])
    assert r.code == 0 and r.sent() == {"PUT": 10, "GET": 40, "DELETE": 10}, r.output
    rows = r.rows("Object Size")
    assert [(name, row["Success"]) for name, row in rows.items()] == [
        ("Read", "40"), ("Delete", "10 logical API requests")], rows
    assert len(r.params()["expectedStepIds"]) == len(r.json("index.json")["steps"]) == 3 and not r.warnings(), r.output


@case
def a_mixed_step_has_a_row_per_operation(run, work):
    args = ["mixed", "--label=pair", "-d", "1s", "--seed-objects=20", "-o", "10KB", "--threads=2", "--get-distrib=40",
            "--stat-distrib=30", "--put-distrib=20", "--delete-distrib=10"]
    r = run(args, storage=mixed.Storage)
    assert r.code == 0 and not r.warnings(), r.output
    rows = r.rows("Configured")
    counts = {name: (row["Configured"], int(row["Success"]), row["Failure"]) for name, row in rows.items()}
    assert counts == {"READ": ("40%", r.count["GET"], "0"), "STAT": ("30%", r.count["HEAD"], "0"),
                      "CREATE": ("20%", r.count["PUT"] - 20, "0"), "DELETE": ("10%", r.count["DELETE"], "0")}, (counts, r.count)
    (total,) = r.rows("Object Size").values()
    assert int(total["Success"]) == sum(count for _, count, _ in counts.values()), (total, counts)
    asked = r.params()["scenarioParams"]
    assert [asked[f"{name}Distrib"] for name in ("Get", "Stat", "Put", "Delete")] == [40, 30, 20, 10], asked
    # v5 accepts no run of which one operation never worked.
    r = run(args, storage=mixed.Storage, mode="seeds only")
    failed = r.rows("Configured")["CREATE"]["Failure"]
    reason = f"every CREATE request of phase Mixed failed ({failed} failed, 0 succeeded)"
    assert r.code == 1 and r.warnings()[0] == f"The run failed: {reason}", r.output
    assert r.params()["lifecycle"]["workload"] == {"state": "FAILED", "error": reason}, r.params()
    # Nobody needs the files of the step for that.
    r = run([*args, "--engine-override=output.metrics.summary.persist=false"], storage=mixed.Storage, mode="seeds only")
    assert r.code == 1 and "every CREATE request of phase Mixed failed" in r.output, r.output
    assert r.value("Data moved") == "unavailable", r.text()


@case
def a_delete_has_its_details(run, work):
    r = run(["delete", "--label=pair", "-n", "60", "-o", "1KB", "--threads=2", "--delete-batch-size=20", "--verify"],
            storage=deletes.Storage)
    assert r.code == 0 and r.count["POST"] == 3, (r.count, r.output)
    (step,), (found,) = zip(*r.params()["deleteMetrics"].items())
    assert step == r.steps[1].name and found["objects"]["accepted"] == found["verification"]["verified_absent"] == 60, found
    assert r.value("Requests").startswith("attempted 3, full success 3, partial 0, failed 0, unresolved 0"), r.text()
    assert r.value("Objects").startswith("selected 60, attempted 60, accepted 60") and not r.warnings(), r.text()
    # The terminal gets a part of it.
    assert r.text() not in r.output and "report truncated; see file for full details" in r.output, r.output
    # Those of a step that has lost a worker are still worth a look.
    with fleet(work) as workers:
        r = run(["delete", "--label=lost", "-n", "1200", "-o", "1KB", "--threads=1", "--delete-batch-size=10", *workers.args],
                storage=deletes.Storage, stop=lambda server: server.count["POST"] > 5, act=workers.kill_one)
    assert r.code == 1 and len(r.params()["deleteMetrics"]) == 1 and "reconciled false" in r.value("Completion"), r.output


@case
def a_run_that_ended_early_says_why(run, work):
    r = run(write(0, "-d", "20s"), stop=lambda server: server.count["PUT"] > 50)
    assert r.code == 1 and r.warnings() == ["The run was stopped before its end"], r.output
    assert r.params()["lifecycle"]["workload"] == {"state": "STOPPED", "error": "run cancelled"}, r.params()
    assert r.rows("Object Size")["Create"]["Success"] == str(r.total("CountSucc")) != "0", r.output
    r = run(write(400, "--engine-override=load.op.limit.fail.count=3"), mode="refuse-some")
    # The other lane can have a request under way then.
    failed = r.total("CountFail")
    assert r.code == 0 and failed in (4, 5) and r.warnings()[0] == f"Create: {failed} requests failed", r.output
    assert f"stopped at its failure limit after {failed} failed requests (load.op.limit.fail.count 3)" in r.warnings()[1], r.output
    # A failure between the steps is one of the run.
    r = run(write(5, "--provision-target-bucket=false", "-b", "gone"), storage=mixed.Storage)
    assert r.code == 1 and r.warnings()[0].startswith('The run failed: target bucket "gone" does not exist'), r.output
    assert r.rows("Object Size")["Create"]["Success"] == "—", r.output


@case
def a_time_limit_of_the_run_is_a_planned_end(run, work):
    script = work.with_name("two.js")
    script.write_text("""const more = {item: {data: {size: "1KB"}}, load: {op: {limit: {count: 20}}}};
        PreconditionLoad.config(more).run();
        java.lang.Thread.sleep(60000);""")
    runs = [write(0, "-d", "60s"), ["--scenario", str(script)], write(0, "-d", "60s")]
    with fleet(work, 2) as workers:
        runs[2] += workers.args
        for args in runs:
            r = run([*args, "--auto-terminate-seconds=3"])
            assert r.code == 0 and "the run was stopped at the 3 s deadline" in r.output, r.output
            assert r.params()["lifecycle"]["workload"] == {"state": "STOPPED"}, r.params()
            assert r.warnings() == ["The run was stopped before its end"], r.output
    # A run that has not begun to work has no result.
    items = work.with_name("many.csv")
    items.write_text("fixture/a,0,1,0/0\n" * 3_000_000)
    r = run(["read", f"--items-file={items}", "-n", "1", "--auto-terminate-seconds=1"])
    assert r.code == 1 and "the 1 s deadline was over before the first step began" in r.output, r.output
    assert not r.steps and not r.count, r.count
    # A later step is still looking at its list, whoever wants to have it.
    items.write_text("bucket,key,size,version_id\n" + "".join(f"fixture,o{i:07},1024,\n" for i in range(1_500_000)))
    mock, given = {"storage": {"driver": {"type": "dummy-mock"}}}, {"item": {"input": {"file": str(items)}}}
    load = given | {"load": {"op": {"type": "read", "weight": 100, "limit": {"count": 5}}}}
    mixed = given | {"load": {"op": {"limit": {"count": 5}, "weights": {"get": 50, "put": 50, "delete": 0, "stat": 0}}}}
    for step in (f"WeightedLoad.config({json.dumps(mock)}).append({json.dumps(load)})",
                 f"PipelineLoad.config({json.dumps(mock)}).append({json.dumps(load)})",
                 f"MixedLoad.config({json.dumps(mock)}).config({json.dumps(mixed)})",
                 f"ReadLoad.config({json.dumps(mock)}).config({json.dumps(load)})"):
        script.write_text(f"""Load.config({json.dumps(mock | {"load": {"op": {"limit": {"count": 10}}}})}).run();
            {step}.run();""")
        r = run(["--scenario", str(script), "--auto-terminate-seconds=1"])
        assert r.code == 0 and "the run was stopped at the 1 s deadline" in r.output and len(r.steps) == 1, (step, r.output[-1500:])
    # It does not hide a failure, and nothing is proved before its end.
    items = work.with_name("limit.csv")
    items.write_text("".join(f"fixture/none{i},0,1024,0/0\n" for i in range(1000)))
    r = run(["read", f"--items-file={items}", "-d", "60s", "--engine-override=load.op.limit.rate=50",
             "--auto-terminate-seconds=3"])
    assert r.code == 1 and r.count["GET"] > 1 and "0 succeeded" in r.output.splitlines()[-1], r.output
    r = run(["write-verify", "-n", "5000000", "-o", "1KB", "--auto-terminate-seconds=3", "-b", "pair"])
    assert r.code == 1 and "run cancelled" in r.output, r.output


class Silent(integrity.Storage):
    """It takes objects without an answer."""

    def do_PUT(self):
        if self.target()[0].count("/") < 2:
            return super().do_PUT()
        self.rfile.read(int(self.headers["Content-Length"]))
        self.rfile.read(1)  # Until the client gives up.
        self.close_connection = True


@case
def the_end_of_the_run_hides_no_failure(run, work):
    late = write(0, "-d", "60s", "--engine-override=load.op.wait.limit=1", "--auto-terminate-seconds=2")
    with fleet(work, 2) as workers:
        for args in (late, [*late, *workers.args]):
            r = run(args, storage=Silent)
            assert r.code == 1 and "run cancelled with unreconciled operations" in r.output.splitlines()[-1], r.output
            assert r.params()["lifecycle"]["workload"]["state"] == "STOPPED", r.params()


@case
def a_time_limit_hides_no_lost_worker(run, work):
    script = work.with_name("pause.js")
    script.write_text("""Load.config({"storage": {"driver": {"type": "dummy-mock"}},
                                       "load": {"op": {"limit": {"count": 50}}, "step": {"id": "first"}}}).run();
        spt.sleep(60000);""")
    args = ["--scenario", str(script), "--auto-terminate-seconds=6"]
    with fleet(work, 2) as workers:
        r = run([*args, *workers.args])
        assert r.code == 0 and "the run was stopped at the 6 s deadline" in r.output, r.output
        home = work / "lost"
        first = lambda _: (home / "log/first/metrics.total.csv").exists()
        r = run([*args, *workers.args], directory=home, stop=first, act=workers.kill_one)
    assert r.code == 1 and "deadline" not in r.output and r.seconds > 5, (r.code, r.seconds, r.output)
    assert r.params()["lifecycle"]["workload"]["error"] == "worker shutdown unconfirmed", r.params()


@case
def a_refused_run_leaves_nothing(run, work):
    for args, code in ((write(5, "--engine-override=storage.net.timeoutMilliSec=-7"), 2), (["read", "--items-file=none.csv"], 1),
                       (["--scenario", "none.js"], 1)):
        r = run(args)
        assert r.code == code and not r.count and not [*r.work.iterdir()], (args, r.code, r.output, [*r.work.iterdir()])


@case
def a_script_is_kept(run, work):
    script = work.with_name("steps.js")
    source = """// A comment.
        Load.config({"storage": {"driver": {"type": "dummy-mock"}}, "item": {"data": {"size": "1KB"}},
                     "load": {"op": {"limit": {"count": 50}}, "step": {"id": "from-a-script"}}}).run();"""
    script.write_text(source)
    r = run(["--scenario", str(script)])
    kept = r.work / "steps.js"
    assert r.code == 0 and kept.read_text() == source and stat.S_IMODE(kept.stat().st_mode) == 0o600, r.output
    assert r.value("Scenario file") == r.params()["scenarioStoredPath"] == str(kept) and r.value("Workload") == "Script", r.text()
    assert r.rows("Object Size")["Script"]["Success"] == "50" and not r.warnings(), r.text()
    assert {f["name"] for f in r.json("index.json")["runFiles"]} == integrity.DESCRIPTION | {"steps.js"}
    # It can be there already, but another file stays.
    script.write_text(source.replace("from-a-script", "another-one"))
    r = run(["--scenario", str(script)], directory=r.work)
    assert r.code == 0 and "Warning: the script was not copied to the results" in r.output, r.output
    assert kept.read_text() == source and "scenarioStoredPath" not in r.params() and len(r.steps) == 2, r.params()
    kept.write_text(source.replace("from-a-script", "a-third-one"))
    r = run(["--scenario", str(kept)], directory=r.work)
    assert r.code == 0 and "not copied" not in r.output and r.params()["scenarioStoredPath"] == str(kept), r.output
    # These are the results of the last run only.
    assert [step["stepId"] for step in r.json("index.json")["steps"]] == ["a-third-one"] and len(r.steps) == 3
    assert list(r.rows("Object Size")) == ["One"], r.text()


@case
def loads_that_do_the_same_are_all_counted(run, work):
    script = work.with_name("loads.js")
    mock = {"storage": {"driver": {"type": "dummy-mock"}}, "item": {"data": {"size": "1KB"}}}

    def run_loads(ids, **settings):
        loads = [stages.weighted("create", 50, n, id=id) for n, id in zip((30, 40), ids)]
        step = {"load": {"step": {"id": "several"}}} | mock
        script.write_text(f"WeightedLoad.config({json.dumps(step)})" + "".join(f".append({json.dumps(load)})" for load in loads) + ".run();")
        return run(["--scenario", str(script)], **settings)

    first = run_loads((None, None))
    assert first.code == 0 and first.rows("Object Size")["Several"]["Success"] == "70", first.output
    assert first.value("Data moved") == "70.00 KiB" and not first.warnings(), first.text()
    # Those with an ID of their own are steps for the reader.
    r = run_loads(("one-put", "two-put"), directory=first.work)
    assert r.code == 0 and r.value("Data moved") == "70.00 KiB", r.output
    rows = {name: row["Success"] for name, row in r.rows("Object Size").items()}
    assert {"Put (one-put)": "30", "Put (two-put)": "40"}.items() <= rows.items() and "Several" not in rows, rows
    # The results of one run can be told from those of another, also without the index.
    text = r.text()
    r.report().unlink()
    (r.work / "index.json").unlink()
    assert spt(r, "results", r.work) == text
    (r.work / "index.json").write_text(json.dumps({"runId": 5, "steps": [{"stepId": "several"}]}))
    other = spt(r, "results", r.work)
    assert "index.json belongs to another run" in other and "│ Put (one-put) " in other and "70.00 KiB" in other, other
    (r.work / "index.json").unlink()
    (r.work / "spt_run_params.json").unlink()
    assert "these are the steps of 2 runs" in spt(r, "results", r.work)
    # A pipe has no end.
    os.mkfifo(r.work / "index.json")
    assert "cannot read index.json (it is no file of a run)" in spt(r, "results", r.work, code=1)


@case
def evidence_of_a_verification_is_never_replaced(run, work):
    first = run(integrity.write_verify(30, "--cleanup"),
                damage=lambda n, path, data, meta: (data, {}) if n <= 5 else None)
    assert first.code == 20 and integrity.counts(first.index()) == [30, 30, 25, 5, 5], first.output
    assert first.value("Selection") == "selected 30, attempted 30, verified 25, remaining 5, corrupt 5", first.text()
    assert first.output.index("Integrity artifacts") < first.output.index("SPT Run Summary"), first.output
    assert first.params()["lifecycle"]["workload"]["state"] == "COMPLETED", first.params()
    assert first.warnings()[0] == "The verification failed: 5 objects are corrupt", first.text()
    assert re.search(rf"│ {first.work.name} .*│ write-verify +│ FAILED ", spt(first, "results", first.work.parent))
    evidence = (first.work / "index.json").read_bytes()
    for content, reason in ((evidence, "has the index.json of a verification"),
                            (evidence[:-20], "has an index that nobody can read: index.json is not valid")):
        (first.work / "index.json").write_bytes(content)
        before = {p: p.read_bytes() for p in first.work.iterdir() if p.is_file()}
        r = run(write(3), directory=first.work)
        assert r.code == 1 and not r.count and reason in r.output and "Use a fresh one" in r.output, r.output
        assert before == {p: p.read_bytes() for p in first.work.iterdir() if p.is_file()}
    # A full disk can have prevented the index.
    (first.work / "index.json").unlink()
    r = run(write(3), directory=first.work)
    assert r.code == 1 and not r.count and "has the written.csv of a verification" in r.output, r.output
    assert re.search(rf"│ {first.work.name} .*│ write-verify +│ FAILED ", spt(first, "results", first.work.parent))
    first.report().unlink()
    assert "The verification failed: it has left no index.json" in spt(first, "results", first.work)
    # The index of another one proves nothing for it.
    (first.work / "index.json").write_bytes((run(integrity.write_verify(30)).work / "index.json").read_bytes())
    assert re.search(rf"│ {first.work.name} .*│ write-verify +│ FAILED ", spt(first, "results", first.work.parent))
    (first.work / "index.json").unlink()
    # It can have failed before it had any of its files.
    for path in [*first.work.glob("*.csv"), *first.work.glob("*.complete.json")]:
        path.unlink()
    r = run(write(3), directory=first.work)
    assert r.code == 1 and not r.count and "has the spt_run_params.json of a verification" in r.output, r.output
    # Any run can give its list the name of one of them.
    other = work.with_name("named")
    for _ in range(2):
        r = run(write(3, f"--engine-override=item.output.file={other}/written.csv"), directory=other)
        assert r.code == 0 and len((other / "written.csv").read_text().splitlines()) == 3, r.output
        (other / "written.csv").rename(other / "verified.csv")
    # But not that of a file that each run has.
    for name in ("index.json", "spt_named_results_summary.txt"):
        r = run(write(3, f"--engine-override=item.output.file={other}/{name}"), directory=other)
        assert r.code == 1 and "item.output.file cannot be a result file of the run" in r.output, r.output


@case
def a_phase_that_only_fails_fails_the_run(run, work):
    items = work.with_name("gone.csv")
    items.write_text("".join(f"{work}-gone-{i},{i},1024,0/0\n" for i in range(5)))
    script = work.with_name("failing.js")
    for ids, reason in (((None, None), "every READ request of phase Several failed (5 failed, 0 succeeded)"),
                        (("one-put", "two-read"), "every request of phase Read failed (5 failed, 0 succeeded)")):
        loads = [stages.weighted("create", 50, 5, id=ids[0]), stages.weighted("read", 50, 5, id=ids[1], input=stages.file(items))]
        config = {"load": {"step": {"id": "several"}}, "storage": {"driver": {"type": "fs"}},
                  "item": {"data": {"size": "1KB"}, "output": {"path": f"{work}-made"}}}
        script.write_text(f"WeightedLoad.config({json.dumps(config)})" + "".join(f".append({json.dumps(load)})" for load in loads) + ".run();")
        r = run(["--scenario", str(script)])
        assert r.code == 1 and f"spt: {reason}" in r.output, r.output
        assert r.params()["lifecycle"]["workload"] == {"state": "FAILED", "error": reason}, r.params()

    # An empty page does not tell that there are no objects if the next one is missing.
    def pages(number, query, text):
        more = "<IsTruncated>true</IsTruncated><NextContinuationToken>after+/= a</NextContinuationToken>"
        return text.replace("<IsTruncated>false</IsTruncated>", more) if number == 1 else 403

    r = run(["list", "--label=pair", "--threads=1"], storage=listing.Storage, mode=pages)
    assert r.code == 1 and "phase List found no objects and 1 request failed" in r.output, r.output


@case
def a_run_without_a_summary_fails(run, work):
    first = run(write(5))
    for name, text in ((first.report().name, "it was not saved"),
                       ("spt_run_params.json", "the options of the run were not saved"),
                       ("engine.info.json", "the options of the run were not saved")):
        # Nobody takes the numbers of the run before for those of this one.
        old = first.work / name
        old.rename(first.work / "moved")
        old.mkdir()
        r = run(write(3), directory=first.work)
        assert r.code == 1 and f"spt: the results summary could not be produced: {text}" in r.output, r.output
        assert "SPT Run Summary" not in r.output and len(r.objects) == 3, r.output
        assert f"still has the {name} of another run" in r.output, r.output
        later = spt(first, "results", first.work, code=int(name == "spt_run_params.json"))
        expected = {"spt_run_params.json": "cannot read", "engine.info.json": "these are the steps of"}
        assert expected.get(name, "Data moved         30.00 KiB") in later, later
        old.rmdir()
        (first.work / "moved").rename(old)
    # The index of many steps is too large, but the results are not those of the run before.
    step = {"load": {"op": {"limit": {"count": 1}}}, "item": {"data": {"size": "1KB"}}, "storage": {"driver": {"type": "dummy-mock"}}}
    script = work.with_name("many.js")
    script.write_text(f"for (let i = 0; i < 9; i++) Load.config({json.dumps(step)}).run();")
    first = run(write(5))
    few = ["prlimit", "--fsize=14000"]
    output = spt(first, "run", "--scenario", script, "--headless", "--log-dir", first.work, code=1, before=few)
    assert "the results summary could not be produced: index.json was not saved" in output, output
    text = spt(first, "results", first.work)
    assert "  • Data moved         9.00 KiB\n" in text and "  • Workload           Write" not in text, text
    # Nobody can look for the files of a run.
    log = work.with_name("closed") / "log"
    log.mkdir(parents=True)
    log.chmod(0o300)
    output = spt(first, "run", "mock", "-n3", "-o1KB", "--headless", "--log-dir", log.parent, code=1)
    log.chmod(0o700)
    assert "the results summary could not be produced: " in output, output


@case
def a_terminal_gets_the_short_summary(run, work):
    r = run(write(3))
    main, side = pty.openpty()
    home = r.work / "home"
    home.mkdir()
    process = subprocess.Popen([r.binary, "run", "mock", "-n", "20", "-o", "4KB", "--log-dir", str(home / "x")],
                               cwd=home, stdin=side, stdout=side, stderr=side, close_fds=True,
                               env={"HOME": str(home), "PATH": os.defpath, "TERM": "xterm"})
    os.close(side)
    shown = b""
    try:
        while data := os.read(main, 65536):
            shown += data
    except OSError:  # Nobody has the other side any more.
        pass
    os.close(main)
    text = shown.decode().replace("\r", "")
    assert process.wait(timeout=30) == 0 and "\nRun x (20" in text and "Totals: duration" in text, text
    assert "SPT Run Summary" not in text and "SPT Run Summary" in (home / "x/spt_x_results_summary.txt").read_text(), text


@case
def workers_are_named(run, work):
    with fleet(work) as workers:
        r = run(write(41, *workers.args, "--interfaces=lo", "--host-interfaces=w1=none"))
        assert r.code == 0 and r.rows("Object Size")["Create"]["Success"] == "41", r.output
        params, engine = r.params(), r.json("engine.info.json")
        assert params["hosts"] == [{"host": host, "original": host} for host in ("w0", "w1", "w2")], params
        assert params["hostInterfaces"] == {"w1": "none"} and params["scenarioParams"]["Interfaces"] == ["lo"], params
        assert [(one["node_id"], one["role"]) for one in engine["participants"]] == [
            ("w0", "entry"), ("w1", "worker"), ("w2", "worker")], engine
        assert r.value("Hosts (3)") == "w0, w1, w2" and "3 participants, consistency verified" in r.value("Engine"), r.text()
        assert r.value("Interfaces") == "lo" and r.value("Host interfaces") == "w1=none" and not r.warnings(), r.text()
        # One that is lost leaves the numbers of the others.
        r = run(write(0, "-d", "20s", *workers.args), stop=lambda server: server.count["PUT"] > 50, act=workers.kill_one)
        assert r.code == 1 and r.params()["lifecycle"]["workload"]["state"] == "FAILED", r.output
        assert r.warnings()[0].startswith("The run failed: ") and "Artifact Health" in r.text(), r.text()


class Lost(rdma_integrity.Storage):
    """A worker can be gone before the service has its data."""
    def receive(self):
        self.directory = self.home
        try:
            return super().receive()
        except (AssertionError, OSError):
            return b"", []


@case
def the_data_path_has_the_counters_of_rdma(run, work):
    device = fake(Run.options)
    with fleet(work, more=" ".join(f"{name}={value}" for name, value in device[1].items())) as workers:
        for args in ([], workers.args):
            r = run(write(40, *LO, *args), device=device)
            assert r.code == 0 and r.count["token"] == 40 and not r.warnings(), r.output
            (step,), (stats,) = zip(*r.params()["driverStats"].items())
            counters = stats["counters"]
            assert step == r.steps[0].name and stats["driver"] == "s3-rdma" and stats.get("reporting") == (3 if args else None), stats
            assert counters["rdma_requests_sent"] == counters["rdma_transferred"] == 40 and "driverStatsError" not in r.params(), stats
            assert stats["gauges"] == {"drivers": 3 if args else 1, "transport_available": 3 if args else 1}, stats
            assert r.value("Requests") == "40 transfers reported over RDMA, 0 payload requests sent over HTTP", r.text()
        # Nobody knows what a lost worker has sent.
        r = run(write(0, "-d", "20s", *LO, *workers.args), storage=type("Handler", (Lost,), {"home": device[0]}),
                stop=lambda server: server.count["PUT"] > 50, act=workers.kill_one)
        assert r.code == 1 and "driverStats" not in r.params() and "RDMA Data Path" not in r.text(), r.params()
        assert any(text.startswith("S3-RDMA driver statistics are not available") for text in r.warnings()), r.text()
    r = run(write(5, *LO[:-1], "1MB"))
    assert r.code == 0 and r.value("Requests") == "0 transfers reported over RDMA, 5 payload requests sent over HTTP", r.output
    assert r.warnings() == ["Create: the S3-RDMA driver ran and no payload moved over RDMA"], r.text()


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
