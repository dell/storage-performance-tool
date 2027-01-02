"""What a script can do beside running one step after the other, by the unmodified binary.

Steps run at the same time, stop when the script says so and end with it, on
one host and with workers. Programs that the script starts end with it too.
"""

import csv
import json
import os
import signal
import socket
import threading
import time
import urllib.request
from contextlib import contextmanager

import cluster_recovery
import deletes
import endpoints
import integrity
import listing
import rdma_integrity
import stages
from deletes import held, inventory
from integrity import free_port
from listing import named
from rdma_integrity import prepare


class Storage(stages.Storage):
    """With the mode "meet N", no object is stored before there are some of N steps."""

    def do_PUT(self):
        server = self.server
        parts = self.target()[0].split("/")
        if server.mode.startswith("meet") and len(parts) > 3:
            with server.lock:
                there = server.failures.setdefault("there", set())
                there.add(parts[2])
            until = time.monotonic() + 50
            while len(there) < int(server.mode[5:]):
                assert time.monotonic() < until, f"only {there} at the same time"
                time.sleep(0.005)
        server.failures["last"] = time.time()
        super().do_PUT()


class Run(stages.Run):
    storage = Storage

    def step(self, name):
        """What the files of a step say about its end."""
        (step,) = [step for step in self.steps if step.name == name]
        return json.loads((step / "custody.json").read_text())

    def says(self, name):
        (step,) = [step for step in self.steps if step.name == name]
        return (step / "messages.log").read_text()


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


SOURCE = """
const S3 = {storage: {driver: {type: "s3"}}};
const { MILLISECONDS, SECONDS } = java.util.concurrent.TimeUnit;
const expect = (value, wanted) => { if (value !== wanted) throw Error(`${value} instead of ${wanted}`); };
const step = (type, id, {count = 0, time = 0, item = {}, ...more} = {}) => Load
    .config({load: {step: {id, limit: {time}}, op: {type, limit: {count}}}, item: {data: {size: "1KB"}, ...item}})
    .config(more);
const create = (id, {file = null, ...more} = {}) => step("create", id, {...more, item: {output: {path: "/fixture/" + id, file}}});
const sh = (...more) => new java.lang.ProcessBuilder("/bin/sh", "-c", ...more);
const read = (id, file, more) => step("read", id, {...more, item: {input: {file}}});
"""


# An ordinary run with a script needs to know where the objects are, and its steps what they are.
TARGET = [f"--engine-override=storage.{name}={value}" for name, value in (
    ("driver.type", "s3"), ("net.node.addrs", "127.0.0.1"), ("net.node.port", "PORT"), ("auth.uid", "fixture"),
    ("auth.secret", integrity.SECRET), ("auth.version", "4"))]


@contextmanager
def fleet(work):
    """These hosts have the executable. To others each step beside another one has to send it once more."""
    with integrity.fleet(work) as workers:
        place = workers.stage.with_name("bin")
        place.mkdir()
        (place / "spt").symlink_to(Run.options.binary)
        yield workers


def script(work, source, *args, engine=True):
    path = work.with_name(f"{work.name}-{len(source)}.js")
    path.write_text(SOURCE + source)
    if not engine:
        return ["--scenario", str(path), *args]
    return ["engine", f"--run-scenario={path}", "--run-id=77", "--storage-driver-limit-concurrency=4",
            "--output-metrics-average-period=0", *args]


def rows(path):
    with path.open(newline="") as f:
        return [row[0] for row in csv.reader(f)]


@case
def steps_run_at_the_same_time(run, work):
    source = """
        const all = ["a", "b", "c"].map(id => create(id, {count: 41}).start());
        all.forEach(one => expect(one.await(), one));
        expect(all[0].await(0, SECONDS), true);
        create("d", {count: 5}).run();"""
    with integrity.fleet(work) as workers:
        for args in ([], workers.args):
            r = run(script(work, source, *args), mode="meet 3")
            assert r.code == 0 and r.count["PUT"] == 41 * 3 + 5 and [s.name for s in r.steps] == list("abcd"), r.output
            for name in "abcd":
                end = r.step(name)
                assert (end["accepted"], end["failed"], end["stop"]) == (5 if name == "d" else 41, 0, "Exhausted"), end
                ((op, done),) = r.succeeded("abcd".index(name))
                assert (op, done) == ("CREATE", end["accepted"])


@case
def each_step_has_connections_of_its_own(run, work):
    """One step ends while the others go on over the same device, and one begins after that."""
    source = """
        const one = create("one", {count: 60}).start(), two = create("two").start();
        one.await();
        const three = create("three", {count: 60}).start();
        three.await();
        two.stop();"""
    for args in (["--storage-net-interfaces=lo"], rdma_integrity.ENGINE, ["--storage-driver-type=s3-aws"]):
        rdma = args is rdma_integrity.ENGINE
        r = run(script(work, source, *args))
        assert r.code == 0 and r.count["token"] == (r.count["PUT"] if rdma else 0), r.output
        ends = {name: r.step(name) for name in ("one", "two", "three")}
        assert [end["stop"] for end in ends.values()] == ["Exhausted", "Script", "Exhausted"], ends
        for name, end in ends.items():
            stored = sum(path.split("/")[2] == name for path in r.objects)
            assert end["accepted"] == stored >= 60 and not end["failed"] + end["unresolved"], (name, stored, end)


@case
def everybody_sees_all_running_steps(run, work):
    source = 'create("a").start(); create("b").start().await();'
    with fleet(work) as workers:
        for args in ([], workers.args):
            port, seen = free_port(), []
            place = "fleet/json" if args else "json"

            def both(server):
                try:
                    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics/{place}", timeout=5) as answer:
                        seen[:] = json.load(answer)
                except OSError:
                    return False
                return {row["step_id"] for row in seen if row["operations"]["success_count"] > 9} == {"a", "b"}
            r = run(script(work, source, *args, f"--api-port={port}"), stop=both)
            assert r.code == 1 and "run cancelled" in r.output and len(seen) == 2, (r.output, seen)
            assert [r.step(name)["stop"] for name in "ab"] == ["Cancelled"] * 2, r.output
            assert "scenario is over" not in r.output, r.output


@case
def a_step_stops_when_the_script_says_so(run, work):
    source = """
        const list = spt.homeDir() + "/list.csv";
        const one = create("one", {file: list}).start();
        expect(one.await(700, MILLISECONDS), false);
        expect(one.await(1, SECONDS), true);
        read("two", list).run();
        const three = create("three", {load: {op: {limit: {rate: 0.01}}}}).start();
        expect(three.stop(), three);
        three.close();
        create("four", {time: "1s"}).start();
        java.lang.Thread.sleep(3000);"""
    with fleet(work) as workers:
        for args in ([], workers.args):
            r = run(script(work, source, *args))
            assert r.code == 0 and [s.name for s in r.steps] == ["four", "one", "three", "two"], r.output
            first, second = r.step("one"), r.step("two")
            listed = rows(r.work / "list.csv")
            assert first["stop"] == "Script" and first["accepted"] == len(listed) > 20 and not first["unresolved"], first
            assert second["accepted"] == len(listed) and sorted(listed) == sorted(
                path for path in r.objects if "/one/" in path), second
            assert "the scenario stopped this step before the end of its work" in r.says("one"), r.says("one")
            assert r.step("three")["accepted"] < 4 and r.step("three")["stop"] == "Script", r.step("three")
            assert r.step("four")["stop"] == "Deadline" and "the scenario" not in r.says("four"), r.step("four")
            assert "scenario is over" not in r.output and "rror" not in r.output, r.output


@case
def steps_end_with_their_script(run, work):
    source = 'create("a").start(); create("b").start(); create("c", {count: 3}).start(); java.lang.Thread.sleep(2000);'
    with fleet(work) as workers:
        for args in ([], workers.args):
            r = run(script(work, source, *args))
            warnings = [line for line in r.output.splitlines() if "did not wait for this step" in line]
            assert r.code == 0 and [line.split(":")[1] for line in warnings] == [" a", " b"], r.output
            assert [r.step(name)["stop"] for name in "abc"] == ["Script", "Script", "Exhausted"], r.output
            assert r.step("a")["accepted"] and r.count["PUT"] == sum(r.step(name)["accepted"] for name in "abc"), r.output


@case
def a_failure_ends_the_script(run, work):
    bad = lambda path: work.with_name(path)
    bad("gone.csv").write_text("fixture/gone,0,1024,0/0\n")
    gone = f'read("bad", "{bad("gone.csv")}")'
    late = 'create("late", {count: 5}).run();'
    with fleet(work) as workers:
        for source, text, ends in (
                (f'const a = create("a").start(); {gone}.start().await(); {late}', "FAILED", "a bad"),
                (f'const a = create("a").start(); {gone}.start(); java.lang.Thread.sleep(300);', "FAILED", "a bad"),
                ('create("a").start(); create("a").start(); ' + late, "a", "a"),
                ('const a = create("a", {count: 5}).start(); a.await(); a.run(); a.start();' + late, "this step object has already run", "a"),
                ('create("a").await()', "start() has to come before await()", ""),
                ('create("a").start(); create("b", {load: {op: {type: "none"}}}).start(); ' + late, "unsupported native load.op.type", "a"),
                ('create("a").start(); throw Error("enough")', "enough", "a")):
            for args in ([], workers.args):
                r = run(script(work, source, *args))
                # One engine and several ones have their own words for it.
                failed = "no successful operations" if args else "step failed (0 succeeded, 1 failed)"
                assert r.code == 1 and text.replace("FAILED", failed) in r.output, (source, r.output)
                assert [s.name for s in r.steps] == ends.split(), (source, r.output, r.steps)
                if ends.startswith("a") and "count" not in source.split(";")[0]:
                    assert r.step("a")["stop"] == "Script", (source, r.step("a"))


@case
def the_reason_of_a_failure_is_not_lost(run, work):
    """A program that ignores its end delays that of the run. The steps end before it, and no time limit hides the reason."""
    beats = work.with_name("beats.txt")
    source = f"""
        create("a", S3).start();
        sh("trap '' TERM; while sleep 0.05; do date +%s.%N >> {beats}; done").start();
        java.lang.Thread.sleep(2500);
        throw Error("user-assertion");"""
    r = run(script(work, source, "--auto-terminate-seconds=4", *TARGET, engine=False))
    assert r.code == 1 and "user-assertion" in r.output, r.output
    assert r.step("a")["stop"] == "Script" and r.step("a")["accepted"] == r.count["PUT"] > 20, r.step("a")
    late = float(beats.read_text().split()[-1]) - r.server.failures["last"]
    assert 1.5 < late < 3, f"the step ended {late} s before the program"


@case
def the_result_files_of_all_steps_are_kept(run, work):
    with fleet(work) as workers:
        for args in ([], workers.args):
            for place in ("log/a/operation.lifecycle.csv", "log/./a/custody.json", "log/b/../a/metrics.csv"):
                source = f"""
                    create("a").start();
                    create("b", {{file: "{place}", count: 5}}).start();
                    create("later", {{count: 5}}).run();"""
                r = run(script(work, source, *args))
                assert r.code == 1 and "item.output.file cannot be a result file of a step" in r.output, r.output
                assert [s.name for s in r.steps] == ["a", "b"] and r.step("a")["stop"] == "Script", r.output
                with (r.steps[0] / "operation.lifecycle.csv").open(newline="") as f:
                    assert len(list(csv.DictReader(f))) == (3 if args else 1), r.output
            # The evidence of a delete has names that other steps can use for their lists.
            for place, free in (("delete/delete.objects.csv", False), ("delete/items.csv", False),
                                ("delete/items.node-000.csv", False), ("delete/delete.complete.json", False),
                                ("delete/verify-input.complete.json", False), ("later/items.csv", True),
                                ("delete/delete.csv", True), ("delete/delete.csv", None)):
                objects = deletes.held(12)
                settings = deletes.config(deletes.inventory(work, objects), 1, threads=1)
                # A metadata step also writes a completion record beside its list.
                more = ", storage: {integrity: {mode: 'metadata'}}" if free is None else ""
                source = f"""
                    const all = DeleteLoad.config({json.dumps(settings)}).start();
                    create("later", {{file: "log/{place}", count: 6{more}}}).run();
                    all.await();"""
                slow = lambda op, *_: 0.16 if op == "DELETE" else None
                r = run(script(work, source, *args), objects=objects, storage=deletes.Storage, damage=slow)
                if free:
                    assert r.code == 0 and len(rows(r.work / "log" / place)) == 6, r.output
                    assert (r.work / "log/delete/delete.complete.json").exists(), r.output
                else:
                    # Workers are asked for only once it is known that the file does not exist.
                    told = "item.output.file cannot be a result file of a step", "cannot create fresh item output"
                    assert r.code == 1 and any(text in r.output for text in told), r.output
                    assert not r.count["PUT"], (place, r.count)
                    record = r.work / "log/delete/delete.complete.json"
                    assert not record.exists() or "later" not in record.read_text(), record.read_text()
            # A list with the name of one does not make another step a delete.
            source = """
                create("a", {file: "log/a/verify-input.csv", count: 6}).run();
                create("b", {file: "log/a/items.csv", count: 6}).run();"""
            r = run(script(work, source, *args))
            assert r.code == 0 and len(rows(r.work / "log/a/items.csv")) == 6, r.output
            # Nor does a record with such a name, or a setting that its loads change.
            source = """
                create("a", {file: "log/a/delete.csv", count: 6, storage: {integrity: {mode: "metadata"}}}).run();
                PipelineLoad
                    .config({load: {step: {id: "b"}, op: {delete: {standalone: true}}}, item: {data: {size: "1KB"}}})
                    .append({load: {op: {type: "create", delete: {standalone: false}, limit: {count: 6}}},
                             item: {output: {path: "/fixture/b", file: "log/b/items.csv"}}})
                    .run();"""
            r = run(script(work, source, *args))
            assert r.code == 0 and len(rows(r.work / "log/b/items.csv")) == 6, r.output
            assert (r.work / "log/a/delete.complete.json").exists(), r.output
    # A look at the directory has an end, whatever somebody has put there.
    source = """
        sh("mkdir -p log/lists && mkfifo log/lists/config.yaml").start().waitFor();
        create("a", {file: "log/lists/items.csv", count: 6}).run();
        sh("rm log/lists/config.yaml").start().waitFor();"""
    r = run(script(work, source))
    assert r.code == 0 and len(rows(r.work / "log/lists/items.csv")) == 6, r.output


@case
def the_time_limit_of_the_run_ends_all_steps(run, work):
    source = 'create("a", S3).start(); create("b", S3).start().await();'
    with fleet(work) as workers:
        # The second step needs some seconds to start its own workers.
        for more, limit in (([], 3), (workers.args, 10)):
            r = run(script(work, source, f"--auto-terminate-seconds={limit}", *TARGET, *more, engine=False))
            assert r.code == 0 and f"the run was stopped at the {limit} s deadline" in r.output, r.output
            assert [r.step(name)["stop"] for name in "ab"] == ["Cancelled"] * 2, r.output
            assert all(f"│ {name} " in r.output for name in "AB"), r.output


@case
def a_step_without_any_limit_goes_on_until_the_end(run, work):
    pipeline = """PipelineLoad.config({load: {step: {id: "a"}}, item: {data: {size: "1KB"}, output: {path: "/fixture"}}})
        .append({load: {op: {type: "create"}}}).append({load: {op: {type: "read"}}}).run();"""
    with fleet(work) as workers:
        for args in ([], workers.args):
            for source in ('create("a").run();', pipeline):
                r = run(script(work, source, *args), stop=lambda server: server.count["PUT"] > 200)
                end = r.step("a")
                assert r.code == 1 and "run cancelled" in r.output, r.output
                assert end["stop"] in ("Cancelled", "Mixed") and end["accepted"] > 200 and not end["unresolved"], end
            r = run(["write", "-t", "4", "-o", "1KB", "--auto-terminate-seconds=8", *args])
            assert r.code == 0 and r.custody()["accepted"] == r.count["PUT"] > 200, r.output


@case
def a_lost_worker_ends_only_its_own_step(run, work):
    source = 'const a = create("a", {time: "9s"}).start(); create("b", {time: "9s"}).start().await(); a.await();'
    with fleet(work) as workers:
        def both(server):
            with server.lock:
                return {path.split("/")[2] for path in server.objects} == {"a", "b"}

        def kill(_):
            found = cluster_recovery.workers(workers.server, Run.options.binary)
            assert len(found) == 6, found
            os.kill(found[-1], signal.SIGKILL)
        r = run(script(work, source, *workers.args), stop=both, act=kill)
        assert r.code == 1 and "incomplete worker evidence" in r.output, r.output
        lost = "a" if (r.steps[1] / "custody.json").exists() else "b"
        # The script ends when it hears of the failure, and then the other step does.
        end, stop = r.step("b" if lost == "a" else "a"), {"Script", "Deadline"}
        assert end["stop"] in stop and not end["unresolved"] + end["failed"], end
        assert end["accepted"] == sum(path.split("/")[2] != lost for path in r.objects) > 0, end


@case
def a_step_gets_new_workers_after_a_loss(run, work):
    source = """
        const a = create("a").start();
        java.lang.Thread.sleep(8000);
        create("b", {count: 9}).run();
        a.await();
        create("c", {count: 9}).run();"""
    with fleet(work) as workers:
        kill = lambda _: os.kill(cluster_recovery.workers(workers.server, Run.options.binary)[-1], signal.SIGKILL)
        r = run(script(work, source, *workers.args), stop=lambda server: server.count["PUT"] > 30, act=kill)
        assert r.code == 1 and "incomplete worker evidence" in r.output and "closed" not in r.output, r.output
        assert r.step("b")["accepted"] == 9 and not (r.work / "log" / "c").exists(), r.output


@case
def a_delete_can_stop_before_it_has_begun(run, work):
    """Nobody says where the objects are until it is too late."""
    objects = held(50)
    path = inventory(work, objects)
    with integrity.fleet(work) as workers:
        for args in ([], workers.args):
            for more in ({}, deletes.AFTER | {"verificationTimeoutMillis": 30000}):
                source = f"""
                    const one = DeleteLoad.config({json.dumps(deletes.config(path, 1, threads=3, **more))}).start();
                    expect(one.await(100, MILLISECONDS), false);"""
                held_since = []

                def answer(_, n):
                    # The checks of the bucket come first.
                    if n >= (3 if args else 1):
                        held_since.append(time.monotonic())
                        time.sleep(max(0, held_since[0] + 4 - time.monotonic()))
                    return ["127.0.0.1"]
                with endpoints.names(answer) as (server, asked):
                    r = run(script(work, source, *args, server, endpoints.LOOKS, endpoints.STORE), objects=objects,
                            storage=deletes.Storage)
                assert r.code == 0 and "rror" not in r.output, (r.output, len(asked))
                assert r.step("delete")["stop"] == "Script" and not r.step("delete")["accepted"], r.step("delete")
                assert r.objects == objects and not r.count["DELETE"] and r.seconds < 20, (r.count, r.seconds)
                assert "stopped it before its first request" in r.says("delete"), r.says("delete")


@case
def a_delete_without_its_objects_does_not_start(run, work):
    objects = held(50)
    path = inventory(work, objects)
    source = f"""
        DeleteLoad.config({json.dumps(deletes.config(path, 1, threads=3, **deletes.BEFORE))}).start();
        throw Error("it has started");"""
    objects.popitem()
    with integrity.fleet(work) as workers:
        for args in ([], workers.args):
            r = run(script(work, source, *args), objects=objects, storage=deletes.Storage)
            assert r.code == 1 and "it has started" not in r.output and not r.count["DELETE"], r.output


@case
def a_delete_and_a_selection_can_stop(run, work):
    objects = held(3000)
    path = inventory(work, objects)
    remove = deletes.config(path, 1, threads=2)
    source = f"""
        const one = DeleteLoad.config({json.dumps(remove)}).start();
        expect(one.await(500, MILLISECONDS), false);"""
    r = run(script(work, source), objects=objects, damage=lambda op, *_: "slow" if op == "DELETE" else None,
            storage=deletes.Storage)
    assert r.code == 0 and 2000 < len(r.objects) < 3000, r.output
    end = r.step("delete")
    assert end["stop"] == "Script" and end["accepted"] == 3000 - len(r.objects), end
    # Half of a selection would pass for all of it.
    source = """
        ListLoad.config({load: {step: {id: "list"}, op: {list: {max_keys: 10}}}, item: {type: "path", input: {path: "/fixture"}, output: {file: "selection.csv"}},
                         storage: {integrity: {mode: "metadata"}}}).start().stop();"""

    def page(number, query, text):
        time.sleep(1)
        return text
    r = run(script(work, source), objects=named(f"{i:03}" for i in range(50)), mode=page, storage=listing.Storage)
    assert r.code == 1 and "stopped" in r.output and not (r.work / "selection.csv").exists(), (r.code, r.output, r.count)


@case
def programs_run_beside_the_steps(run, work):
    marker = work.with_name("programs.txt")
    source = f"""
        const lines = from => {{
            const all = [], reader = new java.io.BufferedReader(new java.io.InputStreamReader(from));
            for (let line = reader.readLine(); line !== null; line = reader.readLine()) all.push(line);
            return all.join("|");
        }};
        const a = create("a").start();
        const one = sh("echo $GREETING; echo second; echo bad >&2; exit 3").start();
        expect(one.waitFor(), 3);
        expect(lines(one.getInputStream()), "hello|second");
        expect(lines(one.getErrorStream()), "bad");
        // Longer than a script may compute without a pause.
        expect(sh("sleep 6").start().waitFor(), 0);
        const first = sh("sleep 1; echo 1").start(), last = sh("echo 2").start();
        expect(last.waitFor() + first.waitFor(), 0);
        expect(lines(first.getInputStream()) + lines(last.getInputStream()), "12");
        expect(sh("echo shown; echo key $S3_SECRET_KEY").inheritIO().start().waitFor(), 0);
        sh("pwd > {marker}").directory(new java.io.File(spt.homeDir())).start().waitFor();
        const left = sh("echo $$ >> {marker}; sleep 600; echo never >> {marker}").start();
        expect(left.waitFor(300, MILLISECONDS), false);
        expect(left.isAlive(), true);
        a.stop();"""
    with fleet(work) as workers:
        for args in ([], workers.args):
            r = run(script(work, source, *args), env={"GREETING": "hello"})
            assert r.code == 0 and "shown\nkey ***\n" in r.output, r.output
            where, pid = marker.read_text().split()
            assert where == str(r.work), (where, r.work)
            assert not [line for line in integrity.Path("/proc").glob(pid)], "a program goes on without its scenario"
            assert r.step("a")["accepted"] > 100 and r.seconds < 30, r.output


@case
def many_programs_end_at_once(run, work):
    """What they leave in the background holds their output open."""
    marker = work.with_name("many.txt")
    source = f"""
        for (let i = 0; i < 27; i++) sh("sleep 600 & echo $! >> {marker}").inheritIO().start().waitFor(1, SECONDS);
        const ended = Array.from({{length: 5}}, () => sh("exit 3").start());
        java.lang.Thread.sleep(500);
        // The first lets SPT look for the ones that are over.
        sh("true").start().waitFor();
        const look = sh("cat /proc/[0-9]*/stat 2> /dev/null | grep -c \\") Z $PPID \\"").start();
        look.waitFor();
        expect(new java.io.BufferedReader(new java.io.InputStreamReader(look.getInputStream())).readLine(), "0");
        ended.forEach(one => expect(one.waitFor(), 3));"""
    r = run(script(work, source))
    assert r.code == 0 and r.seconds < 20, (r.seconds, r.output)
    left = marker.read_text().split()
    assert len(left) == 27 and not [pid for pid in left if integrity.Path(f"/proc/{pid}").exists()], left


@case
def a_program_can_write_to_a_pipe(run, work):
    pipe = work.with_name("pipe")
    os.mkfifo(pipe)
    source = f"""
        create("a", {{count: 5}}).run();
        const program = sh("echo one; echo two").redirectOutput(new java.io.File("{pipe}")).start();
        expect(program.waitFor(), 0);"""
    heard = []

    def listen():
        time.sleep(2)
        heard.append(pipe.read_text())
    reader = threading.Thread(target=listen)
    reader.start()
    r = run(script(work, source))
    reader.join()
    assert r.code == 0 and heard == ["one\ntwo\n"], (heard, r.output)

    def later(process):
        time.sleep(1)
        process.send_signal(signal.SIGINT)
    # Nobody reads, and Ctrl-C still works.
    r = run(script(work, source), stop=lambda server: server.count["PUT"] == 5, act=later)
    assert r.code == 1 and r.seconds < 10 and "cancelled" in r.output, (r.seconds, r.output)


@case
def other_targets_of_a_program_do_not_wait(run, work):
    path = work.with_name("socket")
    with socket.socket(socket.AF_UNIX) as listener:
        listener.bind(os.path.relpath(path))
        source = f"""
            let caught = 0;
            for (const target of ["{path}", "/dev/tty", "{path}/none"]) {{
                try {{
                    sh("echo one").redirectOutput(new java.io.File(target)).start();
                }} catch (e) {{
                    caught += 1;
                }}
            }}
            expect(caught, 3);
            create("a", {{count: 5}}).run();"""
        r = run(script(work, source))
    assert r.code == 0 and r.seconds < 10 and r.count["PUT"] == 5, (r.seconds, r.output)


@case
def steps_end_before_somebody_reads_why(run, work):
    """Nobody reads the output of SPT before the program has ended."""
    ended = work.with_name("ended.txt")
    source = f"""
        print("x".repeat(100000));
        for (let i = 0; i < 8; i++) create(`a${{i}}`).start();
        sh("trap 'date +%s.%N > {ended}; exit' TERM; while :; do sleep 0.01; done").start();
        java.lang.Thread.sleep(1000);"""
    r = run(script(work, source), stop=lambda server: ended.exists() and ended.read_text(), act=lambda process: None)
    late = r.server.failures["last"] - float(ended.read_text())
    assert r.code == 0 and late < 0.05, f"steps went on for {late} s after the program"


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
