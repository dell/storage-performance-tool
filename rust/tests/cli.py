"""Options of spt run about the run itself, by the unmodified binary.

A loopback S3 server counts the requests.
"""

import contextlib
import json
import os
import re
import socket
import subprocess
import threading
import time
import urllib.request
from collections import Counter

import integrity
import mixed
from integrity import SECRET, fleet, free_port

CASES = {}
TITLE = "# Trace of SPT v6, with times in UTC"
LINE = re.compile(r"\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\] (.*)")


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


class Spt:
    """One process in a directory of its own, and what it printed."""

    def __init__(self, options, work, args, env=(), shell=False, before=None):
        self.work = work
        if before:
            before(work)
        command = args if shell else [options.binary, *args]
        self.process = subprocess.Popen(
            command, cwd=work, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, shell=shell,
            env={"HOME": str(work), "PATH": f"{os.path.dirname(options.binary)}:{os.defpath}", "S3_ACCESS_KEY": "fixture",
                 "S3_SECRET_KEY": SECRET, **dict(env)})

    def end(self, code=0):
        try:
            self.output = self.process.communicate(timeout=60)[0].decode()
        finally:
            self.process.kill()
        assert self.process.returncode == code and SECRET not in self.output, (self.process.returncode, self.output)
        return self


@contextlib.contextmanager
def storage(objects=(), handler=integrity.Storage):
    with integrity.Server(dict(objects), "", False, None, handler) as server:
        thread = threading.Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()
    assert server.failure is None, server.failure


@case
def a_generated_scenario_has_the_steps_of_the_run(run, work):
    with fleet(work, 2) as workers:
        for args, handler, counts in (
            (["write", "-n", "20", "--cleanup"], integrity.Storage, {"PUT": 20, "DELETE": 20}),
            (["read", "-n", "30", "--seed-objects=10", "--read-phase-pause-seconds=1", "--cleanup"], integrity.Storage,
             {"PUT": 10, "GET": 30, "DELETE": 10}),
            (["write", "-n", "20", *workers.args], integrity.Storage, {"PUT": 20}),
            (["mixed", "-d", "1s", "--seed-objects=5", "--label=it's"], mixed.Storage, None),
        ):
            with storage(handler=handler) as server:
                target = ["-b", "fixture", "-e", f"http://127.0.0.1:{server.server_port}"]
                r = run(["run", *args, "-o", "1KB", "-t", "2", *target, "--generate-only"]).end()
                (path,) = r.work.iterdir()
                text = path.read_text()
                # Nothing of it has run.
                assert not server.log and SECRET not in text, server.log
                assert r.output.endswith(f"Generated scenario file: {path.name}\n{text}"), r.output
                names = re.findall(r'^      "id": "(.+)"', text, re.M)
                assert len(names) == text.count(".run();") > 0, text
                (command,) = re.findall(r"^// (spt engine .*)$", text, re.M)
                distributed = set(workers.args) <= set(args)
                assert all((option in command) == distributed for option in workers.args), command
                again = run(command, directory=r.work, shell=True).end()
                assert counts is None or server.count == counts, (server.count, again.output)
                (results,) = (r.work / "results").iterdir()
                assert sorted(path.name for path in (results / "log").iterdir()) == sorted(names), names
                # Each worker has done its part.
                for name in names:
                    nodes = list((results / "log" / name).glob("operation.lifecycle.node-*.csv"))
                    assert len(nodes) == (2 if distributed else 1), nodes
                # Another run needs another directory, also for the lists of its steps.
                assert "use a fresh step id" in run(command, directory=r.work, shell=True).end(1).output
                (directory,) = re.findall(r"--log-dir=(\S+)", text)
                assert r.work / directory == results and text.count(directory) == 1, text
                run(command.replace(directory, "again"), directory=r.work, shell=True).end()
                assert counts is None or server.count == {k: 2 * n for k, n in counts.items()}, server.count


@case
def a_scenario_repeats_the_same_operations(run, work):
    """The objects have the name of the results directory, and other objects that of the next one."""
    with storage({"/fixture/again/" + name: b"x" for name in ("a", "b")}) as server:
        target = ["-b", "fixture", "-e", f"http://127.0.0.1:{server.server_port}"]
        r = run(["run", "write", "-n", "3", "-o", "1KB", "--cleanup", "--log-dir=first", "--engine-override=item.naming.prefix=first/",
                 "--engine-override=item.naming.type=serial", *target, "--generate-only"]).end()
        (path,) = r.work.glob("*.js")
        command = re.search(r"^// (spt engine .*)$", path.read_text(), re.M)[1]
        for directory in ("first", "again"):
            run(command.replace("--log-dir=first", f"--log-dir={directory}"), directory=r.work, shell=True).end()
            assert (r.work / directory / "log").is_dir()
        names = [name for name, *_ in server.log]
        assert server.count == {"PUT": 6, "DELETE": 6} and sorted(server.objects) == ["/fixture/again/a", "/fixture/again/b"], names


@case
def a_read_chooses_its_objects_as_told(run, work):
    for more, reads, each in ([], 60, {6}), (["--random-objects"], 60, None), (["--engine-override=load.op.recycle.mode=false"], 10, {1}):
        seen = Counter()

        class Counts(integrity.Storage):
            def do_GET(self):
                with self.server.lock:
                    seen[self.path] += 1
                super().do_GET()
        with storage(handler=Counts) as server:
            run(["run", "read", "-n", "60", "-t", "1", "--seed-objects=10", "-o", "1KB", "--read-phase-pause-seconds=1", "--cleanup",
                 "-b", "fixture", "-e", f"http://127.0.0.1:{server.server_port}", *more]).end()
            assert server.count == {"PUT": 10, "GET": reads, "DELETE": 10}, (more, server.count)
        # Every object as often as the others, unless each read takes any of them.
        assert set(seen.values()) == each if each else len(set(seen.values())) > 1, (more, seen)


@case
def a_list_of_the_user_stays_where_it_is(run, work):
    """Another results directory can have another list with the same name."""
    def lists(directory):
        for name, key in (("first", "mine"), ("again", "other")):
            (directory / name).mkdir()
            (directory / name / "items.csv").write_text(f"/fixture/{key},0,1,0/0\n")
    kinds = (["read", "-n", "4", "--items-file=first/items.csv", "--read-phase-pause-seconds=1", "--cleanup"],
             ["mixed", "-d", "1s", "--delete-items-file=first/items.csv", "--read-items-file=first/items.csv", "--stat-distrib=0",
              "--get-distrib=0", "--put-distrib=50", "--delete-distrib=50"])
    for kind in kinds:
        objects = {f"/fixture/{key}": [("", b"x", {})] for key in ("mine", "other")}
        with storage(objects, handler=mixed.Storage) as server:
            target = ["-b", "fixture", "-e", f"http://127.0.0.1:{server.server_port}"]
            r = run(["run", *kind, "-o", "1KB", "--log-dir=first", *target, "--generate-only"], before=lists).end()
            (path,) = r.work.glob("*.js")
            command = re.search(r"^// (spt engine .*)$", path.read_text(), re.M)[1]
            # Also if it runs in a directory where the same words name another one.
            (r.work / "beside/first").mkdir(parents=True)
            (r.work / "again/items.csv").rename(r.work / "beside/first/items.csv")
            command = command.replace("--log-dir=first", "--log-dir=../again").replace("--run-scenario=", "--run-scenario=../")
            run(command, directory=r.work / "beside", shell=True).end()
            assert (r.work / "again/log").is_dir() and "/fixture/other" in server.objects, server.log
            assert "/fixture/mine" not in server.objects, server.log


@case
def the_scenario_of_a_run_can_be_kept(run, work):
    r = run(["run", "mock", "-n", "50", "--keep-scenario", "--headless"]).end()
    (path,) = r.work.glob("*.js")
    assert f"Generated scenario file: {path.name}\n" in r.output and "CreateLoad" not in r.output, r.output
    (results,) = (r.work / "results").iterdir()
    assert (results / "index.json").exists() and "50" in path.read_text()
    assert "see spt run --help" in run(["run", "mock", "-n", "0x", "--generate-only"]).end(2).output
    r = run(["run", "write", "-e", "http://127.0.0.1:1", "-b", "a", "--engine-override=load.op.limit.count=x", "--generate-only"])
    assert not r.end(2).output.startswith("Generated") and not list(r.work.iterdir()), r.output
    target = ["-e", "http://127.0.0.1:1", "-b", "a", "--generate-only"]
    # Some settings have another name that says nothing about a credential.
    r = run(["run", "write", "-n", "1", *target, f"--engine-override=atmos-subtenant={SECRET}"]).end()
    (path,) = r.work.iterdir()
    assert "atmos" not in path.read_text() and SECRET not in path.read_text()
    (r.work / "items.csv").write_text("/a/b,0,1,0/0\n")
    for workload in ("read-verify", "delete"):
        again = run(["run", workload, "--items-file=items.csv", *target], directory=r.work).end(2)
        assert "only spt run can check such a list" in again.output, again.output


@case
def a_trace_has_everything_that_was_printed(run, work):
    mock = ["run", "mock", "-d", "2s", "--headless", "--force", "--trace-file=new/trace.txt"]
    r = run(["--debug", *mock]).end()
    title, *lines = (r.work / "new/trace.txt").read_text().splitlines()
    assert title == TITLE, title
    told = [LINE.fullmatch(line)[1] for line in lines]
    assert sorted(told) == sorted(r.output.splitlines()), (told, r.output)
    assert r.output.startswith("Warning: ignoring --debug, which SPT v6 has no use for\nWarning: ignoring --force"), r.output
    assert sum("op/s" in line or "ops/s" in line for line in told) >= 2 and "Run Totals" in told, told
    again = run([*mock, "--trace-append"], directory=r.work).end()
    title, *both = (r.work / "new/trace.txt").read_text().splitlines()
    assert title == TITLE and both[:len(lines)] == lines and len(both) == len(lines) + len(again.output.splitlines()), both
    run(mock, directory=r.work).end()
    assert len((r.work / "new/trace.txt").read_text().splitlines()) < len(both)
    (r.work / "a.js").write_text("print('told by the script');\nCreateLoad.config({load: {op: {limit: {count: 5}}}}).run();\n")
    script = ["run", "--scenario", "a.js", "--headless"]
    again = run([*script, "--trace-file=script.txt"], directory=r.work).end()
    told = [LINE.fullmatch(line)[1] for line in (r.work / "script.txt").read_text().splitlines()[1:]]
    assert "[scenario] told by the script" in told and sorted(told) == sorted(again.output.splitlines()), told


@case
def a_trace_replaces_nothing_but_a_trace(run, work):
    script = "CreateLoad.config({load: {op: {limit: {count: 5}}}}).run();\n"
    args = ["run", "--scenario", "a.js", "--headless"]
    def files(directory):
        (directory / "a.js").write_text(script)
        (directory / "link").symlink_to("a.js")
        os.link(directory / "a.js", directory / "hard")
        os.mkfifo(directory / "pipe")
        (directory / "old").write_text("# Trace file: old\n# Generated: 2026-01-01 00:00:00\n# Command: spt\n#\n")
        (directory / "hosts").write_text("Multi-Host Headless Mode Trace - 2 hosts\nStarted: 2026-01-01 00:00:00\nRuntime: linux amd64\n")
        (directory / "screen").write_text("# TUI trace file: screen\n# Generated: 2026-01-01 00:00:00\n# Command: spt\n")
        (directory / "settings.yaml").write_text("# Trace file: logs/client.log\ntrace: logs/client.log\n")
        (directory / "viewer.yaml").write_text("# TUI trace file: a\n# Generated: 2026-01-01 00:00:00\ntrace: a\n")
        (directory / "backup.log").write_text("[2026-12-31 21:14:53.042] [backup] disk error\n")
        (directory / "almost").write_text(TITLE + " and more\n")
        (directory / "empty").touch(0o200)
    r = run(args, before=files).end()
    for name in ("a.js", "link", "hard", "backup.log", "almost", "settings.yaml", "viewer.yaml"):
        for more in ([], ["--trace-append"]):
            again = run([*args, f"--trace-file={name}", *more], directory=r.work).end(1)
            assert again.output == f"spt: cannot open the trace file {name}: it exists and is no trace, so choose another name\n", again.output
    assert (r.work / "a.js").read_text() == script and "disk error" in (r.work / "backup.log").read_text()
    again = run([*args, "--trace-file=pipe"], directory=r.work).end(1)
    assert "cannot open the trace file pipe: No such device" in again.output, again.output
    # Those of v5 are traces too.
    for name in ("old", "hosts", "screen", "empty", "empty"):
        run([*args, f"--trace-file={name}"], directory=r.work).end()
        (r.work / name).chmod(0o600)
        title, *lines = (r.work / name).read_text().splitlines()
        assert title == TITLE and lines and all(map(LINE.fullmatch, lines)), (title, lines)
    again = run([*args, "--trace-file=/dev/full"], directory=r.work).end()
    assert again.output.count("Warning: the trace file ends here: No space left") == 1, again.output
    # Somebody has opened a pipe, and reads nothing.
    with open(os.open(r.work / "pipe", os.O_RDWR | os.O_NONBLOCK), "wb", buffering=0) as pipe:
        while pipe.write(b"x" * 4096):
            pass
        again = run([*args, "--trace-file=pipe"], directory=r.work).end()
        assert (r.work / "results").is_dir() and "Run completed" in again.output, again.output
        assert again.output.count("Warning: the trace file ends here: ") == 1, again.output


@case
def a_wrong_value_hides_no_option(run, work):
    for args, text in (
        (["--log-file", "--generate-only"], "invalid or missing value for --log-file"),
        (["--log-level"], "invalid or missing value for --log-level"),
        (["--log-level=wibble"], "invalid or missing value for --log-level"),
        (["--log-file", ""], "invalid or missing value for --log-file"),
        (["--debug=maybe"], "invalid or missing value for --debug"),
        (["--minimal=maybe"], "invalid or missing value for --minimal, see spt run --help"),
        (["--force=maybe"], "invalid or missing value for --force, see spt run --help"),
    ):
        r = run(["run", "mock", "-n", "5", *args]).end(2)
        assert r.output == f"spt: {text}\n" and not list(r.work.iterdir()), r.output
    r = run(["run", "mock", "-n", "5", "--minimal=F", "--headless=1", "--attach-existing=0", "--skip-image-pull=false"]).end()
    assert r.output.startswith("Warning: ignoring --skip-image-pull, --attach-existing, which"), r.output
    for port in ("9999", ""):
        r = run(["verify", f"--api-port={port}", "--test-hosts=127.0.0.1"]).end()
        assert "Warning: ignoring --api-port, as workers need no port\n" in r.output, r.output
    assert "invalid --api-port" in run(["verify", "--api-port=x", "--test-hosts=127.0.0.1"]).end(2).output


@case
def a_run_serves_its_measurements(run, work):
    with fleet(work, 2) as workers:
        for more in ([], workers.args):
            free = free_port()
            r = run(["run", "mock", "-d", "6s" if more else "3s", "--headless", f"--api-port={free}", "--label=seen", *more])
            until = time.monotonic() + 20
            rows = []
            while not rows:
                assert time.monotonic() < until and r.process.poll() is None, r.end().output
                time.sleep(0.05)
                with contextlib.suppress(OSError, ValueError):
                    with urllib.request.urlopen(f"http://127.0.0.1:{free}/metrics/json", timeout=5) as answer:
                        rows = json.load(answer)
                rows = [row for row in (rows if isinstance(rows, list) else [rows]) if row.get("step_id", "").startswith("seen")]
            assert rows[0]["scope"] == "node", rows
            status = run(["status", f"--api-port={free}"]).end().output
            assert "RUNNING" in status, status
            r.end()
            # A second run cannot have the same port.
            with socket.create_server(("127.0.0.1", free)):
                r = run(["run", "mock", "-n", "5", f"--api-port={free}", *more]).end(1)
                assert "in use" in r.output, r.output


@case
def a_run_goes_on_between_its_phases(run, work):
    free = free_port()
    with storage() as server:
        r = run(["run", "read", "-n", "30", "--seed-objects=10", "--read-phase-pause-seconds=3", "-b", "fixture", "--headless",
                 "-e", f"http://127.0.0.1:{server.server_port}", f"--api-port={free}"])
        seen = []
        while r.process.poll() is None:
            with contextlib.suppress(OSError, ValueError):
                with urllib.request.urlopen(f"http://127.0.0.1:{free}/status", timeout=5) as answer:
                    seen.append(json.load(answer)["state"])
            time.sleep(0.05)
        r.end()
    assert len(seen) > 20 and set(seen) == {"RUNNING"}, seen


@case
def options_of_containers_change_nothing(run, work):
    more = ["--rmi-port-start=40000", "--rmi-port-count", "9", "--shutdown-linger=3", "--auto-results-debug", "--force=true"]
    with storage() as server:
        target = ["-b", "fixture", "-e", f"http://127.0.0.1:{server.server_port}"]
        r = run(["--log-level", "debug", "run", "write", "-n", "3", *target, *more, "--headless=true", "--verbose=true"]).end()
        assert server.count == {"PUT": 3} and "--rmi-port-count, --shutdown-linger" in r.output, r.output
    for option in (["--spt-image=x"], ["--skip-image-pull"], ["--network-mode", "host"]):
        for command in (["run", "mock"], ["replay", "--from=http://127.0.0.1:1/"], ["verify"]):
            r = run([*command, *option]).end(2)
            assert r.output == "spt: SPT v6 runs natively. Remove --spt-image, --skip-image-pull and --network-mode\n", r.output
    assert "ignoring --force-cleanup, which" in run(["verify", "--force-cleanup", "--test-hosts=127.0.0.1"]).end().output


if __name__ == "__main__":
    integrity.main(CASES, launch=Spt)
