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

import integrity
import mixed
from integrity import SECRET, fleet

CASES = {}
LINE = re.compile(r"\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\] (.*)")


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


class Spt:
    """One process in a directory of its own, and what it printed."""

    def __init__(self, options, work, args, env=(), shell=False):
        self.work = work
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


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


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
                again = run(command, directory=r.work, shell=True).end()
                assert counts is None or server.count == counts, (server.count, again.output)
                (results,) = (r.work / "results").iterdir()
                assert sorted(path.name for path in (results / "log").iterdir()) == sorted(names), names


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


@case
def a_trace_has_everything_that_was_printed(run, work):
    mock = ["run", "mock", "-d", "2s", "--headless", "--force", "--trace-file=trace.txt"]
    r = run(["--debug", *mock]).end()
    lines = (r.work / "trace.txt").read_text().splitlines()
    told = [LINE.fullmatch(line)[1] for line in lines]
    assert sorted(told) == sorted(r.output.splitlines()[1:]), (told, r.output)
    assert r.output.startswith("Warning: ignoring --debug, which SPT v6 has no use for\nWarning: ignoring --force"), r.output
    assert sum("op/s" in line or "ops/s" in line for line in told) >= 2 and "Run Totals" in told, told
    again = run([*mock, "--trace-append"], directory=r.work).end()
    both = (r.work / "trace.txt").read_text().splitlines()
    assert both[:len(lines)] == lines and len(both) == len(lines) + len(again.output.splitlines()), both
    run(mock, directory=r.work).end()
    assert len((r.work / "trace.txt").read_text().splitlines()) < len(both)
    r = run(["run", "mock", "-n", "5", "--trace-file=none/trace.txt"])
    assert r.end(1).output.startswith("spt: cannot open the trace file none/trace.txt: No such file"), r.output
    assert not list(r.work.iterdir())


@case
def a_run_serves_its_measurements(run, work):
    with fleet(work, 2) as workers:
        for more in ([], workers.args):
            free = port()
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
