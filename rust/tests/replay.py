"""Archived runs that run again, by the unmodified binary.

One loopback server has the archive and another one is the storage of today.
Cases with workers start a private loopback sshd and need its client.
"""

import contextlib
import fcntl
import json
import os
import pty
import re
import subprocess
import termios
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import integrity
import results
from integrity import SECRET, fleet
from rdma_integrity import prepare
from results import Run, spt, write

CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


LAUNCH = """#!/bin/bash
export MONGOOSE_DIR=/opt/mongoose
export DATA_NODE=192.0.2.10 DATA_NODE_2=192.0.2.11
export CLIENT=archived-client BUCKET=archived
export USER_ID=someone KEY=archived-secret
java -jar mongoose.jar --storage-net-node-addrs=$DATA_NODE,$DATA_NODE_2 \\
  --storage-auth-uid=$USER_ID --storage-auth-secret=$KEY --item-output-path=$BUCKET --run-scenario=scenario
"""


class Files(BaseHTTPRequestHandler):
    """A folder as web servers show it. A file can also be a status or a place to look."""

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.seen.append((self.path, {name.lower(): value for name, value in self.headers.items()}))
        name = self.path.removeprefix("/runs/42/")
        found = self.server.files.get(name, 404)
        if name == "":
            links = "".join(f'<a href="{name}">{name}</a>\n' for name in self.server.files)
            found = f'<html><a href="../">../</a>\n{links}</html>'
        status, headers, body = 200, {}, b""
        if isinstance(found, int):
            status = found
        elif found.startswith("-> "):
            status, headers = 302, {"Location": found[3:]}
        else:
            body = found.encode()
        self.send_response(status)
        for header in headers.items():
            self.send_header(*header)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        with contextlib.suppress(ConnectionError):
            self.wfile.write(body)


@contextlib.contextmanager
def archive(name, scenario, launch=LAUNCH, **more):
    """The archive of a run of this scenario, and its URL."""
    scenario = scenario if isinstance(scenario, str) else json.dumps(scenario)
    with ThreadingHTTPServer(("127.0.0.1", 0), Files) as server:
        server.files = {"run.sh": launch.replace("=scenario", f"=old/{name}"), name: scenario, **more}
        server.seen = []
        server.url = f"http://127.0.0.1:{server.server_port}/runs/42"
        threading.Thread(target=server.serve_forever, args=(0.05,)).start()
        try:
            yield server
        finally:
            server.shutdown()


def load(name, op, count=None, seconds=None, file=None, size="10KB", threads=2):
    limit = {"count": count} if count else {"time": seconds}
    config = {
        "test": {"step": {"id": name, "limit": limit}},
        "load": {"op": {"type": op}},
        "storage": {"driver": {"limit": {"concurrency": threads}}},
    }
    if op == "create":
        config["item"] = {"data": {"size": size}}
    if file:
        config.setdefault("item", {})["input"] = {"file": "${MONGOOSE_DIR}/" + file}
    return {"type": "load", "config": config}


def command(line):
    return {"type": "command", "value": line, "blocking": True}


def steps(*steps):
    return {"steps": list(steps)}


def replay(source, *args):
    return ["replay", "--from", source.url, "--label=again", *args]


def clean(*texts):
    """Nobody sees more of the archive than what the replay needs."""
    for text in texts:
        for old in ("archived-secret", "192.0.2", "archived-client", SECRET):
            assert old not in text, (old, text)


@case
def an_archived_run_runs_again(run, work):
    scenario = steps(
        load("W10KB", "create", count=40),
        command("sed '/^never/d' ${MONGOOSE_DIR}/log/W10KB/items.csv > ${MONGOOSE_DIR}/log/some.csv"),
        command("cp ${MONGOOSE_DIR}/log/some.csv a; cat a a >> ${MONGOOSE_DIR}/log/some.csv; rm a"),
        command("sleep 1"),
        load("R10KB", "read", count=90, file="log/some.csv"),
        load("D10KB", "delete", count=40, file="log/W10KB/items.csv"),
    )
    with archive("old.json", scenario) as source:
        r = run(replay(source, "-b", "fixture"), storage=integrity.Storage)
        assert [path for path, _ in source.seen] == ["/runs/42/", "/runs/42/run.sh", "/runs/42/old.json"]
        assert all(headers["user-agent"].startswith("spt/") for _, headers in source.seen), source.seen
    assert r.code == 0 and r.sent() == {"PUT": 40, "GET": 90, "DELETE": 40} and not r.objects, r.output
    ids = [step.name for step in r.steps]
    kinds = ["create", "read", "delete"]
    assert len(ids) == 3 and all(
        re.fullmatch(rf"again-{i + 1:03}-\d{{8}}\.\d{{6}}\.\d{{3}}-{kind}", name)
        for i, (name, kind) in enumerate(zip(ids, kinds))), ids
    shown = r.output
    for text in (f"  Folder: {source.url}/\n", "  Run script: run.sh\n  Scenario: old.json\n  Format: JSON\n",
                 "  Endpoints: 1 configured locally\n  Archived storage nodes: 2\n", "  Bucket: fixture\n",
                 f"  W10KB -> {ids[0]}  create  size=10KB  concurrency=2  count=40\n",
                 "\nCommand operations\n", "\nWarnings\n", "\nGenerated files\n", "  Defaults: in memory only\n",
                 f"  Metadata: {r.work}/replay-metadata.json\n", "Launching replay against 1 configured endpoint(s)...\n"):
        assert text in shown, (text, shown)
    assert shown.index("Generated files") < shown.index("Launching replay")
    params, index, metadata = r.params(), r.json("index.json"), r.json("replay-metadata.json")
    assert params["workloadType"] == "replay" and params["expectedStepIds"] == ids, params
    assert params["scenarioStoredPath"] == str(r.work / "replay-scenario.js"), params
    asked = params["scenarioParams"]
    assert (asked["Bucket"], asked["Threads"]) == ("fixture", 2), asked
    assert [step["stepId"] for step in index["steps"]] == ids, index
    assert {f["name"] for f in index["runFiles"]} == {
        *integrity.DESCRIPTION, "replay-metadata.json", "replay-scenario.js"}, index
    assert metadata["runId"] == asked["RunID"] and metadata["effectiveBucket"] == "fixture", metadata
    assert [step["stepId"] for step in metadata["steps"]] == ids, metadata
    assert r.value("Workload") == "Replay" and r.value("Threads") == "2", r.text()
    rows = r.rows("Object Size")
    assert [row["Success"] for row in rows.values()] == ["40", "90", "40 logical API requests"], rows
    clean(shown, *(path.read_text() for path in r.work.rglob("*") if path.is_file()))


@case
def a_scenario_in_javascript_runs_again(run, work):
    scenario = """
        var dir = MONGOOSE_DIR + "/log/";
        function sh(line) { return new java.lang.ProcessBuilder("sh", "-c", line).inheritIO().start().waitFor(); }
        Load.config({"load": {"step": {"id": "W", "limit": {"time": "60"}}, "op": {"limit": {"count": 12}}},
                     "item": {"data": {"size": "1KB"}, "output": {"file": dir + "W.csv"}},
                     "storage": {"driver": {"limit": {"concurrency": 3}}}}).run();
        sh("sleep 1");
        for (var n = 1; n <= 2; n++) {
            ReadLoad.config({"load": {"step": {"id": "R" + n}, "op": {"limit": {"count": 12}}},
                             "item": {"input": {"file": dir + "W.csv"}},
                             "storage": {"driver": {"limit": {"concurrency": 3 * n}}}}).run();
        }
    """
    with archive("old.js", scenario) as source:
        # Without one of the user, the bucket has the name of the old one.
        r = run(replay(source), storage=integrity.Storage)
    assert r.code == 0 and r.sent() == {"PUT": 12, "GET": 24}, r.output
    assert all(path.startswith("/archived/") for path in r.objects), r.objects
    assert [step.name.rsplit("-", 1)[1] for step in r.steps] == ["create", "read", "read"], r.steps
    assert r.value("Bucket") == "archived" and "R2 -> again-003" in r.output, r.output


@case
def a_preview_contacts_no_storage(run, work):
    r = run(write(1))
    home = r.work / "home"
    home.mkdir()
    scenario = steps(load("W", "create", count=5))
    line = ["--from={0}", "--generate-only", "-e", "http://192.0.2.1:9020", "-b", "mine", "--access-key", "fixture"]
    with archive("old.json", scenario) as source:
        line = [arg.replace("{0}", source.url) for arg in line]
        shown = spt(r, "replay", *line, "-O", "preview", cwd=home)
        assert {path.name for path in home.iterdir()} == {"preview"}
        names = {"replay-scenario.js", "defaults.yaml", "replay-metadata.json"}
        assert {path.name for path in (home / "preview").iterdir()} == names
        assert {path.stat().st_mode & 0o777 for path in (home / "preview").iterdir()} == {0o600}
        assert "  Defaults: preview/defaults.yaml\n" in shown and "Launching" not in shown, shown
        assert "local S3 secret key not set" in shown and "access key not set" not in shown, shown
        defaults = (home / "preview/defaults.yaml").read_text()
        assert "192.0.2.1" in defaults and "fixture" not in defaults and "unknown" not in defaults, defaults
        # Again, and then without a place for it.
        shown = spt(r, "--debug", "replay", *line, "--output-dir=preview", "--force", cwd=home)
        assert shown.count("Generated files") == 1 and all(f"Warning: ignoring {o}, which" in shown for o in ("--debug", "--force")), shown
        shown = spt(r, "replay", *line, cwd=home, env={"TMPDIR": str(home)})
        (kept,) = [path for path in home.iterdir() if path.name.startswith("spt-replay-")]
        assert f"  Scenario: {kept}/replay-scenario.js\n" in shown and {p.name for p in kept.iterdir()} == names, shown
        assert kept.stat().st_mode & 0o777 == 0o700
        # It runs by itself too.
        text = (home / "preview/replay-scenario.js").read_text()
        assert text.startswith(f"// Made by spt replay from {source.url}/old.json\n"), text
        again = run(["--scenario", str(home / "preview/replay-scenario.js"), *(arg for setting in (
            "driver.type=s3", "net.node.port=PORT", "net.node.addrs=127.0.0.1", "auth.uid=fixture",
            "auth.version=4", f"auth.secret={SECRET}") for arg in ("--engine-override", f"storage.{setting}"))])
    assert again.code == 0 and again.sent() == {"PUT": 5}, again.output


@case
def what_cannot_run_is_refused(run, work):
    good = load("W", "create", count=5)
    cases = [
        ("unsupported_load_operation", steps(good, load("X", "rename", count=5)), {}),
        ("unsupported_command_step", steps(good, command("ssh ${CLIENT} reboot")), {}),
        ("unsupported_setting", steps(good, load("X", "create", count=5, size="many")), {}),
        ("legacy_json_parse_error", "{", {}),
        ("missing_run_script", steps(good), {"run.sh": 404, "launch": None}),
        ("http_fetch_error", steps(good), {"old.json": 404}),
        ("http_fetch_error", steps(good), {"old.json": "-> ftp://127.0.0.1/"}),
        ("artifact_too_large", " " * (16 << 20) + json.dumps(steps(good)), {}),
    ]
    for reason, scenario, more in cases:
        with archive("old.json", scenario) as source:
            if "launch" in more:
                del source.files["run.sh"]
            else:
                source.files.update(more)
            r = run(replay(source, "-b", "fixture"))
        assert r.code == 1 and f"Replay failure class: {reason}\n" in r.output, (reason, r.output)
        assert not r.count and not r.steps and not r.extra(), (r.count, r.output)
        assert "\nspt: " in r.output and "Launching" not in r.output, r.output
    for args, text in ((["--threads=4"], "--threads does not apply to replay"), (["write"], "takes its workload"),
                       (["--endpoint-connect-timeout=x"], "--endpoint-connect-timeout")):
        r = run(["replay", "--from=http://127.0.0.1:1/", *args])
        assert r.code == 2 and text in r.output, r.output
    r = run(["replay", "--from=http://127.0.0.1:1/"])
    assert r.code == 1 and "spt: fetch folder listing: cannot connect\n" in r.output, r.output
    assert "Usage: spt replay" in spt(r, "replay", "--help")


class Gone(integrity.Storage):
    """It deletes what it never had."""

    def do_DELETE(self):
        self.server.count["DELETE"] += 1
        self.reply(204)


@case
def a_list_of_this_host_leads_to_no_other_bucket(run, work):
    items = work.with_name("external.csv")
    step = load("D", "delete", count=2)
    step["config"]["item"] = {"input": {"file": str(items)}}
    with archive("old.json", steps(step)) as source:
        for text, reason in ((None, "was not found"), ("fixture/a,0,1,0/0\nother/b,0,1,0/0\n",
                             'names objects of the bucket "other", and this replay is for "fixture"')):
            if text:
                items.write_text(text)
            r = run(replay(source, "-b", "fixture"))
            assert r.code == 1 and "Replay failure class: unsupported_setting\n" in r.output, r.output
            assert f"spt: the list {items} {reason}" in r.output and not r.count, (r.count, r.output)
            assert f"- step D uses {items}, a file of this host that is not in the archive\n" in r.output, r.output
        r = run(replay(source, "-b", "fixture", "--generate-only", "-O", "preview"))
        assert r.code == 0 and f"- this host cannot run the scenario: the list {items} names" in r.output, r.output
        items.write_text("fixture/a,0,1,0/0\n/fixture/b,0,1,0/0\n")
        r = run(replay(source, "-b", "fixture"), storage=Gone)
    assert r.code == 0 and r.sent() == {"DELETE": 2}, r.output
    # The directory of the results can have files already. Each step looks at its list when it is there.
    for file, before, code in (("old.csv", "", 1), ("new.csv", "cat HOME/old.csv > HOME/new.csv", 1),
                               ("new.csv", "cat HOME/made.csv >> HOME/new.csv", 1),
                               ("new.csv", "rm -f HOME/new.csv; cat HOME/made.csv >> HOME/new.csv", 0),
                               ("old.aa", "split -l 1 HOME/old.csv HOME/old.", 1),
                               ("old.csv", "split -l 1 HOME/made.csv HOME/old.", 1),
                               ("new.csv", "cat HOME/made.csv > HOME/old.csv; split -l 1 HOME/old.csv HOME/new.; mv HOME/new.aa HOME/new.csv", 0)):
        before = before.replace("HOME", "${MONGOOSE_DIR}")
        made = load("W", "create", count=1)
        made["config"]["item"] = {"output": {"file": "${MONGOOSE_DIR}/made.csv"}}
        step["config"]["item"]["input"]["file"] = "${MONGOOSE_DIR}/" + file
        scenario = steps(made, *([command(before)] if before else []), step)
        for relative in (False, True):
            home = work / f"home-{file}-{len(before)}-{relative}"
            home.mkdir(parents=True)
            for name in ("old.csv", "new.csv"):
                (home / name).write_text("other/a,0,1,0/0\n")
            with archive("old.json", scenario) as source:
                r = run(replay(source, "-b", "fixture"), directory=home, storage=Gone, relative=relative)
            assert r.code == code and r.sent() == {"PUT": 1} | ({} if code else {"DELETE": 1}), (file, before, r.code, r.output)
            assert code == 0 or 'names objects of the bucket "other"' in r.output, r.output


@case
def a_list_can_name_each_bucket_of_a_step(run, work):
    items = work.with_name("several.csv")
    items.write_text("fixture-0/a,0,1,0/0\nfixture-1/b,0,1,0/0\n")
    for count in (2, "2"):
        step = load("D", "delete", count=2)
        step["config"] |= {"item": {"input": {"file": str(items)}}, "storage": {"targetBucket": {"count": count}}}
        with archive("old.json", steps(step)) as source:
            r = run(replay(source, "-b", "fixture"), storage=Gone)
        assert r.code == 0 and r.sent() == {"DELETE": 2}, (count, r.output)


@case
def nothing_of_a_verification_is_replaced(run, work):
    old = run(integrity.write_verify(5), versioned=True)
    before = {path: path.read_bytes() for path in old.work.rglob("*") if path.is_file()}
    with archive("old.json", steps(load("W", "create", count=5))) as source:
        r = run(replay(source, "-b", "fixture"), directory=old.work)
    assert r.code == 1 and "of a verification. Use a fresh one" in r.output and not r.count, r.output
    assert before == {path: path.read_bytes() for path in old.work.rglob("*") if path.is_file()}


@case
def workers_share_an_archived_run(run, work):
    scenario = steps(load("W", "create", count=42), load("R", "read", count=42, file="log/W/items.csv"))
    with archive("old.json", scenario) as source, fleet(work) as workers:
        r = run(replay(source, "-b", "fixture", *workers.args), storage=integrity.Storage)
        assert r.code == 0 and r.sent() == {"PUT": 42, "GET": 42}, r.output
        assert "  Local test hosts: 3\n" in r.output, r.output
        assert len(r.params()["hosts"]) == 3, r.params()
        # They are not even started.
        source.files["old.json"] = json.dumps(steps(load("W", "create", count=40), load("X", "create", count=2)))
        r = run(replay(source, "-b", "fixture", *workers.args))
    assert r.code == 1 and "Replay failure class: unsupported_setting" in r.output and not r.count, r.output


class Kept(integrity.Storage):
    """It deletes nothing."""

    def do_DELETE(self):
        self.server.count["DELETE"] += 1
        time.sleep(0.05)
        self.reply(403, b"<Error><Code>AccessDenied</Code></Error>")


@case
def a_time_limit_ends_it_well(run, work):
    with archive("old.json", steps(load("W", "create", seconds=60))) as source:
        r = run(replay(source, "-b", "fixture", "--auto-terminate-seconds=2"))
    assert r.code == 0 and "the run was stopped at the 2 s deadline" in r.output and r.seconds < 30, r.output
    assert r.count["PUT"] > 2 and r.params()["lifecycle"]["workload"]["state"] == "STOPPED", r.params()
    # It hides no step that has only failed.
    items = work.with_name("kept.csv")
    items.write_text("".join(f"fixture/{n},0,1,0/0\n" for n in range(5000)))
    step = load("D", "delete", seconds=60)
    step["config"]["item"] = {"input": {"file": str(items)}}
    with archive("old.json", steps(step)) as source, fleet(work, 2) as workers:
        for more, text in (([], "step failed (0 succeeded, "), (workers.args, "no successful operations")):
            r = run(replay(source, "-b", "fixture", "--auto-terminate-seconds=2", *more), storage=Kept)
            assert r.code == 1 and text in r.output.splitlines()[-1] and 2 < r.count["DELETE"] < 5000, r.output


@case
def a_terminal_is_asked_first(run, work):
    r = run(write(1))

    def ask(answer, name):
        main, side = pty.openpty()
        directory = r.work / name
        process = subprocess.Popen(
            [r.binary, "replay", f"--from={source.url}", "-e", "http://127.0.0.1:1", "-b", "x", "--log-dir",
             str(directory)],
            cwd=r.work, stdin=side, stdout=side, stderr=side, start_new_session=True,
            preexec_fn=lambda: fcntl.ioctl(0, termios.TIOCSCTTY, 0),
            env={"HOME": str(r.work), "PATH": os.defpath, "TERM": "xterm", "S3_ACCESS_KEY": "a", "S3_SECRET_KEY": "b"})
        os.close(side)
        shown = b""
        with contextlib.suppress(OSError):  # Nobody has the other side any more.
            while data := os.read(main, 65536):
                shown += data
                if b"to abort." in shown and answer:
                    os.write(main, answer)
                    answer = b""
        os.close(main)
        return process.wait(timeout=30), shown.decode().replace("\r", ""), directory

    with archive("old.json", steps(load("W", "create", count=3))) as source:
        for answer, reason in ((b"q\n", "aborted by user"), (b"\x1b\n", "aborted by user"),
                               (b"no\n", "aborted; press Enter to start or q/Esc to abort"),
                               # Only the end of the input.
                               (b"\x04", "aborted; press Enter to start or q/Esc to abort")):
            code, shown, directory = ask(answer, f"no-{len(answer)}-{answer[0]}")
            assert code == 1 and f"spt: replay {reason}" in shown and "Launching" not in shown, shown
            assert not (directory / "log").exists() and (directory / "replay-scenario.js").is_file()
        code, shown, directory = ask(b"\n", "yes")
        # Nobody listens there.
        assert code == 1 and "Launching replay against 1" in shown and (directory / "log").is_dir(), shown


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
