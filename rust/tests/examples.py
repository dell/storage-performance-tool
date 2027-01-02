"""Every JavaScript example of the repository, as it is shipped, by the unmodified binary.

An example runs against a small server, or SPT refuses it for the reason given
here. Only times, numbers and sizes are smaller than in the files.
"""

import json
import os
import re
import subprocess
import time
from pathlib import Path

import copies
import data
import integrity
import listing
import multipart
from rdma_integrity import prepare

ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = "engine/core/spt-base/src/main/resources/example/scenario/js/"
VERIFICATION = [f"engine/core/spt-base/doc/usage/input/scenarios/s3_integrity_{name}.js"
                for name in ("write_verify", "seed", "read_verify")]
# Not there yet.
AGAIN = "use a fresh step id"
UNLIMITED = "storage.driver.limit.concurrency=0, for no limit, is unavailable"

CASES = {}


def example(path, steps=(), refused=None, shorter=(), args=(), endless=False, more=None,
            files=(), damaged=0, **settings):
    """An example with this `path` has `steps` with these numbers of successful operations (None: any), and ends by
    itself unless it is `refused` for a reason, or stopped after `endless` seconds. It has `files` where it starts, and
    `more` checks the run. Its last step finds so many `damaged` objects."""
    name = re.sub("[/_]+", "-", path.removeprefix(SCENARIOS).removeprefix("engine/").removesuffix(".js"))

    def check(run, work):
        source = (ROOT / path).read_text()
        for old, new in shorter:
            assert old in source, old
            source = source.replace(old, new)
        script = work.with_name(f"{work.name}.js")
        script.write_text(source)
        if endless:
            start = time.monotonic()
            settings["stop"] = lambda server: time.monotonic() > start + endless
        command = ["engine", f"--run-scenario={script}", "--storage-driver-limit-concurrency=4", "--item-data-size=1KB",
                   "--item-output-path=/fixture", "--output-metrics-average-period=0", "--load-op-wait-limit=5", *args]
        home = work.with_name(f"{work.name}-home")
        home.mkdir()
        for place, text in dict(files).items():
            (home / place).write_text(text)
            (home / place).chmod(0o755)
        r = run(command, directory=home, **settings)
        assert r.code == (1 if refused or endless or damaged else 0), (r.code, r.output)
        for text in [refused or "", "run cancelled" if endless else ""]:
            assert text in r.output, r.output
        # One can still get ready when the end comes.
        begun = [step for step in r.steps if (step / "custody.json").exists()]
        assert len(r.steps) - len(begun) <= bool(endless), (begun, r.steps, r.output)
        done = [json.loads((step / "custody.json").read_text()) for step in begun]
        # Some steps do not wait for their last operations.
        assert all(step["unresolved"] == step.get("cut", 0) for step in done), done
        found = [step["accepted"] for step in done]
        if endless and not steps:
            # How many steps have begun depends on the host.
            assert found and found[0] > 0, (found, r.output)
        else:
            assert len(found) == len(steps), (found, r.output)
            assert all(got > 0 if wanted is None else got == wanted for got, wanted in zip(found, steps)), found
        assert sum(step["failed"] for step in done) == damaged == (done[-1]["failed"] if done else 0), done
        if more:
            more(r)
    CASES[name] = check
    check.path = path


def scenario(name, *args, **settings):
    example(SCENARIOS + name + ".js", *args, **settings)


def lists_the_files(run, work):
    """Nobody forgets a new example."""
    files = subprocess.run(["git", "-C", ROOT, "ls-files", "*.js"], stdout=subprocess.PIPE, check=True).stdout.decode()
    # Those of the Rust workspace belong to other tests.
    files = {path for path in files.splitlines() if not path.startswith("rust/")}
    known = {check.path for check in CASES.values() if hasattr(check, "path")} | set(VERIFICATION)
    assert files == known, files ^ known


CASES["lists-the-files"] = lists_the_files

ITEMS = {"ITEM_LIST_FILE": "items.csv", "ITEM_LIST_FILE_0": "items0.csv", "ITEM_LIST_FILE_1": "items1.csv",
         "ITEMS_FILE_0": "items0.csv", "ITEMS_FILE_1": "items1.csv", "ITEMS_FILE_2": "items2.csv"}
STEPS = {"STEP_ID_CREATE": "create", "STEP_ID_UPDATE": "update", "STEP_ID_READ": "read", "COUNT_LIMIT": "20"}
ZONES = {"ZONE1_ADDRS": "127.0.0.1", "ZONE2_ADDRS": "localhost"}
COPY = {"ITEM_SRC_PATH": "/src", "ITEM_DST_PATH": "/dst"}


# These change parts of objects.
PARTS = {"by": data.Run}
TEN = {"args": ["--item-data-size=10KB"], "shorter": [("sleep 5", "sleep 0.1")], **PARTS}


def shown(*texts):
    def check(r):
        assert all(text in r.output for text in texts), r.output
    return check


def handed_on(r):
    """Each load of the pipeline has worked."""
    done = [load["accepted"] for load in r.custody()["loads"]]
    assert all(done) and done == sorted(done, reverse=True), done


scenario("default", endless=1)
scenario("backward_compatibility", [100])
scenario("infinite_loop", endless=3)
scenario("endurance/infinite_loop_test", endless=3, shorter=[("5s", "1s")])
scenario("endurance/pipeline_test", [None], endless=2, more=handed_on, **PARTS)
scenario("endurance/parallel_pipeline_and_infinite_loop_test", endless=3, shorter=[("5s", "1s")], **PARTS)
scenario("rampup", [20] * 20, shorter=[("limitCount = 1000000", "limitCount = 20"), ("< 1024", "< 100"), ('"1MB", "100MB", "10GB"', '"100KB"')],
         **PARTS)
scenario("concurrent_path_listing", [None], refused=AGAIN, objects=copies.stored(200), by=copies.Run,
         env={"CONCURRENCY_LEVEL": "3", "ITEM_INPUT_PATH": "/fixture", "LOAD_STEP_ID": "list"})
# Its patterns are not those of v5 either, so that they are only names there.
scenario("parameterized/s3-multiuser", [200], shorter=[("10000", "200")],
         files={"credentials.csv": "bucket-%d(314159265){00}[0-99],user,key\n"})
scenario("system/circular_append_test", [5, 15],
         env={**ITEMS, "ITEM_DATA_SIZE": "1KB", "BASE_ITEMS_COUNT": "5", "APPEND_COUNT": "3"}, **PARTS)
scenario("system/circular_read_limit_by_time_test", [1, None], shorter=[("1m", "2s")], env={"FILE_NAME": "one.csv"})
scenario("system/copy_using_input_path_test", [200, 200], shorter=[("100000", "200")], env=COPY, by=copies.Run)
scenario("system/multipart_create_test", [None], args=["--item-data-size=10KB"],
         env={"PART_SIZE": "4KB", "SIZE_LIMIT": "100KB", "ITEM_OUTPUT_FILE": "parts.csv"})
scenario("system/multipart_upload_with_checksums", [10, 10], shorter=[("1GB", "10KB"), ("64MB", "4KB")])
scenario("system/multiple_fixed_update_and_single_fixed_read_test", [20] * 3, env=STEPS, **TEN)
scenario("system/multiple_random_update_and_multiple_fixed_read_test", [20] * 3, env=STEPS, **TEN)
scenario("system/pipeline_with_delay_test", [None], endless=4, shorter=[("20s", "1s")], env=ZONES, more=handed_on)
# The list of the objects does not have their updates.
scenario("system/read_custom_content_verification_fail_test", [100, 100, 0], damaged=100, shorter=[("10000", "100")], **PARTS)
scenario("system/read_using_variable_path_test", [20, 20],
         env={**ITEMS, "ITEM_DATA_SIZE": "1KB", "ITEM_OUTPUT_PATH": "/fixture/", "STEP_LIMIT_COUNT": "20"})
scenario("system/read_verification_after_circular_update_test", [1000, 1000, 10000], env=STEPS, shorter=[("sleep 5", "sleep 0.1")], **PARTS)
scenario("system/single_fixed_update_and_single_random_read_test", [1000] * 3, env=STEPS, **TEN)
scenario("system/single_random_update_and_multiple_random_read_test", [20] * 3, env=STEPS, **TEN)
# The server has no TLS.
scenario("system/tls_read_using_input_file_test", [200, 200], args=["--storage-driver-type=dummy-mock"],
         shorter=[("100000", "200")], env=ITEMS)
scenario("system/unlimited_concurrency_limit_by_rate_test", refused=UNLIMITED)
scenario("system/weighted_load_test", [200, None], shorter=[("10000", "200"), ('"time" : 50', '"time" : 2')],
         env={"ITEM_OUTPUT_PATH": "/fixture/new"})
scenario("types/additional/copy_load_using_env_vars", [20], objects=copies.stored(20), by=copies.Run,
         env={"ITEM_INPUT_FILE": "", "ITEM_INPUT_PATH": "/fixture", "ITEM_OUTPUT_PATH": "/other/dst"})
scenario("types/additional/load_type", [None] * 5,
         env={**ITEMS, "FIRST_STEP_DURATION_LIMIT": "1s", "UPDATE_RANDOM_RANGES_COUNT": "2"}, **PARTS)
# The last step compares the objects with a list from before they changed. The example changes one cell of each, which can
# have one byte, and that byte can be the same afterwards.
scenario("types/additional/update_and_read_variants", [20, 20, 20, 20, 0], damaged=20, env={**ITEMS, "FIRST_STEP_COUNT_LIMIT": "20"},
         shorter=[("UpdateRandomRangeLoad", 'UpdateRandomRangeLoad.config({"item": {"data": {"ranges": {"random": 4}}}})')], **PARTS)
scenario("types/parallel_shell_commands", more=shown("Hello world!"))
scenario("types/pipeline", [None], shorter=[("5m", "2s")], more=handed_on)
scenario("types/pipeline_with_delay_using_env_vars", [None], endless=4, shorter=[('"1m"', '"1s"')], env=ZONES,
         more=handed_on)
scenario("types/weighted", [200, None], shorter=[("10000", "200"), ("100s", "2s")])
scenario("s3_list_benchmark", [1], storage=listing.Storage,
         shorter=[("port: 443", "port: java.lang.Integer.parseInt(TEST_PORT)"), ("enabled: true", "enabled: false")],
         env={"TEST_PORT": "PORT", "S3_ENDPOINT": "127.0.0.1", "S3_BUCKET": "fixture", "LIST_DELIMITER": "",
              "S3_ACCESS_KEY": "fixture", "LIST_CONCURRENCY": "4"},
         objects={f"/fixture/{i:03}": [("", b"x", {})] for i in range(300)})

example("engine/core/spt-base/src/test/robot/api/remote/data/scenario_dummy.js", endless=1)
example("cli/internal/replay/testdata/backlog/js_processbuilder_noload.js", files={"ssh": "#!/bin/sh\necho ssh to $1\n"},
        env={"CLIENT": "client.example", "BUCKET": "fixture", "PATH": f".:{os.defpath}"}, more=shown("ssh to client.example"))
example("engine/bundle/example-scenario.js", [50, 50, 50], by=copies.Run,
        shorter=[('"your-s3-endpoint:9000"', '"127.0.0.1:" + TEST_PORT'), ('"count": 1000', '"count": 50'),
                 ('"size": "1MB"', '"size": "1KB"'), ("your-secret-key", integrity.SECRET)],
        env={"TEST_PORT": "PORT"}, more=shown("Starting create operation...", "Starting read operation...", "Scenario completed!"))


def kept(n):
    """So many objects are there at the end, and none changed."""
    def check(r):
        left = {path: each for path, each in r.objects.items() if path.startswith("/golden-bucket/")}
        assert len(left) == n and all(len(each) == 1 and len(each[0][1]) == 10240 for each in left.values()), left.keys()
    return check


# What the command of version 5 writes for reads, with new objects or with a list.
GOLDEN = "cli/internal/scenario/testdata/read_flag_off/"
OLD = {f"/golden-bucket/{i:03}": [("", bytes([i]) * 10240, {})] for i in range(20)}
LIST = "".join(f"{path},0,10240,0/0\n" for path in OLD)
AT_ONCE = ("pauseTime = 10", "pauseTime = 0")
for end, limit, reads in [("count", (), 500), ("duration", [('"2m"', '"1s"')], None), ("default", [('"60s"', '"1s"')], None)]:
    example(f"{GOLDEN}seeded_cleanup_{end}.js", [64, reads, 64], shorter=[AT_ONCE, *limit], more=kept(0))
    for kind, after in ("cleanup", [20]), ("no_cleanup", []):
        example(f"{GOLDEN}file_{kind}_{end}.js", [reads, *after], shorter=[AT_ONCE, ('"/data/', '"'), *limit],
                files={"items.csv": LIST}, objects=OLD, more=kept(0 if after else 20))
example(f"{GOLDEN}seeded_no_cleanup_count.js", [64, 500], shorter=[AT_ONCE], more=kept(64))
example(f"{GOLDEN}seeded_no_cleanup_duration.js", [64, None], shorter=[AT_ONCE, ('"2m"', '"1s"')], more=kept(64))
example(f"{GOLDEN}seeded_default.js", [64, None, 64], shorter=[AT_ONCE, ('"60s"', '"1s"')], more=kept(0))
example(f"{GOLDEN}seeded_part_size.js", [64, 500, 64], shorter=[AT_ONCE, ('"128MB"', '"10KB"'), ('"16MB"', '"4KB"')], more=kept(0))
example(f"{GOLDEN}seeded_shuffle.js", [64, 500], shorter=[AT_ONCE], more=kept(64))
for which, limit, reads in [("range_fixed_offset", (), 500), ("range_random_offset", (), 500), ("shuffle_duration", [('"2m"', '"1s"')], None)]:
    example(f"{GOLDEN}file_{which}.js", [reads], shorter=[AT_ONCE, ('"/data/', '"'), *limit], files={"items.csv": LIST}, objects=OLD,
            more=kept(20))


def qualified(run, work):
    """The integrity examples of the documentation, the last one with the objects of the one before."""
    env = {"S3_ENDPOINT": "127.0.0.1", "S3_PORT": "PORT", "S3_SSL_ENABLED": "false", "S3_ACCESS_KEY": "fixture",
           "S3_BUCKET": "fixture", "INTEGRITY_COUNT": "30", "INTEGRITY_OBJECT_SIZE": "10KiB"}

    def start(name, more=(), **settings):
        r = run(["engine", f"--run-scenario={ROOT / name}.js"], env={**env, **dict(more)}, **settings)
        assert r.code == 0, r.output
        return r
    write_verify, seed, read_verify = (path.removesuffix(".js") for path in VERIFICATION)
    r = start(write_verify)
    assert [r.custody(step)["accepted"] for step in range(2)] == [30, 30] and r.count["GET"] == 30, r.output
    r = start(seed)
    assert r.custody()["accepted"] == 30 and not r.count["GET"], r.output
    written = r.steps[0] / "written.csv"
    r = start(read_verify, objects=r.objects, more={"INTEGRITY_ITEMS_FILE": str(written)})
    assert r.custody()["accepted"] == 30 and r.count["GET"] == 30, r.output


CASES["integrity"] = qualified

def launch(*args, by=multipart.Run, **settings):
    return by(*args, **settings)


if __name__ == "__main__":
    integrity.main(CASES, prepare, launch)
