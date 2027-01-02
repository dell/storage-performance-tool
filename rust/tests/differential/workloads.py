"""Workloads for comparisons of the speed of v5 and the native engine, beyond plain reads and writes.

Both engines run the same script against `spt-bakeoff-stub`, which answers from
memory. Everything above `main` needs only the standard library, so that another
harness can use this file: `script` and `item_lists` prepare a step, and
`totals` and `judge` read its results. Run as a program, it checks that both
engines do what each workload says. It runs them for some seconds, so that it
says nothing about their speed.

  python3 workloads.py SPT STUB [WORKLOAD...]
"""

import csv
import hashlib
import json
import math
from dataclasses import dataclass, field
from pathlib import Path

KIB, MIB = 1 << 10, 1 << 20
RUN_ID = 77
# The environment variables with the credentials.
KEY_ID, KEY = "S3_ACCESS_KEY", "S3_SECRET_KEY"
MANIFEST = ("bucket", "key", "size", "version_id")
# More objects than any engine reads at the same time.
POOL = 4096


@dataclass(frozen=True)
class Workload:
    about: str
    threads: int
    # What the results have to have, with the part of each kind. A part of `None` is any.
    parts: dict
    # Settings of the step. LISTS is the directory of the item lists, and BUCKET the name of the bucket.
    item: dict = field(default_factory=dict)
    op: dict = field(default_factory=dict)
    storage: dict = field(default_factory=dict)
    kind: str = "Load"
    loads: tuple = ()
    size: int = 4 * KIB  # of an object
    rate: int = 0  # operations in a second, or as many as possible
    requests: float = 1  # for each operation, as the engines count them: LIST counts the keys
    batch: int = 1  # objects in each DELETE
    doors: int = 1  # addresses of the target
    pool: bool = False  # objects to read, which a step starts again and again
    manifest: bool = False  # objects to delete, as many as the step can


POOL_LIST = {"input": {"file": "LISTS/pool.csv"}}
OUTPUT = {"output": {"path": "/BUCKET"}}
AGAIN = {"type": "read", "recycle": {"mode": True}}


def parted(size, part):
    return {"data": {"size": size, "ranges": {"threshold": part}}}


WORKLOADS = {
    "mixed-4k": Workload(
        "GET, STAT, PUT and DELETE in one step", 64, {"READ": 0.45, "STAT": 0.30, "CREATE": 0.15, "DELETE": 0.10},
        item=POOL_LIST | OUTPUT, op={"weights": {"get": 45, "stat": 30, "put": 15, "delete": 10}}, kind="Mixed",
        pool=True),
    "pipeline-4k": Workload(
        "each object is written, read and deleted", 64, {"CREATE": None, "READ": None, "DELETE": None}, item=OUTPUT,
        kind="Pipeline", loads=tuple({"load": {"op": {"type": op}}} for op in ("create", "read", "delete"))),
    "weighted-4k": Workload(
        "writes and reads side by side", 64, {"CREATE": 0.2, "READ": 0.8}, item=OUTPUT, kind="Weighted",
        loads=({"load": {"op": {"type": "create", "weight": 20}}},
               {"load": {"op": {**AGAIN, "weight": 80}}, "item": POOL_LIST}), pool=True),
    "range-64k": Workload(
        "a random range of 64 KiB of an object of 1 MiB", 64, {"READ": 1}, item=POOL_LIST,
        op={**AGAIN, "read": {"range": {"size": "64KB"}}}, size=MIB, pool=True),
    "split-read-16m": Workload(
        "objects of 16 MiB in parts of 4 MiB", 16, {"READ": 1}, item=POOL_LIST | parted("16MB", "4MB"), op=AGAIN,
        size=16 * MIB, rate=40, requests=4, pool=True),
    "multipart-16m": Workload(
        "uploads of 16 MiB in parts of 4 MiB", 16, {"CREATE": 1}, item=OUTPUT | parted("16MB", "4MB"),
        op={"type": "create"}, size=16 * MIB, rate=40, requests=6),
    "delete-single": Workload(
        "one object with each request", 64, {"DELETE": 1}, rate=5000, batch=1, manifest=True),
    "delete-batch": Workload(
        "1,000 objects with each request", 16, {"DELETE": 1}, rate=5, batch=1000, manifest=True),
    "list-1000": Workload(
        "1,000 keys on each page", 1, {"LIST": 1}, item={"type": "path", "input": {"path": "/BUCKET"}},
        op={"type": "list", "list": {"max_keys": 1000, "sharding": {"mode": "none"}}}, requests=0.001),
    "verified-read-1m": Workload(
        "each byte is compared", 16, {"READ": 1}, item=POOL_LIST | {"data": {"verify": True}}, op=AGAIN, size=MIB,
        rate=600, pool=True),
    "buckets-16": Workload(
        "writes to 16 buckets in turn", 64, {"CREATE": 1}, item=OUTPUT, op={"type": "create"},
        storage={"targetBucket": {"count": 16}}),
    "two-endpoints": Workload(
        "reads from two addresses in turn", 64, {"READ": 1}, item=POOL_LIST, op=AGAIN, doors=2, pool=True),
}


def merged(a, b):
    """Settings, where those of `b` come last."""
    if not (isinstance(a, dict) and isinstance(b, dict)):
        return b
    return a | {key: merged(a[key], value) if key in a else value for key, value in b.items()}


def objects(workload, seconds):
    """How many of them a step with a list for deletes needs. It should not come to the end of it."""
    return math.ceil(workload.batch * (workload.rate * seconds * 1.1 + 4 * workload.threads))


def script(workload, *, step, seconds, lists, bucket, doors, credentials=(KEY_ID, KEY)):
    """JavaScript for both engines. It takes the credentials from the environment. `doors` are the addresses of the
    target with their ports."""
    key_id, key = credentials
    size = workload.size
    op = dict(workload.op)
    limits = {"time": f"{seconds}s"}
    storage = {"driver": {"limit": {"concurrency": workload.threads}}, "net": {"node": {"addrs": doors}}}
    if len(doors) > 1:
        storage["net"]["endpoint"] = {"selection": "round-robin"}
    if workload.rate:
        op["limit"] = {"rate": workload.rate}
    config = {"item": {"data": {"size": size}}, "storage": storage}
    if workload.manifest:
        op |= {"type": "delete", "failureBudget": {"mode": "fixed", "maxFailedObjects": 0, "maxFailurePercent": 0,
                                                   "graceSeconds": 0},
               "recycle": {"mode": False}, "retry": False, "wait": {"finish": True},
               "delete": {"standalone": True, "batchSize": workload.batch, "duration": True,
                          "selectionOrder": "canonical"}}
        given = {"provenance": "cli_stager", "expectedProducerId": "probe"}
        storage["integrity"] = {"mode": "metadata", "algorithm": "sha256", "input": given}
        config["run"] = {"id": RUN_ID}
        config["item"] = {"type": "data", "input": {"file": "LISTS/verify-input.csv"}}
    config = merged(config, {"item": workload.item, "storage": workload.storage,
                             "load": {"op": op, "step": {"id": step, "limit": limits}}})
    loads = [merged({"item": {"data": {"size": size}}}, load) for load in workload.loads]
    text = json.dumps(config) + "".join(f"\n    .append({json.dumps(load)})" for load in loads)
    for name, value in ("LISTS", str(lists)), ("BUCKET", bucket):
        text = text.replace(name, value)
    config, _, appended = text.partition("\n")
    call = "DeleteLoad" if workload.manifest else "Load" if workload.kind == "Load" else workload.kind + "Load"
    return (
        'var env = function (name) { var value = java.lang.System.getenv(name); '
        'if (value === null || value === "") { throw "missing " + name; } return String(value); };\n'
        f'var auth = {{"storage": {{"auth": {{"uid": env("{key_id}"), "secret": env("{key}"), "version": 4}}}}}};\n'
        f"var step = {config};\n{call}.config(auth).config(step)\n{appended}.run();\n")


def item_lists(workload, *, seconds, bucket):
    """The files that the script names, and their content."""
    files = {}
    if workload.pool:
        rows = (f"/{bucket}/object-{i:04},0,{workload.size},0/0\n" for i in range(POOL))
        files["pool.csv"] = "".join(rows).encode()
    if workload.manifest:
        n = objects(workload, seconds)
        rows = [",".join(MANIFEST), *(f"{bucket},object-{i:08},{workload.size}," for i in range(n))]
        text = files["verify-input.csv"] = ("\n".join(rows) + "\n").encode()
        files["verify-input.complete.json"] = json.dumps({
            "version": 2, "status": "complete", "run_id": RUN_ID, "producer_kind": "cli_stager",
            "producer_id": "probe", "artifact": "verify-input.csv", "source_record_count": n,
            "unique_record_count": n, "selected_record_count": n, "excluded_delete_marker_count": 0,
            "manifest_bytes": len(text), "manifest_sha256": hashlib.sha256(text).hexdigest()}).encode()
    return files


def totals(path):
    """The last row of each kind in `metrics.total.csv`."""
    with Path(path).open(newline="") as f:
        return {row["OpType"]: row for row in csv.DictReader(f)}


def judge(workload, rows, seconds, *, slack=0.02):
    """What is wrong with the totals of a step of this length."""
    wrong = []
    if set(rows) != set(workload.parts):
        return [f"the kinds are {sorted(rows)}"]
    done = {kind: int(row["CountSucc"]) for kind, row in rows.items()}
    failed = sum(int(row["CountFail"]) for row in rows.values())
    if failed:
        wrong.append(f"{failed} operations have failed")
    total = sum(done.values())
    for kind, part in workload.parts.items():
        if not done[kind]:
            wrong.append(f"no {kind}")
        elif part is not None and abs(done[kind] / total - part) > slack:
            wrong.append(f"{kind} is {done[kind] / total:.3f} of all, not {part}")
    if workload.rate and not 1 - 3 * slack < total / (workload.rate * seconds) < 1 + 3 * slack:
        wrong.append(f"{total} operations in {seconds} s are not {workload.rate} in each second")
    return wrong


def main():
    import argparse
    import concurrent.futures
    import os
    import re
    import secrets
    import subprocess
    import tempfile
    import time
    import traceback
    import urllib.request

    import run

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("binary", type=Path)
    parser.add_argument("stub", type=Path)
    parser.add_argument("workloads", nargs="*", help=", ".join(WORKLOADS))
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("--image", default=run.IMAGE)
    parser.add_argument("--keep", type=Path, metavar="DIR", help="leave all files in this new directory")
    parser.add_argument("--verbose", action="store_true")
    options = parser.parse_args()
    binary, stub = options.binary.resolve(), options.stub.resolve()
    patience = options.seconds + 90
    network = "spt-workloads-" + secrets.token_hex(4)
    credentials = {KEY_ID: secrets.token_hex(8), KEY: secrets.token_hex(16)}

    def stats(address):
        with urllib.request.urlopen(f"http://{address}/admin/stats", timeout=5) as answer:
            return json.load(answer)

    def engine(name, top, number, native):
        workload, step = WORKLOADS[name], f"{name}-{'native' if native else 'java'}"
        directory = top / step
        lists = directory / "lists"
        lists.mkdir(parents=True)
        # Addresses of the loopback network are only for the native engine.
        ports = [20000 + 10 * number + i for i in range(workload.doors + 1)]
        host = "127.0.0.1" if native else gateway
        admin, *doors = (f"{host}:{port}" for port in ports)
        bucket = "workloads"
        for file, content in item_lists(workload, seconds=options.seconds, bucket=bucket).items():
            (lists / file).write_bytes(content)
        script_path = directory / "scenario.js"
        script_path.write_text(script(workload, step=step, seconds=options.seconds, bucket=bucket, doors=doors,
                                      lists=lists if native else "/tmp/lists"))
        args = ["--storage-driver-type=s3", "--output-metrics-average-period=1s"]
        target = subprocess.Popen([stub, "--listen", ",".join(doors), "--admin-listen", admin,
                                   "--worker-threads=2", f"--get-object-size={workload.size}"],
                                  stdout=subprocess.DEVNULL)
        try:
            until = time.monotonic() + 10
            while True:
                try:
                    stats(admin)
                    break
                except OSError:
                    if time.monotonic() > until:
                        raise
                    time.sleep(0.05)
            if native:
                done = subprocess.run(
                    [binary, "engine", "--log-dir", directory / "out", f"--run-scenario={script_path}", *args],
                    capture_output=True, check=False, timeout=patience, cwd=directory,
                    env={"PATH": os.defpath, **credentials})
                code, output = done.returncode, done.stdout + done.stderr
            else:
                code, output = java(directory, f"{network}-{name}", args)
            answered = stats(admin)
        finally:
            target.kill()
            target.wait()
        text = output.decode()
        # v5 says much at its start that does not matter here.
        said = [line for line in text.splitlines() if re.search("ERROR|FATAL|xception|fail", line)][:20]
        found = [] if code == 0 else [f"exit code {code}"]
        assert not any(value in text for value in credentials.values()), "a credential in the output"
        path = directory / "out/log" / step
        if not (path / "metrics.total.csv").exists():
            return [*found, "no results", *said]
        rows = totals(path / "metrics.total.csv")
        found += judge(workload, rows, options.seconds, slack=0.05)
        succeeded = sum(int(row["CountSucc"]) for row in rows.values())
        # The engines also look for the bucket, and give up what is under way at the end.
        asked = succeeded * workload.requests
        if not 0.98 * asked - 1 < answered["requests_total"] < 1.02 * asked + 20 + workload.threads * 8:
            found.append(f"{answered['requests_total']} requests for {succeeded} operations")
        if options.verbose:
            print(step, {kind: int(row["CountSucc"]) for kind, row in rows.items()}, answered["requests_total"],
                  "requests", flush=True)
        return [*found, *said] if found else []

    def java(directory, container, args):
        try:
            run.docker("create", "--pull=never", "--name", container, "--network", network, "-e",
                       "SPT_LOG_DIR=/tmp/out", *(f"-e={name}={value}" for name, value in credentials.items()), "-e",
                       "SPT_JAVA_OPTS=-Xms64m -Xmx3g -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2", options.image,
                       "--run-scenario=/tmp/scenario.js", *args)
            for path in (directory, directory / "lists", directory / "scenario.js", *(directory / "lists").iterdir()):
                path.chmod(0o755)
            run.docker("cp", directory / "scenario.js", f"{container}:/tmp/scenario.js")
            run.docker("cp", directory / "lists", f"{container}:/tmp/lists")
            run.docker("start", container)
            done = subprocess.run(["docker", "wait", container], capture_output=True, check=True, timeout=patience)
            logs = run.docker("logs", container)
            run.docker("cp", f"{container}:/tmp/out", directory)
            return int(done.stdout), logs.stdout + logs.stderr
        finally:
            run.docker("rm", "-f", container, check=False)

    failed = []
    run.docker("network", "create", "--internal", network)
    try:
        gateway = run.docker("network", "inspect", network, "--format",
                             "{{(index .IPAM.Config 0).Gateway}}").stdout.decode().strip()
        with (tempfile.TemporaryDirectory(prefix="spt-workloads-") as top,
              concurrent.futures.ThreadPoolExecutor(options.jobs) as pool):
            if options.keep:
                options.keep.mkdir()
                top = options.keep.resolve()
            jobs = {}
            for number, name in enumerate(options.workloads or WORKLOADS):
                for native in True, False:
                    job = pool.submit(engine, name, Path(top), 2 * number + native, native)
                    jobs[job] = f"{name} {'v6' if native else 'v5'}"
            for job in concurrent.futures.as_completed(jobs):
                try:
                    found = job.result()
                except Exception:  # Report every workload, then fail.
                    found = [traceback.format_exc()]
                failed += [jobs[job]] if found else []
                print(f"{jobs[job]}: {'WRONG' if found else 'ok'}", *found, sep="\n  ", flush=True)
    finally:
        run.docker("network", "rm", network, check=False)
    if failed:
        raise SystemExit(f"{len(failed)} are wrong: {', '.join(sorted(failed))}")


if __name__ == "__main__":
    main()
