"""Exercise the actual Java and native standalone engines against one golden reference."""

import argparse
import csv
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
GOLDEN = json.loads((ROOT / "java-5.17.4.json").read_text())
IMAGE = (
    "ghcr.io/dell/storage-performance-tool@sha256:"
    "daffca3f76b86dce16c40ab7f17de2497cc3ef0c54506667f0c7e0bddb496830"
)
COMMON = ["--storage-driver-type=dummy-mock", "--storage-driver-limit-concurrency=1"]
SERIAL = [
    "--item-naming-seed=%{int64:xor(6,3)}",
    "--item-naming-type=serial",
    "--item-naming-radix=10",
]
# Only these paths differ between the host and the isolated Java container.
CASES = {
    "write": [
        "--load-step-id=diff-write",
        "--load-op-type=create",
        "--load-op-limit-count=7",
        "--item-data-size=2KB",
        *SERIAL,
        "--item-output-file=HOME/log/diff-write/items.csv",
    ],
    "read": [
        "--load-step-id=diff-read",
        "--load-op-type=read",
        "--load-op-limit-count=3",
        "--item-data-size=1KB",
    ],
    "handoff": ["--run-scenario=DIR/handoff.js", *SERIAL, "--item-naming-prefix=obj-"],
    "bad-count": ["--load-op-limit-count=5OO"],
    "bad-boolean": ["--load-op-shuffle=yes", "--load-op-limit-count=3"],
    "unknown-option": ["--load-limit-count=5"],
    "bad-scenario": ["--run-scenario=DIR/invalid.js"],
}


class Mismatch(Exception):
    """Only report known field names and expectations. Never echo engine output."""


def require(ok, message):
    if not ok:
        raise Mismatch(message)


def fields(actual, **expected):
    for key, value in expected.items():
        require(actual.get(key) == value, f"expected {key}={value}")


def docker(*args, check=True):
    # Explicit socket prevents a remote Docker context from selecting a worker.
    return subprocess.run(
        ["docker", "--host", "unix:///var/run/docker.sock", *args],
        capture_output=True,
        timeout=60,
        check=check,
    )


def java(work, args, image=IMAGE):
    name = "spt-differential-" + uuid.uuid4().hex
    try:
        docker(
            "create",
            "--pull=never",
            "--name",
            name,
            "--network",
            "none",
            "--hostname",
            "localhost",
            "-e",
            "SPT_LOG_DIR=/tmp/out",
            "-e",
            "SPT_JAVA_OPTS=-Xms64m -Xmx512m -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2",
            image,
            *args,
        )
        for script in work.glob("*.js"):
            docker("cp", script, f"{name}:/tmp/{script.name}")
        result = docker("start", "-a", name, check=False)
        status = int(docker("wait", name).stdout)
        require(result.returncode == status, "Docker attach and container exit codes disagree")
        docker("cp", f"{name}:/tmp/out", work)
        return result
    finally:
        removed = docker("rm", "-f", name, check=False)
        if removed.returncode and b"No such container" not in removed.stderr:
            raise Mismatch(f"could not remove local container {name}")


def execute(binary, work, case):
    for filename in ("handoff.js", "invalid.js.in"):
        fixture = ROOT / "fixtures" / filename
        script = work / fixture.name.removesuffix(".in")
        script.write_bytes(fixture.read_bytes())
        script.chmod(0o644)
    directory = str(work) if binary else "/tmp"
    args = COMMON + [
        flag.replace("=HOME/", f"={directory}/out/").replace("=DIR/", f"={directory}/")
        for flag in CASES[case]
    ]
    if not binary:
        return java(work, args)
    return subprocess.run(
        [binary, "engine", "--log-dir", work / "out", *args],
        cwd=work,
        env={"PATH": os.defpath, "HOME": str(work)},
        capture_output=True,
        timeout=60,
        check=False,
    )


def rows(path):
    key = path.name.replace(".node-000", "")
    header = GOLDEN["headers"][key].split(",")
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        require(reader.fieldnames == header, f"{path.name} header differs from Java")
        data = list(reader)
    require(data, f"{path.name} has no rows")
    for row in data:
        require(None not in row and None not in row.values(), f"{path.name} row width")
    return data


def lifecycle(step, count, native):
    # v5.17.4 publishes one row for dummy-mock with unsupported counters.
    # Require a fully reconciled terminal row from the native worker.
    expected = str(count) if native else "0"
    for name in ("operation.lifecycle.csv", "operation.lifecycle.node-000.csv"):
        records = rows(step / name)
        require(len(records) == 1, f"{name} expected one record")
        row = records[0]
        require(row["engine_run_id"] and row["worker_id"], f"{name} identity")
        fields(
            row,
            schema_version="1",
            step_id=step.name,
            contexts="1",
            terminal="true" if native else "false",
            selected=expected,
            accepted=expected,
            terminal_results=expected,
            failed="0",
            unattempted="0",
            unresolved="0",
            generator_buffered="0",
            driver_queued="0",
            in_flight="0",
        )


def metrics(step, spec):
    op = spec["op"].upper()
    for name in ("metrics.csv", "metrics.total.csv", "metrics.steady.total.csv"):
        path = step / name
        if name == "metrics.csv" and not path.exists():
            continue  # May finish before the first periodic observation.
        data = rows(path)
        require(name == "metrics.csv" or len(data) == 1, f"{name} expected one summary")
        for row in data:
            fields(row, OpType=op, Concurrency="1", NodeCount="1")
            require(
                re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d,\d{3}", row["DateTimeISO8601"]),
                f"{name} timestamp",
            )
            for key, value in row.items():
                if key in ("DateTimeISO8601", "OpType", "SteadyStatus"):
                    continue
                if not value and ("SteadyStatus" in row or "Q_" in key or key.startswith("Ttfb")):
                    continue
                require(math.isfinite(float(value)), f"{name} invalid {key}")
            if name == "metrics.total.csv":
                fields(
                    row,
                    CountSucc=str(spec["count"]),
                    CountFail="0",
                    CountCorrupt="0",
                    Size=str(spec["bytes"]),
                    ConcurrencyCurr="0",
                )
            elif name == "metrics.csv":
                fields(row, CountFail="0")
                require(0 <= int(row["CountSucc"]) <= spec["count"], "periodic count")
            else:
                require(row["SteadyStatus"] in ("short", "not-reached"), "steady status")

    root = ET.parse(step / "result.xml").getroot()
    require(root.tag == "result" and len(root) == 1 and root[0].tag == "result", "result.xml root")
    attributes = root[0].attrib
    require(attributes.keys() == set(GOLDEN["result_fields"].split()), "result.xml attributes")
    fields(
        attributes,
        id=step.name,
        operation=op,
        threads="1",
        RequestThreads="1",
        clients="1",
        error="0",
        filesize=spec["filesize"],
        tps_unit="Fileps",
        bw_unit="MiBps",
        duration_unit="us",
        latency_unit="us",
    )
    for key in ("runtime", "tps", "bw", "latency", "duration", "StartTimestamp", "EndTimestamp"):
        require(math.isfinite(float(attributes[key])), f"result.xml invalid {key}")


def validate_step(step, spec, native):
    for name in GOLDEN["common"]:
        require((step / name).is_file(), f"missing {name}")
    config = yaml.safe_load((step / "config.yaml").read_text())
    fields(config["storage"]["driver"], type="dummy-mock")
    fields(config["storage"]["driver"]["limit"], concurrency=1)
    fields(config["load"]["step"], id=step.name)
    fields(config["load"]["op"], type=spec["op"])
    fields(config["load"]["op"]["limit"], count=spec["count"])
    fields(config["item"]["data"], size=spec["size"])
    for kind in ("summary", "average"):
        fields(config["output"]["metrics"][kind], persist="bytes" in spec)

    build = json.loads((step / "engine.build.json").read_text())
    fields(build, product="spt-engine", schema_version=2 if native else 1)
    if native:
        require(build["target"] and isinstance(build["features"], list), "native build profile")
    else:
        fields(build, version=GOLDEN["version"], revision=GOLDEN["revision"], development=False)
    loops = json.loads((step / "event.loops.json").read_text())
    fields(loops, step_id=step.name, schema_version=1, contexts=[], event_loops=0)
    require(loops["worker_id"] and loops["hardware_threads"] > 0, "event loop identity")
    lifecycle(step, spec["count"], native)

    items = step / "items.csv"
    if "items" in spec:
        require(items.is_file(), "missing items.csv")
        require(items.read_text().splitlines() == spec["items"], "items.csv rows differ from Java")
    else:
        require(not items.exists(), "unexpected items.csv")
    if "bytes" in spec:
        for name in ("metrics.total.csv", "metrics.steady.total.csv", "result.xml"):
            require((step / name).is_file(), f"missing {name}")
        metrics(step, spec)
    else:
        require(
            not list(step.glob("metrics*.csv")) and not (step / "result.xml").exists(),
            "PreconditionLoad must suppress metrics and result.xml",
        )


def check_case(work, case, result, native):
    log = work / "out/log"
    status, pattern = GOLDEN["errors"].get(case, (0, None))
    require(result.returncode == status, f"exit {result.returncode}, expected {status}")
    if status:
        output = (result.stdout + result.stderr).decode(errors="replace")
        require(re.search(pattern, output, re.IGNORECASE), "missing expected diagnostic")
        require(
            not any(log.rglob("*.csv")) and not any(log.rglob("result.xml")),
            "failed input produced workload results",
        )
        return False
    steps = GOLDEN["steps"][case]
    require(log.is_dir(), "missing out/log directory")
    require(
        {p.name for p in log.iterdir() if p.is_dir() and not p.name.startswith("none-")}
        == steps.keys(),
        "unexpected or missing step directories",
    )
    for name, spec in steps.items():
        try:
            validate_step(log / name, spec, native)
        except Mismatch as error:
            raise Mismatch(f"{name} {error}") from error
    return any((log / name / "metrics.csv").is_file() for name in steps)


def suite(binary):
    label = "native" if binary else "Java"
    failed = periodic = False
    for case in CASES:
        try:
            with tempfile.TemporaryDirectory(prefix="spt-differential-") as directory:
                work = Path(directory)
                result = execute(binary, work, case)
                periodic |= check_case(work, case, result, bool(binary))
            print(f"PASS {label} {case}", flush=True)
        except (
            Mismatch,
            AttributeError,
            OSError,
            ValueError,
            TypeError,
            KeyError,
            ET.ParseError,
            csv.Error,
            yaml.YAMLError,
            subprocess.SubprocessError,
        ) as error:
            reason = str(error) if isinstance(error, Mismatch) else type(error).__name__
            print(f"FAIL {label} {case} ({reason})", file=sys.stderr)
            failed = True
    if binary and not periodic:
        print("FAIL native produced no validated periodic metrics", file=sys.stderr)
        failed = True
    return not failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--reference-only", action="store_true", help="only verify Java against the golden"
    )
    mode.add_argument("--native", type=Path, help="verify both Java and this native spt executable")
    mode.add_argument(
        "--native-only", type=Path, help="only verify this executable against the golden"
    )
    args = parser.parse_args()
    binary = args.native or args.native_only
    if binary:
        binary = binary.resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            parser.error("native spt executable required")
        digest = hashlib.sha256()
        with binary.open("rb") as file:
            while chunk := file.read(1 << 20):
                digest.update(chunk)
        print("Native SHA-256", digest.hexdigest(), flush=True)
    if not args.native_only:
        print("Java", IMAGE, flush=True)
        if not suite(None):
            return 1
    return 1 if binary and not suite(binary) else 0


if __name__ == "__main__":
    sys.exit(main())
