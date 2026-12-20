"""Check native size arguments against Go sizeparse and the v5.17.5 engine."""

import argparse
import csv
import json
import os
import subprocess
import tempfile
from pathlib import Path

import run

CLI = run.ROOT.parents[2] / "cli"
IMAGE = (
    "ghcr.io/dell/storage-performance-tool@sha256:"
    "4e808ca2329044a85cb1d5792f0033428dc6b094fdafc5b2d02bcd91bb711497"
)


def transferred(home):
    paths = list(home.glob("log/*/metrics.total.csv"))
    run.require(len(paths) == 1, "expected one summary")
    with paths[0].open(newline="") as f:
        (row,) = csv.DictReader(f)
    run.fields(row, CountSucc="1", CountFail="0")
    return int(row["Size"])


def native(binary, args, expected):
    with tempfile.TemporaryDirectory(prefix="spt-size-") as tmp:
        home = Path(tmp) / "out"
        result = subprocess.run(
            [binary, *args, "--log-dir", home],
            cwd=tmp,
            env={"PATH": os.defpath, "HOME": tmp},
            capture_output=True,
            check=False,
            timeout=30,
        )
        if expected < 0:
            run.require(result.returncode == 2, f"invalid {args} must exit 2")
            run.require(not home.exists(), f"unexpected output for {args}")
        else:
            run.require(result.returncode == 0, f"native rejected {args}")
            run.require(transferred(home) == expected, f"size mismatch for {args}")


def cli(binary):
    cases = ["0", "4k", " 4 KiB ", "2MB", "1.5MB", "1 0K", "-1", "8EiB", "4Q"]
    with tempfile.TemporaryDirectory(prefix="spt-size-go-") as tmp:
        overlay = Path(tmp) / "overlay.json"
        results = Path(tmp) / "sizes.json"
        target = CLI / "internal/sizeparse/native_sizes_test.go"
        fixture = run.ROOT / "fixtures/sizes_test.go"
        overlay.write_text(json.dumps({"Replace": {str(target): str(fixture)}}))
        subprocess.run(
            [
                "go",
                "test",
                "-count=1",
                "-overlay",
                overlay,
                "./internal/sizeparse",
                "-run",
                "^TestRustSizes$",
            ],
            cwd=CLI,
            env=dict(
                os.environ, SPT_SIZE_CASES=json.dumps(cases), SPT_SIZE_OUT=str(results)
            ),
            timeout=60,
            check=True,
        )
        sizes = json.loads(results.read_text())
    for size in cases:
        native(binary, ["run", "mock", "-n", "1", f"--object-size={size}"], sizes[size])
    print(f"Passed {len(cases)} CLI size cases")


def engine(binary):
    # A single operation tests syntax independently of sampled stop timing.
    # Java truncates 0.1B to zero, which would accidentally disable a limit.
    cases = [
        ("1KB", "4KiB", 1024),
        ("1.1KiB", "4k", 1126),
        ("1.9B", "1.5MB", 1),
        (".5K", "0", 512),
        ("1KB", "4Q", -1),
        ("1KB", "1 KB", -1),
        ("1KB", "0.1B", 1024),
    ]
    for size, limit, expected in cases:
        args = [
            *run.COMMON,
            "--load-step-id=sizes",
            "--load-op-type=create",
            "--load-op-limit-count=1",
            f"--item-data-size={size}",
            f"--load-step-limit-size={limit}",
        ]
        with tempfile.TemporaryDirectory(prefix="spt-size-java-") as tmp:
            result = run.java(Path(tmp), args, image=IMAGE)
            run.require(result.returncode == int(expected < 0), f"Java exit for {args}")
            if expected >= 0:
                run.require(
                    transferred(Path(tmp) / "out") == expected, f"Java size for {args}"
                )
        native(binary, ["engine", *args], -1 if limit == "0.1B" else expected)
    print(f"Passed {len(cases)} engine size cases")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    binary = parser.parse_args().binary.resolve(strict=True)
    cli(binary)
    engine(binary)
