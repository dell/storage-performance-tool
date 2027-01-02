"""Compare identical Go-generated JavaScript on a throwaway, authenticated S3 target."""

import argparse
import csv
import hashlib
import json
import os
import secrets
import subprocess
import tempfile
import time
from pathlib import Path

import run

root = Path(__file__).resolve().parents[3]
STORE = "chrislusf/seaweedfs:4.47"


def check(binary):
    if not __debug__:
        raise RuntimeError("run with Python assertions enabled")
    os.environ["AWS_ACCESS_KEY_ID"] = os.environ["S3_ACCESS_KEY"] = secrets.token_hex(8)
    os.environ["AWS_SECRET_ACCESS_KEY"] = os.environ["S3_SECRET_KEY"] = (
        secrets.token_hex(24)
    )
    name = "spt-m1-pair-" + secrets.token_hex(4)
    network = name + "-net"
    java = name + "-java"
    run.docker("network", "create", network)
    try:
        with tempfile.TemporaryDirectory(prefix="spt-m1-pair-") as directory:
            d = Path(directory)
            source = Path(__file__).parent / "fixtures/generate_test.go"
            overlay = d / "overlay.json"
            overlay.write_text(
                json.dumps(
                    {
                        "Replace": {
                            str(
                                root / "cli/internal/scenario/native_check_test.go"
                            ): str(source)
                        }
                    }
                )
            )
            raw = d / "scenario.js"
            subprocess.run(
                [
                    "go",
                    "test",
                    "-count=1",
                    "-overlay",
                    str(overlay),
                    "./internal/scenario",
                    "-run",
                    "^TestRustPair$",
                ],
                env=dict(os.environ, OUT=str(raw)),
                cwd=root / "cli",
                check=True,
            )
            # Keep the generated workload unchanged. Resolve the item file below
            # the engine home and take ephemeral credentials from the environment.
            script = raw.read_text()
            script = script.replace(
                '"/tmp/out/log/',
                'org.apache.logging.log4j.ThreadContext.get("home_dir") + "/log/',
            )
            script = (
                """var credentials = {uid:String(java.lang.System.getenv("S3_ACCESS_KEY")),secret:String(java.lang.System.getenv("S3_SECRET_KEY")),version:4};\n"""
                + script.replace('"driver": {', '"auth":credentials,"driver": {')
            )
            raw.write_text(script)
            raw.chmod(0o644)
            run.docker(
                "run",
                "-d",
                "--network",
                network,
                "--name",
                name,
                "-p",
                "127.0.0.1::8333",
                "-e",
                "AWS_ACCESS_KEY_ID",
                "-e",
                "AWS_SECRET_ACCESS_KEY",
                "--entrypoint",
                "weed",
                STORE,
                "mini",
                "-dir=/tmp/store",
                "-ip.bind=0.0.0.0",
            )
            endpoint = (
                "http://" + run.docker("port", name, "8333/tcp").stdout.strip().decode()
            )
            assert endpoint.startswith("http://127.0.0.1:")

            def get(path, method="GET"):
                result = subprocess.run(
                    [
                        "curl",
                        "-fsS",
                        "-X",
                        method,
                        "--max-time",
                        "4",
                        "--aws-sigv4",
                        "aws:amz:us-east-1:s3",
                        "--config",
                        "-",
                        endpoint + path,
                    ],
                    capture_output=True,
                    check=False,
                    input=f'user = "{os.environ["S3_ACCESS_KEY"]}:{os.environ["S3_SECRET_KEY"]}"'.encode(),
                )
                return result.stdout if result.returncode == 0 else None

            for _ in range(60):
                if get("/") is not None:
                    break
                time.sleep(0.3)
            assert get("/") is not None
            args = [
                "--storage-driver-type=s3",
                "--storage-auth-version=4",
                "--item-naming-seed=5",
                "--item-naming-type=serial",
                "--item-naming-radix=10",
            ]
            hashes = []
            for native in (False, True):
                folder = d / ("native" if native else "java")
                folder.mkdir()
                if native:
                    result = subprocess.run(
                        [
                            binary,
                            "engine",
                            "--log-dir",
                            folder / "out",
                            f"--run-scenario={raw}",
                            *args,
                            "--storage-net-node-addrs=127.0.0.1",
                            "--storage-net-node-port=" + endpoint.split(":")[-1],
                        ],
                        capture_output=True,
                        check=False,
                        timeout=50,
                        cwd=folder,
                    )
                else:
                    run.docker(
                        "create",
                        "--name",
                        java,
                        "--network",
                        network,
                        "-e",
                        "S3_ACCESS_KEY",
                        "-e",
                        "S3_SECRET_KEY",
                        "-e",
                        "SPT_LOG_DIR=/tmp/out",
                        "-e",
                        "SPT_JAVA_OPTS=-Xms64m -Xmx512m -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2",
                        run.IMAGE,
                        "--run-scenario=/tmp/scenario.js",
                        *args,
                        "--storage-net-node-addrs=" + name,
                        "--storage-net-node-port=8333",
                    )
                    run.docker("cp", raw, java + ":/tmp/scenario.js")
                    result = run.docker("start", "-a", java, check=False)
                    run.docker("cp", java + ":/tmp/out", folder, check=False)
                for secret in ("S3_ACCESS_KEY", "S3_SECRET_KEY"):
                    if native:
                        marker = os.environ[secret].encode()
                        assert marker not in result.stdout + result.stderr
                        for file in folder.glob("out/log/*/*"):
                            assert marker not in file.read_bytes()
                print(
                    "Native" if native else "Java",
                    "exit",
                    result.returncode,
                    flush=True,
                )
                if result.returncode:
                    raise RuntimeError("local S3 scenario failed")
                stats = [
                    next(csv.DictReader(f.open()))
                    for f in sorted(folder.glob("out/log/*/metrics.total.csv"))
                ]
                counters = [
                    (
                        s["OpType"],
                        int(s["CountSucc"]),
                        int(s["CountFail"]),
                        int(s["Size"]),
                    )
                    for s in stats
                ]
                print(counters, flush=True)
                assert sorted(counters) == [
                    ("CREATE", 17, 0, 17 * 4096),
                    ("READ", 43, 0, 43 * 4096),
                ]
                inventory = (
                    next(folder.glob("out/log/*/items.csv")).read_text().splitlines()
                )
                paths = [row.split(",")[0] for row in inventory]
                assert len(paths) == len(set(paths)) == 17
                assert all(key.startswith("/fixture/") for key in paths)
                payloads = {key: get(key) for key in paths}
                assert all(data and len(data) == 4096 for data in payloads.values())
                hashes.append(
                    (
                        {
                            key: hashlib.sha256(data).hexdigest()
                            for key, data in payloads.items()
                        },
                        sorted(inventory),
                    )
                )
                # A stale Java object must never mask a missing native write.
                for key in paths:
                    deleted = get(key, "DELETE")
                    assert deleted is not None and get(key) is None
            print(
                "Matching manifests:",
                hashes[0][1] == hashes[1][1],
                "matching payloads:",
                hashes[0][0] == hashes[1][0],
            )
            assert hashes[0] == hashes[1]
    finally:
        for container in (name, java):
            run.docker("rm", "-f", container, check=False)
        run.docker("network", "rm", network)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    check(parser.parse_args().binary.resolve(strict=True))
