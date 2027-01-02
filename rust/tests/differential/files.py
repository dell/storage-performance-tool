"""Compare how v5 and the native binary create, read and delete files.

Both engines run the same script, each in a directory of its own. They have to
leave the same files with the same bytes, list the same items, and count the
same operations. v5 runs in a container without a network.
"""

import argparse
import concurrent.futures
import csv
import hashlib
import json
import os
import subprocess
import tempfile
import traceback
from pathlib import Path

import run

SERIAL = {"type": "serial", "seed": 5, "radix": 10}
CASES = {}


def step(op, name=None, out=None, listed=None, path=None, found=None, size="10KB", count=0, naming=None, threads=2, **more):
    """`out` and `listed` are names of lists, `path` is a directory for new files and `found` one with others."""
    item = {"data": {"size": size}, "naming": SERIAL | (naming or {})}
    if out:
        item["output"] = {"file": f"HOME/{out}.csv"}
    if path is not None:
        item.setdefault("output", {})["path"] = path
    if listed:
        item["input"] = {"file": f"HOME/{listed}.csv"}
    if found:
        item["input"] = {"path": found}
    return {"item": item, "load": {"op": {"type": op, "limit": {"count": count}, **more}, "step": {"id": name or op}},
            "storage": {"driver": {"type": "fs", "limit": {"concurrency": threads}}}}


def case(name, *steps, fails=False):
    """A script with these steps."""
    script = "".join(f"Load.config({json.dumps(one)}).run();\n" for one in steps)
    CASES[name] = {"script": script, "fails": fails}


def pipeline(name, *loads):
    """A step that creates files and then does this with them."""
    common = step("create", "chain", path=DATA)
    del common["load"]["op"]
    loads = [{"load": {"op": {"type": "create", "limit": {"count": 9}}}}, *({"load": {"op": {"type": op}}} for op in loads)]
    script = f"PipelineLoad.config({json.dumps(common)})" + "".join(f".append({json.dumps(load)})" for load in loads)
    CASES[name] = {"script": f"{script}.run();\n", "fails": False}


DATA = "HOME/data"
case("create", step("create", path=f"{DATA}/a/b", count=7, out="made"))
for size in ("0", "1", "4095", "1MB", "3000KB"):
    case(f"create-{size}", step("create", path=DATA, count=3, size=size, out="made"))
case("names", step("create", path=f"{DATA}/", count=5, out="made", naming={"prefix": "x/y-", "length": 6}))
case("other-data", step("create", path=DATA, count=3) | {"item": {
    "data": {"size": "100KB", "input": {"seed": "7a42d9c483244167"}}, "naming": SERIAL, "output": {"path": DATA}}})
case("read", step("create", path=DATA, count=6, out="made"), step("read", listed="made", out="read"))
case("read-again", step("create", path=DATA, count=3, out="made"), step("read", listed="made", count=10, recycle={"mode": True}))
case("noop", step("create", path=DATA, count=6, out="made"), step("noop", listed="made"))
case("delete", step("create", path=DATA, count=6, out="made"), step("delete", listed="made"))
# Of these, a single lane does one after the other.
case("read-what-is-gone", step("create", path=DATA, count=6, out="made", threads=1), step("delete", listed="made", count=2, threads=1),
     step("read", listed="made", out="read"))
case("delete-what-is-gone", step("create", path=DATA, count=4, out="made", threads=1), step("delete", "first", listed="made", count=3, threads=1),
     step("delete", "second", listed="made", out="gone"))
case("copy-the-names", step("create", "one", path=f"{DATA}/one", count=4, out="made", naming={"prefix": "d/"}),
     step("create", "two", path=f"{DATA}/two", listed="made", out="again"))
case("overwrite", step("create", "one", path=DATA, count=4, size="20KB"), step("create", "two", path=DATA, count=3, size="5KB"))
below = step("create", "below", path=f"{DATA}/below", count=2)
case("find-files", step("create", path=DATA, count=6), below, step("read", found=DATA, out="read"), step("delete", found=f"{DATA}/"))
case("find-some-files", step("create", "one", path=DATA, count=6, naming={"prefix": "a-"}), step("create", "two", path=DATA, count=6),
     step("read", found=DATA, out="read", naming={"prefix": "a-"}))
case("copy-files", step("create", "one", path=DATA, count=6, out="made"), below,
     step("create", "two", path=f"{DATA}/copies/new", found=DATA, out="copied"))
case("numbered-directories", step("create", path=f"{DATA}/${{this.last() + 2}}%{{5}}", count=6, threads=1, out="made"))
case("not-a-directory", step("create", "one", path=DATA, count=1, size="1"), step("create", "two", path=f"{DATA}/6", count=3),
     fails=True)
pipeline("create-and-read", "read")
pipeline("create-read-and-delete", "read", "delete")


def execute(binary, work, name):
    home = str(work / "out") if binary else "/tmp/out"
    script = work / "scenario.js"
    script.write_text(CASES[name]["script"].replace("HOME", home))
    script.chmod(0o644)
    if not binary:
        return run.java(work, ["--run-scenario=/tmp/scenario.js"])
    return subprocess.run([binary, "engine", "--log-dir", home, f"--run-scenario={script}"], cwd=work, capture_output=True,
                          env={"PATH": os.defpath, "HOME": str(work)}, timeout=60, check=False)


def describe(work, home):
    """What an engine has left, without what any two runs differ in."""
    out = work / "out"
    # A copied name keeps the whole path of its file.
    name = lambda path: str(path.relative_to(data)).replace(home.strip("/"), "HOME")
    data = out / "data"
    found = {"files": {name(path): (path.stat().st_size, hashlib.sha256(path.read_bytes()).hexdigest())
                       for path in sorted(data.rglob("*")) if path.is_file()},
             "empty directories": sorted(name(path) for path in data.rglob("*") if path.is_dir() and not any(path.iterdir()))}
    for path in sorted(out.glob("*.csv")):
        found[path.name] = sorted(line.replace(home, "HOME") for line in path.read_text().splitlines())
    for path in sorted(out.glob("log/*/metrics.total.csv")):
        with path.open(newline="") as f:
            found[path.parent.name] = [{key: row[key] for key in ("OpType", "Concurrency", "CountSucc", "CountFail", "Size")}
                                       for row in csv.DictReader(f)]
    return found


def compare(binary, name, top, verbose):
    sides = []
    for side in ("java", "native"):
        work = top / f"{name}-{side}"
        work.mkdir()
        native = side == "native"
        result = execute(binary if native else None, work, name)
        sides.append((describe(work, str(work / "out") if native else "/tmp/out"), (result.stdout + result.stderr).decode()))
        # A step without successes fails only in the native engine.
        if (result.returncode != 0) != (native and CASES[name]["fails"]):
            sides[-1][0]["exit code"] = result.returncode
    (java, java_output), (native, native_output) = sides
    found = [f"{key}: Java {java.get(key)!r}, native {native.get(key)!r}" for key in sorted(java.keys() | native.keys())
             if java.get(key) != native.get(key)]
    assert any(isinstance(value, list) and value and isinstance(value[0], dict) for value in java.values()), "no step of v5 ended"
    if found and verbose:
        found += ["Java: " + java_output[-2000:], "native: " + native_output[-2000:]]
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("binary", type=Path)
    parser.add_argument("cases", nargs="*", help=", ".join(CASES))
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--verbose", action="store_true")
    options = parser.parse_args()
    binary, failed = options.binary.resolve(strict=True), []
    with tempfile.TemporaryDirectory(prefix="spt-files-pair-") as top, concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
        jobs = {pool.submit(compare, binary, name, Path(top), options.verbose): name for name in options.cases or CASES}
        for job in concurrent.futures.as_completed(jobs):
            try:
                found = job.result()
            except Exception:  # Report every case, then fail.
                found = [traceback.format_exc()]
            failed += [jobs[job]] if found else []
            print(f"{jobs[job]}: {'DIFFERENT' if found else 'same'}", *found, sep="\n  ", flush=True)
    if failed:
        raise SystemExit(f"{len(failed)} cases differ: {', '.join(sorted(failed))}")


if __name__ == "__main__":
    main()
