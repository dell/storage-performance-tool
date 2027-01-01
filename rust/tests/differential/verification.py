"""Compare whole-object integrity runs of v5 and the native binary.

v5's own Go code generates each scenario and judges the files that an engine
left. The Java engine and the native one run the same scenario against the
loopback storage of `integrity.py`, which damages the same replies. At last
`spt run` does the whole run natively and must come to v5's verdict.
"""

import argparse
import concurrent.futures
import copy
import csv
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "rust/tests")]

import integrity  # noqa: E402
import listing  # noqa: E402
import run  # noqa: E402
from integrity import MANIFEST, SECRET, describe, flipped, inventory, sha, stored  # noqa: E402

STAMP = "20261229.120000.000"
# Values of one run that no other run repeats.
VOLATILE = {"timestamp", "node", "request_id", "hash_worker_seconds", "mean_worker_hash_mib_per_second",
            "time_to_first_request_seconds"}
CASES = {}


def case(name, code, args, objects=None, mode="", versioned=False, damage=None, items=None, unlike=None, **params):
    """`params` go to v5's generator, `args` are the same for `spt run`.
    `unlike` are the numbers of objects that v5 and the native binary leave
    unverified, where they differ on purpose, whether they hash the same, and
    which rows of the manifest the native binary has to leave."""
    CASES[name] = {"code": code, "args": args, "objects": objects or {}, "mode": mode, "versioned": versioned,
                   "damage": damage, "items": items, "unlike": unlike,
                   "params": {"Threads": 1, "Bucket": "fixture", "RunID": 77, "Label": "pair",
                              "BaseTimestamp": STAMP, "IntegrityMaxConsoleFailures": 20, **params}}


def writes(name, code, n, *args, **settings):
    case(name, code, ["write-verify", f"--object-count={n}", "--object-size=10KB", *args],
         WorkloadType="write-verify", ObjectCount=n, ObjectSize="10KB", **settings)


def reads(name, code, objects, *args, **settings):
    case(name, code, ["read-verify", *args], objects, WorkloadType="read-verify", **settings)


def every_kind(number, path, data, meta):
    """One reason after the other, by the number of the GET."""
    return [None, (flipped(data, -1), meta), (data[1:], meta), (data + b"+", meta), (data, {}), "broken",
            (data, describe(data, digest="00")), (data, describe(data, algorithm="md5")),
            (data, describe(data, version="2")), (data, describe(data, size=None)),
            (data, describe(data, size=str(len(data) + 1))), (b"", meta)][number % 12]


def layers(n):
    """Objects with old versions, some of them deleted last."""
    result = {}
    for i in range(n):
        old, new = os.urandom(50 + i), os.urandom(90 + i)
        held = [(f"a/+={i}", old, describe(old)), (f"b{i}", new, describe(new))]
        result[f"/fixture/d{i % 3}/o{i:03}"] = held + ([(f"c{i}", None, {})] if i % 4 == 0 else [])
    return result


def renamed(objects, prefix):
    return {path.replace("/fixture/", f"/fixture/{prefix}"): held for path, held in objects.items()}


ODD = ["a b", "a+b", "a&b=c", "\u00e9\u4e2d", "q\"uo'te", "a,b", "~t", "x//y", "<tag>", "\U0001f600", "\uffee"]

writes("clean", 0, 20)
writes("many-lanes", 0, 60, "--threads=8", Threads=8)
writes("cleanup", 0, 15, "--cleanup", versioned=True, Cleanup=True)
writes("deferred", 0, 10, "--defer-verification", DeferVerification=True)
writes("refused-writes", 0, 15, mode="refuse-some")
writes("damage", 20, 36, "--cleanup", damage=every_kind, Cleanup=True)
writes("broken-transfers", 1, 12, damage=lambda n, *_: "broken" if n % 3 == 0 else None)
writes("all-corrupt", 20, 5, damage=lambda n, path, data, meta: (data, {}))
reads("manifest", 0, stored(15), items=inventory)
reads("manifest-damage", 20, stored(24), items=inventory, damage=every_kind)
reads("manifest-versions", 0, {path: held for path, held in layers(9).items() if held[-1][1] is not None},
      items=inventory)
reads("manifest-missing-objects", 1, stored(6), items=lambda work, objects: inventory(
    work, {**objects, **stored(8)} | {path: held for path, held in objects.items()}))
reads("list", 0, stored(25))
reads("list-pages", 0, {f"/fixture/{i:05}": held for i in range(1200) for held in [[("", b"x", describe(b"x"))]]},
      "--threads=8", Threads=8)
reads("list-groups", 0, renamed(stored(9), "a/") | renamed(stored(7), "b/") | renamed(stored(5), "c/") | stored(3),
      "--threads=2", Threads=2)
reads("list-divided", 0, renamed(stored(9), "a/") | renamed(stored(7), "b/") | renamed(stored(5), "c/"),
      "--threads=2", Threads=2)
reads("list-prefix", 0, renamed(stored(9), "p/") | stored(4), "--prefix=p/", "--object-count=5", Prefix="p/",
      ObjectCount=5)
reads("list-current", 0, layers(12))
reads("list-versions", 0, layers(12), "--versions=all", Versions="all")
reads("list-odd-keys", 0, {f"/fixture/{key}": [("", key.encode(), describe(key.encode()))] for key in ODD})
reads("list-damage", 20, stored(24), damage=every_kind)
reads("list-nothing", 1, {})
reads("list-nothing-allowed", 0, {}, "--allow-empty-selection", AllowEmptySelection=True)
reads("list-fails", 1, stored(5), mode=lambda number, query, text: 403)
# v5 calls all of these right.
reads("another-version", 1, {path: held for path, held in layers(9).items() if held[-1][1] is not None},
      items=inventory, mode="latest", unlike=(0, 6, True, lambda key, version: version.startswith("a/")))
reads("another-size", 1, stored(6), items=inventory, unlike=(0, 1, True, lambda key, version: key == "o001"),
      damage=lambda n, path, data, meta: (data[1:], describe(data[1:])) if n == 2 else None)
# v5 does not escape the percent sign, and asks for the object "a/b".
reads("percent-sign", 0, {"/fixture/a%2Fb": [("", b"x", describe(b"x"))]}, unlike=(1, 0, False, lambda key, version: False))


# So that every run writes the same objects.
NAMING = {"item-naming-seed": 5, "item-naming-type": "serial", "item-naming-radix": 10}


def held(server):
    return {path: [(version, sha(data or b""), meta) for version, data, meta in versions]
            for path, versions in server.objects.items()}


class Pair:
    """The runs of one case."""

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def go(self, test, directory, job):
        (directory / "job.json").write_text(json.dumps(job))
        result = subprocess.run([self.options.helper, "-test.run", f"^{test}$"], capture_output=True, text=True,
                                check=False, env={**os.environ, "DIR": str(directory)}, cwd=directory, timeout=60)
        assert result.returncode == 0, result.stdout + result.stderr

    def storage(self, native=True):
        case = self.case
        server = integrity.Server(copy.deepcopy(case["objects"]), case["mode"], case["versioned"], case["damage"],
                                  listing.Storage, self.options.gateway)
        server.sorts = native
        return server

    def engine(self, native):
        """Run v5's scenario, and let v5 judge what is left."""
        directory = self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        home = directory / "out" if native else Path("/tmp/out")
        staged = directory / "staged" if native else Path("/tmp/staged")
        job = {"Params": self.case["params"], "Staged": str(staged / "verify-input.csv")}
        if self.case["items"]:
            job["Params"] = {**job["Params"], "ItemsFile": str(self.case["items"](directory, self.case["objects"]))}
        self.go("TestGenerate", directory, job)
        script = directory / "scenario.js"
        with self.storage(native) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", f"--storage-net-node-addrs={self.options.gateway}",
                    f"--storage-net-node-port={server.server_port}", "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={SECRET}", "--storage-auth-version=4",
                    *(f"--{name}={value}" for name, value in NAMING.items())]
            try:
                code = self.native(home, script, args) if native else self.java(directory, script, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
            left, stored = held(server), dict(server.stored)
            requests = dict(server.count)
        steps = sorted(path for path in (directory / "out/log").iterdir() if path.name.startswith("pair-"))
        results = directory / "results"
        results.mkdir()
        (results / "index.json").write_text("{}")
        for step in steps:
            for path in step.iterdir():
                shutil.copy(path, results / f"{step.name}.{path.name}")
        self.go("TestFinalize", directory, {**job, "Observed": [step.name for step in steps]})
        outcome = json.loads((directory / "outcome.json").read_text())
        return {"engine failed": code != 0, "requests": requests, "objects left": left, "objects stored": stored,
                "verdict": verdict(outcome),
                # v5 does not always write its failures in the order of the requests.
                "samples": sorted(({k: v for k, v in s.items() if k != "RequestID"} for s in outcome["Samples"] or []),
                                  key=lambda sample: sorted(sample.items())),
                "steps": {step.name: evidence(step) for step in steps},
                "results": {path.name: content(path) for path in results.iterdir()
                            if not path.name.startswith("pair-") and path.name != "index.json"}}

    def native(self, home, script, args):
        result = subprocess.run([self.options.binary, "engine", "--log-dir", home, f"--run-scenario={script}", *args],
                                capture_output=True, check=False, timeout=60, cwd=script.parent,
                                env={"HOME": str(script.parent), "PATH": os.defpath})
        self.output = (result.stdout + result.stderr).decode()
        return result.returncode

    def java(self, directory, script, args):
        name = f"{self.options.network}-{self.name}"
        try:
            run.docker("create", "--pull=never", "--name", name, "--network", self.options.network, "-e",
                       "SPT_LOG_DIR=/tmp/out", "-e",
                       "SPT_JAVA_OPTS=-Xms64m -Xmx512m -XX:-AlwaysPreTouch -XX:ActiveProcessorCount=2",
                       run.IMAGE, "--run-scenario=/tmp/scenario.js", *args)
            for path in (script, *(directory / "staged").iterdir()):
                path.chmod(0o644)
            script.parent.chmod(0o755), (directory / "staged").chmod(0o755)
            run.docker("cp", script, f"{name}:/tmp/scenario.js")
            run.docker("cp", directory / "staged", f"{name}:/tmp/staged")
            result = run.docker("start", "-a", name, check=False)
            self.output = (result.stdout + result.stderr).decode()
            run.docker("cp", f"{name}:/tmp/out", directory)
            return result.returncode
        finally:
            run.docker("rm", "-f", name, check=False)

    def whole(self):
        """The same run with the native `spt run`."""
        case, directory = self.case, self.work / "run"
        directory.mkdir()
        args = [arg if arg != "--threads=1" else "" for arg in case["args"]]
        if not any(arg.startswith("--threads") for arg in args):
            args.append("--threads=1")
        if case["params"]["WorkloadType"] == "write-verify":
            args.append("--prefix-shards=0")  # v5's CLI adds them outside of its scenario.
        args += [f"--engine-override={name.replace('-', '.')}={value}" for name, value in NAMING.items()]
        if case["items"]:
            args.append(f"--items-file={case['items'](directory, case['objects'])}")
        with self.storage() as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            try:
                result = subprocess.run(
                    [self.options.binary, "run", *args, "--headless", "-b", "fixture", "-e",
                     f"http://{self.options.gateway}:{server.server_port}", "--log-dir", directory / "out"],
                    capture_output=True, check=False, timeout=60, cwd=directory,
                    env={"HOME": str(directory), "PATH": os.defpath, "S3_ACCESS_KEY": "fixture",
                         "S3_SECRET_KEY": SECRET})
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        self.output = (result.stdout + result.stderr).decode()
        root = directory / "out"
        index = json.loads((root / "index.json").read_text())
        files = {path.name: content(path) for path in root.iterdir()
                 if path.is_file() and path.name not in ("index.json", "spt_out_results_summary.txt")}
        assert {f["name"] for f in index["runFiles"]} == set(files), index
        # v5 writes them too, but not in the function that is compared here.
        for name in integrity.DESCRIPTION:
            del files[name]
        return result.returncode, {"verdict": verdict(index["integrity"]), "objects left": held(server),
                                   "objects stored": server.stored, "files": self.portable(files)}

    def portable(self, files):
        """The files of a run without the names that only it has."""
        own = {"step", "run_id", "producer_id"}

        def strip(value):
            if isinstance(value, dict):
                return {k: v for k, v in value.items() if k not in own}
            if isinstance(value, str):
                return list(csv.reader(value.splitlines()))
            return value and sorted([field for field in row if field[0] not in own] for row in value)
        return {name: strip(value) for name, value in files.items()}


def verdict(summary):
    """The counts of an integrity summary, whoever wrote it."""
    kept = {key: value for key, value in summary.items() if key not in ("digest_performance", "Samples", "Error")}
    kept["finalization_error"] = bool(summary.get("Error") or summary.get("finalization_error"))
    digests = summary["digest_performance"]
    kept["hashed"] = [digests.get(key) for key in ("objects", "bytes", "additional_payload_passes")]
    kept["phases"] = [(phase["phase"], phase["objects"], phase["bytes"]) for phase in digests.get("phases") or []]
    return kept


def content(path):
    """A file without what differs between any two runs."""
    text = path.read_text()
    uncommitted = not path.with_name(path.name.removesuffix(".csv") + ".complete.json").exists()
    if text == ",".join(MANIFEST) + "\n" and path.name.endswith("verify-input.csv") and uncommitted:
        return None  # v5 creates it before the first page.
    if path.suffix == ".json":
        return json.loads(text)
    if path.suffix != ".csv" or text.startswith(",".join(MANIFEST)):
        return text
    return sorted([(name, value) for name, value in row.items() if name not in VOLATILE]
                  for row in csv.DictReader(text.splitlines()))


def evidence(step):
    found = {path.name: content(path) for path in sorted(step.iterdir())
             if re.fullmatch(r"(written|verified|verify-input)\.(csv|complete\.json)|integrity\.[a-z]+\.csv", path.name)}
    totals = step / "metrics.total.csv"
    if totals.exists():
        with totals.open(newline="") as f:
            found["totals"] = [[row[key] for key in ("OpType", "CountSucc", "CountFail", "CountCorrupt", "Size")]
                               for row in csv.DictReader(f)]
    return found


def differences(a, b, path=""):
    if isinstance(a, dict) and isinstance(b, dict):
        for key in sorted({*a, *b}, key=str):
            yield from differences(a.get(key), b.get(key), f"{path}/{key}")
    elif isinstance(a, list) and isinstance(b, list) and len(a) == len(b) and path == "/samples":
        for i, (left, right) in enumerate(zip(a, b)):
            yield from differences(left, right, f"{path}/{i}")
    elif a != b:
        yield path, f"{path}: Java {a!r:.600} native {b!r:.600}"


def intended(same_hashing):
    """Where a run differs that has not verified the same objects."""
    record = [f"verified.complete.json/{name}" for name in (
        "manifest_bytes", "manifest_sha256", "selected_record_count", "source_record_count", "unique_record_count")]
    hashing = [] if same_hashing else ["integrity.performance.csv"]
    counts = ["remaining_count", "verified_count"] + ([] if same_hashing else ["hashed", "phases"])
    return {f"/verdict/{name}" for name in counts} | {"/results/verify-remaining.csv", "/steps/STEP/totals"} | {
        f"/{place}/{name}" for place in ("results", "steps/STEP") for name in ["verified.csv", *record, *hashing]}


def divided(java, native, unverified):
    """Whether the native manifests divide v5's selection as they have to."""
    def rows(results, name):
        return {tuple(row) for row in csv.reader(results.get(name, "").splitlines()[1:])}
    selection = rows(java, "verify-input.csv")
    remaining = {row for row in selection if unverified(row[1], row[3])}
    return (selection == rows(native, "verify-input.csv") and remaining == rows(native, "verify-remaining.csv")
            and selection - remaining == rows(native, "verified.csv"))


def whole_content(native):
    """Whether what the run hashed is exactly what it verified."""
    sizes = [int(row["size"]) for row in csv.DictReader(native["results"]["verified.csv"].splitlines())]
    return native["verdict"]["hashed"][:2] == [len(sizes), sum(sizes)]


def restore_pages(java):
    """v5 passes a LIST operation on for the next page before it counts the
    current one (`LoadStepContextImpl`), and sometimes loses a page that way.
    What it selected shows how many objects it really listed."""
    listed = len(java["results"]["verify-input.csv"].splitlines()) - 1
    for step in java["steps"].values():
        for row in step.get("totals", []):
            if row[0] == "LIST" and int(row[1]) < listed:
                row[1] = str(listed)


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    code, whole = pair.whole()
    if native["engine failed"] and not java["engine failed"] and name == "all-corrupt":
        native["engine failed"] = False  # v5 leaves a step without any success to its CLI.
    if name == "list-pages":
        restore_pages(java)
    found = dict(differences(java, native))
    if pair.case["unlike"]:
        left, right, same_hashing, unverified = pair.case["unlike"]
        counts = [(v["remaining_count"], v["corrupt_count"], v["complete"]) for v in (java["verdict"], native["verdict"])]
        places = {re.sub(r"pair-[0-9.-]+-verify", "STEP", place) for place in found}
        operations = [[(op, int(good) + int(bad), damaged) for step in run["steps"].values()
                       for op, good, bad, damaged, _ in step["totals"]] for run in (java, native)]
        if (counts == [(left, 0, True), (right, 0, True)] and places == intended(same_hashing)
                and operations[0] == operations[1] and divided(java["results"], native["results"], unverified)
                and (same_hashing or whole_content(native))):
            found = {}
    found = list(found.values())
    # `spt run` does all of it as the native engine and v5's CLI together.
    parts = {"verdict": native["verdict"], "objects left": native["objects left"],
             "objects stored": native["objects stored"], "files": pair.portable(native["results"])}
    found += [text.replace("Java", "in parts") for _, text in differences(parts, whole, "spt run")]
    if code != pair.case["code"]:
        found.append(f"spt run: exit code {code}")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:], "run: " + pair.output[-3000:]]
    return found


def main(cases, compare, description):
    parser = argparse.ArgumentParser(description=description.splitlines()[0])
    parser.add_argument("binary", type=Path)
    parser.add_argument("cases", nargs="*", help=", ".join(cases))
    parser.add_argument("--jobs", type=int, default=6)
    parser.add_argument("--verbose", action="store_true")
    options = parser.parse_args()
    if not __debug__:
        parser.error("run with Python assertions enabled")
    options.binary = options.binary.resolve(strict=True)
    options.network = "spt-integrity-pair-" + secrets.token_hex(4)
    failed = []
    with tempfile.TemporaryDirectory(prefix="spt-integrity-pair-") as directory:
        top = Path(directory)
        overlay, options.helper = top / "overlay.json", top / "v5"
        overlay.write_text(json.dumps({"Replace": {
            str(ROOT / "cli/internal/nativecheck/integrity_test.go"):
                str(Path(__file__).parent / "fixtures/verification_test.go")}}))
        subprocess.run(["go", "test", "-c", "-vet=off", "-overlay", overlay, "-o", options.helper,
                        "./internal/nativecheck"], cwd=ROOT / "cli", check=True)
        # Internal, so that the containers reach this host and nothing else.
        run.docker("network", "create", "--internal", options.network)
        try:
            options.gateway = run.docker("network", "inspect", options.network, "--format",
                                         "{{(index .IPAM.Config 0).Gateway}}").stdout.decode().strip()
            with concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
                jobs = {pool.submit(compare, options, name, top): name for name in options.cases or cases}
                for job in concurrent.futures.as_completed(jobs):
                    try:
                        found = job.result()
                    except Exception:  # Report every case, then fail.
                        found = [traceback.format_exc()]
                    failed += [jobs[job]] if found else []
                    print(f"{jobs[job]}: {'DIFFERENT' if found else 'same'}", *found, sep="\n  ", flush=True)
        finally:
            run.docker("network", "rm", options.network, check=False)
    if failed:
        raise SystemExit(f"{len(failed)} cases differ: {', '.join(sorted(failed))}")


if __name__ == "__main__":
    main(CASES, compare, __doc__)
