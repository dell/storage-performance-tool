"""Compare steps of v5 and the native binary that work on Iceberg tables in S3 Tables.

Both engines run the same script with `storage.driver.type=s3-tables` against a
small service of this host. They have to ask the same of it, leave tables with
the same columns, and count the same operations.

Three things differ on purpose. v5 puts a table with its own file in the place of
the one before, and the native binary appends the file. v5 names the tables of a
catalog `ns-0` and `tbl-0`, which AWS refuses, so the native binary has `ns_0` and
`tbl_0`. And v5 writes a line of zeros before the metrics of each step.
"""

import collections
import copy
import csv
import json
import re
import threading
from pathlib import Path

import verification

import table_service

CASES = {}


def step(mode, name=None, count=1, op="create", threads=1, **settings):
    settings = {"targetFileSizeBytes": 100000, "namespaceCount": 3, "tablesPerNamespace": 4, "compactionPollIntervalMs": 100,
                "totalIngestBytes": 1200000, "tableName": "spt_bench"} | settings
    return {"storage": {"driver": {"limit": {"concurrency": threads}}, "s3tables": settings | {"opMode": mode}},
            "load": {"op": {"type": op, "limit": {"count": count}}, "step": {"id": f"pair-{name or mode}"}}}


def case(name, *steps, mode=None, fails=False, files=None):
    """`files` is how many data files the table of v5 and the native one have in the end, and `fails` whether nothing succeeds."""
    CASES[name] = {"steps": steps, "mode": mode or {}, "fails": fails, "files": files}


MADE = step("provision", op="noop")
NAMED = {"bucket": "b-1", "namespace": "n_1", "tableName": "t_1"}
case("provision", MADE)
case("provision-again", MADE, step("provision", "again", 2, "noop"))
case("provision-names", step("provision", op="noop", **NAMED), mode={"there": ["b-1", "b-12"]})
case("provision-refused", MADE, mode={"replies": {("CreateNamespace", None): 403}}, fails=True)
case("seed", MADE, step("catalogSeed", count=12, threads=4))
case("seed-some", MADE, step("catalogSeed", count=7, namespaceCount=5, tablesPerNamespace=2))
case("catalog", MADE, step("catalogSeed", count=12), step("tableCatalog", count=400, threads=2))
# A table whose place v5 knows, as the service tells it only with the metadata.
case("write", MADE, step("tableWrite", count=4), mode={"first": True}, files=(1, 4))
case("write-many", MADE, step("tableWrite", count=12, threads=4), mode={"first": True}, files=(1, 12))
case("compaction", MADE, step("tableWrite", count=12), step("tableCompactionPoll", op="noop"), mode={"first": True}, files=(1, 12))


class Pair(verification.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def engine(self, native):
        directory = self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        script = directory / "scenario.js"
        script.write_text("".join(f"Load.config({json.dumps(one)}).run();\n" for one in self.case["steps"]))
        with table_service.Server({}, copy.deepcopy(self.case["mode"]), False, None, table_service.Service, self.options.gateway) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3-tables", f"--storage-net-node-addrs={self.options.gateway}",
                    f"--storage-net-node-port={server.server_port}", "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={verification.SECRET}", "--storage-auth-version=4"]
            try:
                home = directory / "out" if native else Path("/tmp/out")
                code = self.native(home, script, args) if native else self.java(directory, script, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        steps = sorted(path for path in (directory / "out/log").iterdir() if path.name.startswith("pair-"))
        return {"failed": code != 0, **asked(server), "tables": left(server), "steps": {path.name: results(path) for path in steps}}


def native_name(value):
    return json.loads(re.sub(r'"(ns|tbl)-(\d+)"', r'"\1_\2"', json.dumps(value, sort_keys=True)))


def asked(server):
    """What the calls were about. How often a writer asks for a table and commits to it is up to the conflicts, and how
    often somebody looks after a compaction up to the time it takes."""
    calls = [(name, given, query, body) for name, given, query, body, _ in server.calls]
    fixed = [call for call in calls if call[0] in ("CreateTableBucket", "CreateNamespace", "CreateTable", "PutTableMaintenanceConfiguration")]
    catalog = [call for call in calls if call[0] in ("GetTable", "ListTables")]
    written = collections.Counter(path.rsplit(".", 1)[1] for method, path, _ in server.files if method == "PUT")
    return {"calls": sorted(map(json.dumps, native_name(fixed))), "data files": written["parquet"],
            "calls of the catalog": len(catalog), "kinds of them": sorted({json.dumps(call) for call in native_name(catalog)})}


def left(server):
    """The tables, and what their metadata says."""
    found = {}
    for bucket, spaces in native_name({bucket: {space: list(tables) for space, tables in spaces.items()}
                                       for bucket, spaces in server.buckets.items()}).items():
        found[bucket] = {space: sorted(tables) for space, tables in spaces.items()}
    for spaces in server.buckets.values():
        for tables in spaces.values():
            for name, table in tables.items():
                if table.commits:
                    about = table_service.Iceberg(server.objects, table.metadata)
                    schema = about.metadata["schemas"][-1]  # v5 does not say which one is the current one.
                    found[name] = {"commits": len(table.commits), "files": len(about.files), "columns": schema["fields"],
                                   "maintenance": table.maintenance, "format": {file["file_format"] for file in about.files},
                                   "version": about.metadata["format-version"]}
    return found


def results(step):
    (row, *others) = csv.DictReader((step / "metrics.total.csv").open(newline=""))
    assert not others, others
    lines = (step / "tables.metrics.log").read_text().splitlines()
    assert lines[:-1] == [re.sub(r"=\d+", "=0", lines[0])] * (len(lines) - 1), lines
    metrics = dict(part.split("=") for part in lines[-1].split(","))
    spent = int(metrics["compaction_complete_ms"]) - int(metrics["compaction_start_ms"])
    assert spent == int(metrics["compaction_duration_ms"]), metrics
    return {"files": sorted(path.name for path in step.iterdir() if path.name not in (
                # Only v5 needs the first one for its libraries, and only the native binary always leaves the others.
                "3rdparty.log", "custody.json", "custody.node-000.json")),
            "row": [row[key] for key in ("OpType", "Concurrency", "NodeCount", "CountSucc", "CountFail")],
            "metrics": list(metrics), "compacted": spent > 0}


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    found = []
    for name, step in java["steps"].items():
        # v5 writes this only for some operations.
        if "operation.lifecycle.csv" not in step["files"]:
            other = native["steps"][name]
            other["files"] = [file for file in other["files"] if not file.startswith("operation.lifecycle.")]
    # v5 leaves a step without any success to its CLI.
    if (java.pop("failed"), native.pop("failed")) != (False, pair.case["fails"]):
        found.append("the exit codes are others")
    if pair.case["files"]:
        files = tuple(run["tables"]["spt_bench"].pop("files") for run in (java, native))
        if files != pair.case["files"]:
            found.append(f"{files} files in the tables instead of {pair.case['files']}")
    found += [text for _, text in verification.differences(java, native)]
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
