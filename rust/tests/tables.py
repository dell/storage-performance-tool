"""Steps of the s3-tables driver against a small service with both APIs, whose tables this reads as Iceberg does."""

import copy
import csv
import json
import re
import time
from collections import Counter

import integrity
import table_service
from integrity import fleet
from table_service import ARN, Iceberg

NAMES = ("snapshot_commit_retries", "compaction_start_ms", "compaction_complete_ms", "compaction_duration_ms",
         "compaction_files_before", "compaction_files_after")


class Run(integrity.Run):
    service, driver = table_service.Server, "s3-tables"

    def __init__(self, *args, handler=table_service.Service, **settings):
        super().__init__(*args, handler=handler, **settings)
        self.calls, self.files = self.server.calls, self.server.files
        # AWS wants the path of a request encoded once more in its signature.
        assert all(encoded for *_, encoded in self.calls), self.calls

    def said(self, name="messages.log", step=-1):
        return (self.steps[step] / name).read_text()

    def done(self, step=-1):
        """Successes, failures and bytes."""
        return tuple(self.total(column, step) for column in ("CountSucc", "CountFail", "Size"))

    def metrics(self, step=-1, name="tables.metrics.log"):
        (line,) = self.said(name, step).splitlines()
        found = dict(part.split("=") for part in line.split(","))
        assert tuple(found) == NAMES, line
        return [int(value) for value in found.values()]

    def table(self, name="spt-bench", namespace="default", bucket="spt-tables"):
        return self.server.buckets[bucket][namespace][name]

    def iceberg(self, **names):
        return Iceberg(self.objects, self.table(**names).metadata)


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def step(mode, n, *args, op=None, threads=4, **settings):
    op = op or ("noop" if mode in ("provision", "tableCompactionPoll") else "create")
    settings = {"commitFreqMs": 0, "targetFileSizeBytes": 100000, "compactionPollIntervalMs": 50} | settings
    return ["engine", f"--load-op-type={op}", f"--load-step-id={mode}", "--run-id=77", f"--load-op-limit-count={n}",
            f"--storage-driver-limit-concurrency={threads}", "--output-metrics-average-period=0",
            f"--storage-s3tables-opMode={mode}", *(f"--storage-s3tables-{name}={value}" for name, value in settings.items()), *args]


def made(**more):
    """A service that has the default table."""
    return {"there": ["spt-tables"], "tables": [("spt-tables", "default", "spt-bench")], **more}


@case
def a_table_is_made_once(run, work):
    names = {"bucket": "b-1", "namespace": "n_1", "tableName": "t_1"}
    for mode in {}, {"there": ["a", "b-1", "b-12"], "page": 1}:
        r = run(step("provision", 1, threads=1, **names), mode=mode)
        assert r.code == 0 and r.done() == (1, 0, 0) and not r.files, r.output
        asked = ["CreateTableBucket", "CreateNamespace", "CreateTable"]
        if mode:
            asked[1:1] = ["ListTableBuckets"]
        assert [name for name, *_ in r.calls] == asked, r.calls
        for name, given, _, body, _ in r.calls[-2:]:
            assert given[0] == ARN + "b-1", (name, given)
        assert list(r.server.buckets["b-1"]["n_1"]) == ["t_1"], r.server.buckets
    r = run(step("provision", 3, threads=1, **names))
    assert r.code == 0 and r.done() == (3, 0, 0) and len(r.server.buckets["b-1"]["n_1"]) == 1, r.output
    r = run(step("provision", 1, **names), mode={"replies": {("CreateNamespace", None): 403}})
    assert r.code == 1 and "CreateNamespace: HTTP 403" in r.said("errors.log") and not r.count["CreateTable"], r.said("errors.log")
    r = run(step("provision", 1, **names | {"tableName": "t-1"}), mode={"replies": {("CreateTable", None): 400}})
    assert r.code == 1 and "AWS allows only lowercase letters, digits and underscores in t-1" in r.said("errors.log"), r.said("errors.log")


def checked(r, files, commits=None):
    """The table, after as many of the files of 100000 bytes were appended."""
    table, found = r.table(), r.iceberg()
    put = {path: size for method, path, size in r.files if method == "PUT" and path.endswith(".parquet")}
    listed = {file["file_path"]: (file["file_size_in_bytes"], file["record_count"]) for file in found.files}
    assert len(found.files) == len(listed) == files, (len(found.files), files)
    assert len(table.commits) == (commits or files), table.commits
    for uri, (size, rows) in listed.items():
        assert uri.startswith(f"{table.warehouse}/data/") and put[f"/{uri[5:]}"] == size, uri
        data = r.objects[f"/{uri[5:]}"]
        assert len(data) == size and data[:4] == data[-4:] == b"PAR1" and abs(size - 100000) < 200 and rows > 1000, (size, rows)
    about, now = found.metadata, found.snapshot
    sizes, rows = (sum(one[i] for one in listed.values()) for i in range(2))
    for kind, of in ("summary", now["summary"]), ("totals", {}):
        if of:
            assert (of["operation"], of["total-data-files"], of["total-files-size"], of["total-records"]) == (
                "append", str(files), str(sizes), str(rows)), (kind, of)
    assert about["last-sequence-number"] == now["sequence-number"] == about["snapshots"][-1]["sequence-number"]
    assert about["refs"] == {"main": {"snapshot-id": now["snapshot-id"], "type": "branch"}}, about["refs"]
    for before, after in zip(about["snapshots"], about["snapshots"][1:]):
        assert after["parent-snapshot-id"] == before["snapshot-id"] and after["sequence-number"] == before["sequence-number"] + 1
    places = [one["metadata-file"] for one in about.get("metadata-log", ())] + [table.metadata]
    assert places[-len(table.commits):] == table.commits[-len(places):], places
    return found


@case
def writers_append_their_files(run, work):
    for first in False, True:
        r = run(step("tableWrite", 12), mode=made(first=first))
        assert r.code == 0 and r.done()[:2] == (12, 0), (r.output, r.said("errors.log"))
        found = checked(r, 12)
        # Only what other writers of the run did at the same time is in the way.
        assert r.metrics() == [r.count["UpdateTableMetadataLocation"] - 12, 0, 0, 0, 0, 0], r.said("tables.metrics.log")
        assert r.done()[2] == sum(file["file_size_in_bytes"] for file in found.files), r.done()
        assert len(found.metadata["snapshots"]) == 12 and found.metadata.get("properties", {}).get("owner") == ("fixture" if first else None)
        row = next(csv.DictReader(r.said("metrics.total.csv").splitlines()))
        assert row["OpType"] == "CREATE" and 0 < float(row["LatencyAvg[us]"]) <= float(row["DurationAvg[us]"]), row
        # The table goes on from there.
        again = run(step("tableWrite", 5, threads=1), mode=made(like=r.server))
        again.files += r.files
        assert again.code == 0 and again.metrics()[0] == 0 and checked(again, 17, 17), again.output
    # A limit counts what the files have, not the size that objects would get.
    r = run(step("tableWrite", 0, "--item-data-size=0", "--load-step-limit-size=450000", threads=1, commitFreqMs=100), mode=made())
    assert r.code == 0 and 5 <= r.done()[0] < 10 and r.done()[1] == 0 and r.done()[2] >= 450000, (r.output, r.done())


@case
def a_conflict_repeats_only_the_commit(run, work):
    r = run(step("tableWrite", 6, threads=1), mode=made(replies={("UpdateTableMetadataLocation", n): 409 for n in (1, 2, 5)}))
    assert r.code == 0 and r.done()[:2] == (6, 0) and r.metrics()[0] == 3, (r.output, r.said("tables.metrics.log"))
    checked(r, 6)
    names = Counter(path.rsplit("/", 1)[1].split("-")[0] if path.endswith(".avro") else path.rsplit(".", 1)[1]
                    for method, path, _ in r.files if method == "PUT")
    assert (names["parquet"], names["snap"], names["json"]) == (6, 9, 9) and sum(names.values()) == 6 + 6 + 9 + 9, names
    r = run(step("tableWrite", 2, "--load-op-limit-fail-count=1", threads=1), mode=made(replies={("UpdateTableMetadataLocation", None): 409}))
    assert r.code == 1 and r.done()[0] == 0 and "repetitions after conflicts" in r.said("errors.log"), (r.output, r.said("errors.log"))


class Both(table_service.Service):
    """Two writers find the new table without metadata."""
    def answer(self, status, **body):
        end = time.monotonic() + 10
        while "warehouseLocation" in body and self.server.count["GetTableMetadataLocation"] == 2 and time.monotonic() < end:
            time.sleep(0.01)
        super().answer(status, **body)


@case
def a_lost_answer_is_no_second_commit(run, work):
    for reply, there in ((None,), True), ((503,), True), (503, False), (400, False):
        r = run(step("tableWrite", 6, threads=1), mode=made(replies={("UpdateTableMetadataLocation", 3): reply}))
        assert r.code == 0 and r.done()[:2] == (5 + there, not there) and r.metrics()[0] == 0, (reply, r.output)
        checked(r, 5 + there)
        assert r.count["UpdateTableMetadataLocation"] == 6, r.count
        if not there:
            assert f"First error: UpdateTableMetadataLocation: HTTP {reply}" in r.said("errors.log"), r.said("errors.log")
            assert ("but can still get it" in r.said("errors.log")) == ("nobody knows whether" in r.said()) == (reply == 503), (reply, r.said())
    # The ID of a table says whose first commit it has.
    r = run(step("tableWrite", 2, threads=2), mode=made(replies={("UpdateTableMetadataLocation", 1): 503}), handler=Both)
    assert r.code == 0 and r.done()[:2] == (1, 1) and len(r.iceberg().files) == 1, (r.output, r.calls)
    assert "HTTP 503\n" in r.said("errors.log") and "nobody knows" not in r.said(), (r.said("errors.log"), r.said())
    # Nor does it get lost if the table cannot be looked up at once.
    for looks, there in (1, True), (4, False):
        late = {("GetTableMetadataLocation", 3 + n): 503 for n in range(looks)}
        r = run(step("tableWrite", 1, threads=1), mode=made(replies={("UpdateTableMetadataLocation", 1): (None,)} | late))
        assert r.code == 1 - there and r.done()[:2] == (there, 1 - there) and len(r.iceberg().files) == 1, (looks, r.output)
        assert r.count["UpdateTableMetadataLocation"] == 1, r.count
        if there:
            assert r.total("LatencyAvg[us]") > 0, r.said("metrics.total.csv")
        else:
            assert "nobody knows whether the table has the file: GetTableMetadataLocation: HTTP 503" in r.said("errors.log"), r.said("errors.log")
    # The log says so also if another operation has failed before.
    late = {("GetTableMetadataLocation", 4 + n): 503 for n in range(4)}
    r = run(step("tableWrite", 2, threads=1), mode=made(replies={("UpdateTableMetadataLocation", 1): 400, ("UpdateTableMetadataLocation", 2): (None,)} | late))
    assert r.code == 1 and r.done()[:2] == (0, 2) and len(r.iceberg().files) == 1 and "HTTP 400" in r.said("errors.log"), (r.output, r.said("errors.log"))
    assert "1 operations failed because nobody knows whether their commits had an effect" in r.said(), r.said()
    # A compaction can hide whose files a table has, but not which metadata came before.
    for forgets in False, True:
        def compacted(server):
            table = server.table([ARN + "spt-tables", "default", "spt-bench"])
            server.replace(table)
            place = "/" + table.metadata[5:]
            about = json.loads(server.objects[place])
            about |= {"snapshots": about["snapshots"][-1:]} | ({"metadata-log": []} if forgets else {})
            server.objects[place] = json.dumps(about).encode()

        r = run(step("tableWrite", 3, threads=1), mode=made(replies={("UpdateTableMetadataLocation", 2): (None,)}, changes={("GetTableMetadataLocation", 4): compacted}))
        assert r.code == 0 and r.done()[:2] == (3 - forgets, forgets) and len(r.iceberg().files) == 2, (forgets, r.output, r.said("errors.log"))
        assert ("does not say whether it got the file" in r.said("errors.log")) == ("1 operations failed because nobody knows" in r.said()) == forgets, r.said()


@case
def a_table_that_takes_the_place_of_another_gets_no_files(run, work):
    def replaces(server):
        server.buckets["spt-tables"]["default"]["spt-bench"] = table = table_service.Table()
        if begins:
            server.begin(table)
            if same:
                table.place = place = old[0].place
                table.metadata = re.sub("s3://[^/]*", f"s3://{place}", table.metadata)
                server.objects["/" + table.metadata[5:]] = server.objects.pop(next(key for key in server.objects if key.endswith(table.metadata.rsplit("/", 1)[1])))

    for begins, same in (False, False), (True, False), (True, True):
        old = []
        changes = {("UpdateTableMetadataLocation", 1): lambda server: old.append(server.table([ARN + "spt-tables", "default", "spt-bench"])),
                   ("UpdateTableMetadataLocation", 2): replaces}
        r = run(step("tableWrite", 4, threads=1), mode=made(changes=changes))
        assert r.code == 0 and r.done()[:2] == (1, 3) and not r.table().commits, (begins, same, r.output, r.said("errors.log"))
        assert "another table has taken the place of this one" in r.said("errors.log"), r.said("errors.log")
        # A writer has its next file before it knows that, but makes no more of them.
        assert made_files(r) == 2, r.files
    # The first commit says which table it is, and so does a table that is none to write to.
    for begins, same in (False, False), (True, False), (True, True):
        old = []
        changes = {("UpdateTableMetadataLocation", 1): lambda server: old.append(server.table([ARN + "spt-tables", "default", "spt-bench"])),
                   ("GetTableMetadataLocation", 3): replaces}
        r = run(step("tableWrite", 4, threads=1), mode=made(changes=changes))
        assert r.code == 0 and r.done()[:2] == (1, 3) and not r.table().commits and made_files(r) == 2, (begins, same, r.output, r.files)

    def spoils(server):
        (place,) = (key for key in server.objects if key.endswith(".metadata.json"))
        server.objects[place] = json.dumps(json.loads(server.objects[place]) | {"format-version": 3}).encode()

    begins = same = False
    r = run(step("tableWrite", 4, threads=1), mode=made(first=True, changes={("GetTableMetadataLocation", 1): spoils, ("GetTableMetadataLocation", 2): replaces}))
    assert r.code == 1 and r.done()[:2] == (0, 4) and not r.table().commits and not made_files(r), (r.output, r.files)


class Held(table_service.Service):
    """The answer to the first commit comes last."""
    def answer(self, status, **body):
        if body.get("metadataLocation") == self.server.mode.get("first commit", ""):
            end = time.monotonic() + 1
            while time.monotonic() < end and not self.server.mode["taken"]():
                time.sleep(0.01)
        super().answer(status, **body)


@case
def the_first_commit_says_which_table_it_is(run, work):
    def commits(server):
        def commit(table, place):
            del server.commit
            server.commit(table, place)
            new = server.buckets["spt-tables"]["default"]["spt-bench"] = table_service.Table()
            new.place = table.place
            if begins:
                server.begin(new)
            server.mode |= {"first commit": place, "taken": lambda: new.commits}
        server.commit = commit

    for begins in True, False:
        r = run(step("tableWrite", 6, threads=2, commitFreqMs=20), mode=made(changes={("UpdateTableMetadataLocation", 1): commits}), handler=Held)
        assert r.code == 0 and r.done()[:2] == (1, 5) and not r.table().commits, (begins, r.output, r.table().commits)
        assert "another table has taken the place of this one" in r.said("errors.log"), r.said("errors.log")
        if begins:
            # Each writer looks at it once at most.
            assert 1 <= r.files.count(("GET", "/" + r.table().metadata[5:], 0)) <= 2, r.files


def made_files(r):
    """How many data files there are, whether the table has them or not."""
    return sum(path.endswith(".parquet") for method, path, _ in r.files if method == "PUT")


class Late(table_service.Service):
    """One of the writers hears that the table has no metadata after another one has made two commits."""
    def answer(self, status, **body):
        server = self.server
        if "warehouseLocation" in body and "metadataLocation" not in body:
            with server.lock:
                server.mode["new"] = new = server.mode.get("new", 0) + 1
            # The look of the step, then those of its writers. The first of them waits for the other, which would else find metadata.
            ready = {2: lambda: server.mode["new"] > 2, 3: lambda: server.count["UpdateTableMetadataLocation"] > 1}.get(new, lambda: True)
            end = time.monotonic() + 10
            while not ready() and time.monotonic() < end:
                time.sleep(0.01)
        super().answer(status, **body)


@case
def an_old_answer_is_about_the_same_table(run, work):
    r = run(step("tableWrite", 3, threads=2), mode=made(), handler=Late)
    assert r.code == 0 and r.done()[:2] == (3, 0) and r.server.mode["new"] == 3, (r.output, r.said("errors.log"))
    checked(r, 3)


class Old(table_service.Service):
    """One of the writers hears of the table after the other one has not found it twice."""
    def answer(self, status, **body):
        server = self.server
        if "warehouseLocation" in body:
            with server.lock:
                server.mode["found"] = found = server.mode.get("found", 0) + 1
                before = server.count["GetTableMetadataLocation"]
                if found == 2:
                    del server.buckets["spt-tables"]["default"]["spt-bench"]
            end = time.monotonic() + 10
            while found == 2 and server.count["GetTableMetadataLocation"] < before + 3 and time.monotonic() < end:
                time.sleep(0.01)
            if found == 2:
                server.mode["files"] = sum(path.endswith(".parquet") for method, path, _ in server.files if method == "PUT")
        super().answer(status, **body)


class Gone(table_service.Service):
    """The table goes while two writers look for it. Only the one that asked first hears so, either after the other one has found it,
    or before that (`late`)."""
    def wait(self, until):
        end = time.monotonic() + 10
        while not until(self.server.mode) and time.monotonic() < end:
            time.sleep(0.01)

    def serve(self):
        mode, self.look = self.server.mode, 0
        if self.command == "GET" and "/metadata-location" in self.path:
            with self.server.lock:
                mode["looks"] = self.look = mode.get("looks", 0) + 1
        if self.look == 2:
            self.wait(lambda mode: mode.get("gone"))
        elif self.command == "PUT" and "/metadata-location" in self.path:
            # A writer that hears of its failure at once begins with its next file.
            self.wait(lambda mode: mode.get("told"))
        super().serve()
        if self.look in (2, 3):
            time.sleep(0.05)
            mode["told" if self.look == 2 else "gone"] = True

    def answer(self, status, **body):
        server, late = self.server, self.server.mode["late"]
        if self.look == 3:
            with server.lock:
                del server.buckets["spt-tables"]["default"]["spt-bench"]
                server.mode["files"] = sum(path.endswith(".parquet") for method, path, _ in server.files if method == "PUT")
                server.mode["gone"] = late
            if late:
                self.wait(lambda mode: mode["looks"] > 3)
        elif self.look == 4 and late:
            time.sleep(0.6)
        super().answer(status, **body)

    do_GET = do_PUT = do_HEAD = do_DELETE = serve


@case
def no_more_files_are_made_without_a_table(run, work):
    for looks, there in (4, 1), (1, 4):
        r = run(step("tableWrite", 5, threads=1), mode=made(replies={("GetTableMetadataLocation", 3 + n): 503 for n in range(looks)}))
        assert r.code == 0 and r.done()[:2] == (there, 5 - there) and made_files(r) == there + 1, (looks, r.output, r.files)
        checked(r, there)
    # An old answer does not change that.
    r = run(step("tableWrite", 8, threads=2, commitFreqMs=200), mode=made(), handler=Old)
    assert r.code == 1 and r.done()[:2] == (0, 8) and r.server.mode["files"] == made_files(r), (r.output, r.server.mode, r.files)
    for late in False, True:
        r = run(step("tableWrite", 8, threads=2, commitFreqMs=200), mode=made(first=True, late=late), handler=Gone)
        assert r.code == 1 and r.done()[:2] == (0, 8) and r.server.mode["files"] == made_files(r) == 2, (late, r.output, r.server.mode, r.files)


@case
def many_commits_need_few_manifests(run, work):
    r = run(step("tableWrite", 250, threads=2, targetFileSizeBytes=1000), mode=made())
    table, found = r.table(), r.iceberg()
    assert r.code == 0 and len(found.files) == len(table.commits) == 250, (r.output, len(found.files))
    assert len(found.manifests) < 110 and len(found.metadata["snapshots"]) == 100, (len(found.manifests), len(found.metadata["snapshots"]))
    assert len(found.metadata["metadata-log"]) == 100, len(found.metadata["metadata-log"])
    # Merging changes neither when a file was added nor by whom.
    sequences = [entry["sequence_number"] if entry["sequence_number"] is not None else manifest["sequence_number"]
                 for manifest, entry in found.entries]
    assert sorted(sequences) == list(range(1, 251)), sequences


@case
def writers_pause_between_their_files(run, work):
    r = run(step("tableWrite", 9, threads=3, commitFreqMs=700), mode=made())
    (row,) = csv.DictReader(r.said("metrics.total.csv").splitlines())
    assert r.code == 0 and checked(r, 9) and 1.4 <= float(row["StepDuration[s]"]) < 2.5, (r.output, row)
    # The pause is not part of an operation, nor is the time for the data.
    assert float(row["DurationMax[us]"]) < 600000, row


@case
def a_stop_leaves_a_whole_table(run, work):
    for stop in None, lambda server: server.count["UpdateTableMetadataLocation"] > 5:
        args = step("tableWrite", 0, "--load-step-limit-time=1s" if stop is None else "--load-step-limit-time=1m")
        r = run(args, mode=made(), stop=stop)
        done = r.done()
        custody = json.loads(r.said("custody.json"))
        assert r.code == (0 if stop is None else 1) and done[0] > 5 and done[1] == 0, (r.output, done)
        found = r.iceberg()
        assert done[0] <= len(found.files) <= done[0] + custody["unresolved"], (custody, len(found.files), done)


@case
def the_catalog_has_each_table(run, work):
    names = {"namespaceCount": 3, "tablesPerNamespace": 4}
    r = run(step("catalogSeed", 12, **names), mode={"there": ["spt-tables"]})
    spaces = r.server.buckets["spt-tables"]
    assert r.code == 0 and r.done() == (12, 0, 0), r.output
    assert {name: sorted(tables) for name, tables in spaces.items()} == {f"ns_{n}": [f"tbl_{i}" for i in range(4)] for n in range(3)}
    again = run(step("catalogSeed", 12, **names), mode={"like": r.server})
    assert again.code == 0 and again.done() == (12, 0, 0), again.output
    r = run(step("tableCatalog", 400, **names), mode={"like": r.server})
    assert r.code == 0 and r.done() == (400, 0, 0) and not r.files, r.output
    asked = Counter(name for name, *_ in r.calls)
    assert asked["ListTableBuckets"] == 1 and 150 < asked["GetTable"] < 250 and asked["GetTable"] + asked["ListTables"] == 400, asked
    assert len({(q["namespace"], q["name"]) for name, _, q, *_ in r.calls if name == "GetTable"}) == 12
    # A table that is not there is a failure.
    r = run(step("tableCatalog", 100, **names), mode={"there": ["spt-tables"]})
    assert r.code == 1 and r.done() == (0, 100, 0) and "HTTP 404" in r.said("errors.log"), r.output


def compacts(after):
    """After that many questions about the table, one file takes the place of all others."""
    asked = Counter()

    def act(server, table):
        asked["all"] += 1
        if asked["all"] == after:
            server.replace(table)
    return act


@case
def a_compaction_is_over_once_the_files_are_few(run, work):
    first = run(step("tableWrite", 20), mode=made())
    size = first.done()[2]
    goal = {"targetFileSizeBytes": 2 << 20, "totalIngestBytes": size}
    r = run(step("tableCompactionPoll", 1, threads=1, **goal), mode=made(like=first.server, compacts=compacts(6)))
    assert r.code == 0 and r.done() == (1, 0, 0), (r.output, r.said("errors.log"))
    assert r.table().maintenance == {"status": "enabled", "settings": {"icebergCompaction": {"targetFileSizeMB": 2}}}, r.table().maintenance
    retries, start, end, took, before, after = r.metrics()
    assert (retries, before, after, end) == (0, 20, 1, start + took) and 250 <= took < 3000, r.metrics()
    assert f"compaction converged in {took}ms, fileCount=1 (was 20)" in r.said() and "WARN" not in r.said(), r.said()
    # A writer can go on with what the service has made.
    again = run(step("tableWrite", 3), mode=made(like=r.server))
    assert again.code == 0 and len(again.iceberg().files) == 4, (again.output, again.said("errors.log"))
    r = run(step("tableCompactionPoll", 1, threads=1, compactionPollTimeoutMs=500, **goal), mode=made(like=first.server))
    assert r.code == 1 and r.done() == (0, 1, 0) and "last fileCount=20" in r.said("errors.log"), (r.output, r.said("errors.log"))
    assert r.metrics()[1] > 0 and r.metrics()[2:] == [0, 0, 20, 20], r.metrics()
    # A stop does not wait for the next look at the table.
    began = time.monotonic()
    late = ("--load-step-limit-time=1s",)
    r = run(step("tableCompactionPoll", 1, *late, threads=1, compactionPollIntervalMs=20000, **goal), mode=made(like=first.server))
    assert r.code == 1 and time.monotonic() - began < 10 and r.done() == (0, 1, 0), (r.output, time.monotonic() - began)
    assert "the step stopped before the compaction was over" in r.said("errors.log"), r.said("errors.log")
    # Nothing is left to do for the service.
    r = run(step("tableCompactionPoll", 1, threads=1), mode=made(like=first.server))
    assert r.code == 0 and "so this measures no compaction" in r.said(), r.said()
    # Nobody asks for the table once it is too late.
    late = {"compactionPollTimeoutMs": 200, "compactionPollIntervalMs": 20000}
    r = run(step("tableCompactionPoll", 1, threads=1, **goal | late), mode=made(like=first.server))
    assert r.code == 1 and r.count["GetTableMetadataLocation"] == 1, (r.count, r.said("errors.log"))
    # Nor does it wait longer for the service to accept the work.
    slow = {("PutTableMaintenanceConfiguration", 1): lambda server: time.sleep(2)}
    r = run(step("tableCompactionPoll", 1, threads=1, **goal | late), mode=made(like=first.server, changes=slow))
    took = int(re.search("timed out after ([0-9]+)ms, last fileCount=20, failed polls=0", r.said("errors.log"))[1])
    assert r.code == 1 and 200 <= took < 1500 and r.metrics()[1:3] == [0, 0], (took, r.metrics())

    # The work with an answer can go on longer than that, and then the answer does not count.
    def large(server, table):
        server.replace(table)
        place = "/" + table.metadata[5:]
        metadata = json.loads(server.objects[place])
        metadata["properties"] = {f"name-{n}": "value" for n in range(200000)}
        server.objects[place], server.mode["compacts"] = json.dumps(metadata).encode(), None

    late = {"compactionPollTimeoutMs": 20, "compactionPollIntervalMs": 3, "compactionStabilizationPolls": 1}
    r = run(step("tableCompactionPoll", 1, threads=1, **goal | late), mode=made(like=first.server, compacts=large))
    assert r.code == 1 or r.metrics()[3] < 20, (r.metrics(), r.said())
    # The evidence is that of all compactions of the step.
    r = run(step("tableCompactionPoll", 2, threads=1, **goal), mode=made(like=first.server, compacts=compacts(6)))
    _, start, end, took, before, after = r.metrics()
    assert r.code == 0 and (before, after, end) == (20, 1, start + took) and took >= 400, (r.metrics(), r.said())
    # A table that does not say how large it is gives no goal.
    place = "/" + first.table().metadata[5:]
    metadata = json.loads(first.objects[place])
    del metadata["snapshots"][-1]["summary"]["total-files-size"]
    first.objects[place] = json.dumps(metadata).encode()
    r = run(step("tableCompactionPoll", 1, threads=1, totalIngestBytes=0), mode=made(like=first.server))
    assert r.code == 1 and "so this needs storage.s3tables.totalIngestBytes" in r.said("errors.log") and not r.table().maintenance, r.said("errors.log")


class Slow(table_service.Service):
    def store(self, path, data):
        if self.command == "GET":
            time.sleep(0.16)
        return super().store(path, data)


@case
def the_last_answer_counts_for_times(run, work):
    first = run(step("tableWrite", 1, threads=1), mode=made())
    for patience, code in (5000, 0), (100, 1):
        polls = {"compactionPollIntervalMs": 10, "compactionStabilizationPolls": 1, "compactionPollTimeoutMs": patience}
        r = run(step("tableCompactionPoll", 1, threads=1, **polls), mode=made(like=first.server), handler=Slow)
        assert r.code == code and r.done() == (1 - code, code, 0), (patience, r.output, r.said("errors.log"))
        if code:
            assert "timed out after" in r.said("errors.log") and r.metrics()[2:4] == [0, 0], (r.said("errors.log"), r.metrics())
        else:
            assert r.total("LatencyAvg[us]") >= 160000 and 160 <= r.metrics()[3] < 3000, (r.total("LatencyAvg[us]"), r.metrics())


@case
def other_tables_are_left_alone(run, work):
    first = run(step("tableWrite", 2), mode=made())
    metadata = lambda: json.loads(first.objects["/" + first.table().metadata[5:]])
    good, place = metadata(), "/" + first.table().metadata[5:]
    partitioned = {"partition-specs": [{"spec-id": 0, "fields": [{"name": "d", "transform": "day", "source-id": 2, "field-id": 1000}]}]}
    columns = {"schemas": [{"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "a", "required": True, "type": "long"}]}]}
    text_id = {"current-snapshot-id": str(good["current-snapshot-id"])}
    unsaid = copy.deepcopy(good)
    del unsaid["snapshots"][-1]["summary"]["total-data-files"]
    lists = first.iceberg()
    empty = table_service.written(lists.list.schema, [], lists.list.about)
    for change, text in ((partitioned, "partition"), (columns, "columns"), ({"format-version": 3}, "format"), ({"partition-specs": [[]]}, "SPT 5"),
                         (text_id, "no valid current-snapshot-id"), ({"table-uuid": None}, "no valid table-uuid"), (None, "no valid table-uuid"),
                         (good, "is empty, but"), (unsaid, "is empty, but")):
        if change in (good, unsaid):
            first.objects |= {place: json.dumps(change).encode(), "/" + lists.snapshot["manifest-list"][5:]: empty}
        elif change is None:
            first.objects[place] = json.dumps({name: value for name, value in good.items() if name != "table-uuid"}).encode()
        else:
            first.objects[place] = json.dumps(good | change).encode()
        r = run(step("tableWrite", 3), mode=made(like=first.server))
        assert r.code == 1 and text in r.said("errors.log") and not r.count["UpdateTableMetadataLocation"], (change, r.said("errors.log"))
        assert r.done() == (0, 3, 0) and not r.count["PUT"], (r.done(), r.files)
    # A snapshot need not say how many files it has.
    unsaid["snapshots"][-1]["summary"] = {"operation": "append"}
    first.objects |= {place: json.dumps(unsaid).encode(), "/" + lists.snapshot["manifest-list"][5:]: empty}
    r = run(step("tableWrite", 3), mode=made(like=first.server))
    assert r.code == 0 and r.done()[:2] == (3, 0) and len(r.iceberg().files) == 3, (r.output, r.said("errors.log"))


@case
def tables_and_files_can_have_different_endpoints(run, work):
    hosts = []

    class Named(table_service.Service):
        def serve(self):
            about = "/s3tables/" in self.headers["Authorization"]
            hosts.append((about, self.headers["Host"].partition(":")[0]))
            super().serve()
        do_GET = do_PUT = do_HEAD = do_DELETE = serve

    for own in "localhost:PORT", "http://localhost:PORT", "http://localhost:PORT/":
        hosts.clear()
        r = run(step("tableWrite", 3, controlPlaneEndpoint=own), mode=made(), handler=Named)
        assert r.code == 0 and checked(r, 3) and set(hosts) == {(True, "localhost"), (False, "127.0.0.1")}, (own, set(hosts), r.output)


@case
def a_service_closes_idle_connections(run, work):
    class Hasty(table_service.Service):
        timeout = 0.3

    first = run(step("tableWrite", 6, threads=2, commitFreqMs=700), mode=made(), handler=Hasty)
    assert first.code == 0 and first.done()[:2] == (6, 0) and checked(first, 6), (first.output, first.said("errors.log"))
    goal = {"targetFileSizeBytes": 2 << 20, "totalIngestBytes": first.done()[2], "compactionPollIntervalMs": 700}
    r = run(step("tableCompactionPoll", 1, threads=1, **goal), mode=made(like=first.server, compacts=compacts(3)), handler=Hasty)
    assert r.code == 0 and r.metrics()[4:] == [6, 1] and "WARN" not in r.said(), (r.output, r.said())


@case
def workers_share_the_work(run, work):
    names = {"namespaceCount": 3, "tablesPerNamespace": 4}
    with fleet(work) as workers:
        r = run(step("provision", 3, *workers.args, threads=1))
        assert r.code == 0 and r.done() == (3, 0, 0) and r.table(), r.output
        # Together they make each table once, whatever their shares are.
        for n in 12, 10:
            r = run(step("catalogSeed", n, *workers.args, **names), mode={"there": ["spt-tables"]})
            there = {(space, name) for space, tables in r.server.buckets["spt-tables"].items() for name in tables}
            assert r.code == 0 and r.done() == (n, 0, 0) and len(there) == r.count["CreateTable"] == n, (r.output, there)
        r = run(step("tableWrite", 20, *workers.args, threads=2), mode=made())
        assert r.code == 0 and r.done()[:2] == (20, 0) and checked(r, 20), (r.output, r.said("errors.log"))
        each = [r.metrics(name=f"tables.metrics.node-{i:03}.log") for i in range(3)]
        assert r.metrics()[0] == sum(one[0] for one in each) == r.count["UpdateTableMetadataLocation"] - 20, (r.metrics(), each)
        goal = {"targetFileSizeBytes": 3 << 20, "totalIngestBytes": r.done()[2]}
        r = run(step("tableCompactionPoll", 3, *workers.args, threads=1, **goal), mode=made(like=r.server, compacts=compacts(20)))
        each = [r.metrics(name=f"tables.metrics.node-{i:03}.log") for i in range(3)]
        assert r.code == 0 and r.done() == (3, 0, 0) and r.metrics()[4:] == [20, 1], (r.output, r.metrics())
        assert r.metrics()[1:3] == [min(one[1] for one in each), max(one[2] for one in each)], (r.metrics(), each)
        # One of them fails before it can wait for anything.
        r = run(step("tableCompactionPoll", 3, *workers.args, threads=1, **goal),
                mode=made(like=r.server, replies={("PutTableMaintenanceConfiguration", 2): 503}))
        assert r.done() == (2, 1, 0) and r.metrics()[1] > 0 and r.metrics()[2:4] == [0, 0], (r.output, r.metrics())


@case
def settings_are_checked_before_the_first_request(run, work):
    items = work.with_suffix(".items")
    items.write_text("/a/b,0,1,0/0\n")
    for args, text in [
        (step("tableWrite", 1, "--storage-auth-version=2"), "needs storage.auth.version=4"),
        (step("other", 1, op="create"), "Unsupported opMode: other"),
        (step("tableWrite", 1, tableName=""), "needs storage.s3tables.tableName"),
        (step("tableWrite", 1, commitFreqMs=-1), "storage.s3tables.commitFreqMs must be a whole number from 0"),
        (step("tableCompactionPoll", 1, compactionPollTimeoutMs=0), "storage.s3tables.compactionPollTimeoutMs must be a whole number from 1"),
        (step("tableWrite", 1, targetFileSizeBytes=0), "storage.s3tables.targetFileSizeBytes must be a whole number from 1"),
        (step("tableWrite", 1, controlPlaneEndpoint="ftp://a"), "controlPlaneEndpoint is no HTTP endpoint"),
        (step("tableWrite", 1, controlPlaneEndpoint="http://a/b"), "controlPlaneEndpoint is no host with a port"),
        (step("tableCatalog", 1, f"--item-input-file={items}", op="read"), "needs load.op.type=create or noop"),
        (step("tableWrite", 1, f"--item-output-file={items}.out"), "has no objects for item.input.file or item.output.file"),
        (step("tableWrite", 1, "--item-data-ranges-threshold=1KB"), "needs item.data.ranges.threshold=0"),
        (step("tableWrite", 1, "--storage-object-versioning=true"), "has no versions or tags of objects"),
        (step("tableWrite", 1, "--storage-object-tagging-enabled=true"), "has no versions or tags of objects"),
        (step("tableWrite", 1, "--storage-checksum-enabled=true"), "has no checksums"),
        (step("tableWrite", 1, "--storage-net-http-read-metadata-only=true"), "needs storage.net.http.read.metadata.only=false"),
        (step("tableWrite", 1, f"--storage-auth-file={items}"), "has one user and not those of storage.auth.file"),
        (step("tableCatalog", 0, "--load-step-limit-size=1MB"), "a bodyless step needs a count, duration"),
        (step("tableWrite", 1, "--storage-integrity-mode=metadata"), "needs storage.driver.type s3, s3-rdma or s3-aws"),
        (step("tableWrite", 1, "--storage-net-interfaces=lo"), "NIC Sets require an S3 object workload"),
        (step("tableWrite", 1, "--storage-net-endpoint-selection=round-robin"), "needs storage.driver.type=s3"),
        (step("tableWrite", 1, "--storage-targetBucket-count=2"), "requires the s3, s3-rdma or s3-aws storage driver"),
        (step("tableWrite", 0), "specify a count, duration"),
        (step("tableWrite", 1, "--item-data-ranges-threshold=1KB", op="noop"), "needs item.data.ranges.threshold=0"),
        (step("catalogSeed", 1, "--item-naming-type=serial", "--item-naming-seed=-1"), "needs item.naming.seed of 0 or more"),
    ]:
        r = run(args)
        assert r.code == 2 and text in r.output and not r.steps and not r.calls, (args, r.code, r.output)


@case
def a_run_has_the_phases_of_each_vector(run, work):
    r = run(["tables", "--concurrent-writers=3", "--target-file-size=100KB", "--commit-freq-ms=20", "--duration=1s", "--table-name=t_1"])
    assert r.code == 0 and "tables ignores --bucket" in r.output, r.output
    assert [step.name.rsplit("-", 1)[1] for step in r.steps] == ["provision", "write"], r.steps
    assert r.done(0) == (1, 0, 0) and r.done()[0] > 5 and len(r.iceberg(name="t_1").files) >= r.done()[0], r.done()
    assert all((step / "tables.metrics.log").exists() for step in r.steps)
    other = ["--range-size=1KB", "--get-distrib=50", "--put-distrib=50", "--total-ingest=1MB", "--provision-target-bucket=false"]
    r = run(["tables", "--duration=1s", "--commit-freq-ms=20", "--target-file-size=10KB", *other])
    assert r.code == 0 and ", ".join(name.split("=")[0] for name in other) + "=false" in r.output, r.output
    few = ["--concurrent-writers=2", "--ingest-file-size=10KB", "--total-ingest=200KB", "--target-file-size=1MB"]
    r = run(["tables", "--test-vector=compaction", *few, "--engine-override=storage.s3tables.compactionPollIntervalMs=50"],
            mode={"compacts": compacts(25)})
    assert r.code == 0 and [r.done(step)[:2] for step in range(3)] == [(1, 0), (20, 0), (1, 0)], r.output
    assert r.metrics()[4:] == [20, 1] and len(r.iceberg(name="spt_bench").files) == 1, r.metrics()
    args = ["--namespace-count=3", "--tables-per-ns=4", "--read-concurrency=2", "--duration=1s", "--no-provision"]
    r = run(["tables", "--test-vector=catalog", *args], mode={"there": ["spt-tables"]})
    assert r.code == 0 and r.done(0) == (12, 0, 0) and r.done()[0] > 20 and not r.count["CreateTableBucket"], r.output
    with fleet(work) as workers:
        r = run(["tables", "--test-vector=catalog", *args[:-1], *workers.args])
        assert r.code == 0 and r.done(0) == (3, 0, 0) and r.done(1) == (12, 0, 0), r.output
        assert r.count["CreateTable"] == 12 + 3 and r.done()[0] > 20, r.count
        # A table is watched once by each host that is there.
        config = workers.stage.with_name("config")
        config.write_text("Host away\n  ProxyCommand false\n" + config.read_text())
        hosts, *rest = workers.args
        r = run(["tables", "--test-vector=compaction", *few, "--engine-override=storage.s3tables.compactionPollIntervalMs=50",
                 f"{hosts},away", *rest, "--min-hosts=3"], mode={"compacts": compacts(40)})
        assert r.code == 0 and [r.done(step)[:2] for step in range(3)] == [(3, 0), (20, 0), (3, 0)], r.output
        assert r.metrics()[4:] == [20, 1], r.metrics()


if __name__ == "__main__":
    integrity.main(CASES, launch=Run)
