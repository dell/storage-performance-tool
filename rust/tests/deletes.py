"""Standalone deletes of the unmodified binary from a loopback S3 server.

The server notes the objects of every request and can refuse some of them, or
answer with something else. All evidence files have to be what it did.
"""

import base64
import csv
import hashlib
import json
import os
import re
import shutil
import signal
import threading
import time
import xml.etree.ElementTree as xml
import zlib
from collections import Counter, defaultdict
from xml.sax.saxutils import escape

import integrity
import stages
from integrity import MANIFEST, fleet, manifest, pause, sha
from rdma_integrity import prepare

NAMESPACE = "{http://s3.amazonaws.com/doc/2006-03-01/}"


class Storage(stages.Storage):
    """`damage(number, path, version)` has the status or the error of a target, `answer(number, entries)` can replace
    the whole reply to a batch, and `gone(path, number)` can hide or show an object to HEAD."""

    def versions(self, path, version):
        held = self.server.objects.get(path, [])
        return [v for v in held if not version or v[0] == version]

    def note(self, kind, targets):
        with self.server.lock:
            self.server.count[kind] += 1
            self.server.log.append((kind, targets, time.monotonic()))
            return self.server.count[kind]

    def remove(self, path, version):
        """As S3 does it, without an error if there is nothing."""
        held = self.server.objects.get(path, [])
        kept = [v for v in held if version and v[0] != version]
        if kept:
            self.server.objects[path] = kept
        else:
            self.server.objects.pop(path, None)

    def do_HEAD(self):
        path, version = self.target()
        if path.count("/") < 2:
            return super().do_HEAD()
        number = self.note("HEAD", [(path, version)])
        status = self.server.damage and self.server.damage("HEAD", number, path, version)
        if isinstance(status, int):
            return self.reply(status)
        found = status == "there" or (status != "gone" and self.versions(path, version))
        self.reply(200 if found else 404)

    def do_PUT(self):
        status = self.server.damage and self.server.damage("PUT", 0, self.target()[0], "")
        if not isinstance(status, int):
            return super().do_PUT()
        self.receive()
        return self.reply(status)

    def do_DELETE(self):
        path, version = self.target()
        number = self.note("DELETE", [(path, version)])
        kind = self.server.damage and self.server.damage("DELETE", number, path, version)
        if kind == "slow":
            time.sleep(0.05)
        elif kind == "late":
            time.sleep(3)
        elif isinstance(kind, float):
            time.sleep(kind)
        elif kind == "cut":
            self.close_connection = True
            return None
        elif isinstance(kind, int):
            return self.reply(kind, b"<Error><Code>AccessDenied</Code><Message>no</Message></Error>")
        if kind != "kept":
            with self.server.lock:
                self.remove(path, version)
        return self.reply(204)

    def do_POST(self):
        bucket = self.path.split("?")[0]
        assert self.path.split("?")[1] in ("delete", "delete="), self.path
        body = self.rfile.read(int(self.headers["Content-Length"]))
        if self.server.driver == "s3":
            assert self.headers["Content-MD5"] == base64.b64encode(hashlib.md5(body).digest()).decode(), self.headers
        else:
            assert self.headers["x-amz-checksum-crc32"] == base64.b64encode(zlib.crc32(body).to_bytes(4)).decode(), self.headers
        root = xml.fromstring(body)
        assert root.tag == NAMESPACE + "Delete" and root.find(NAMESPACE + "Quiet").text == "false", body
        text = lambda entry, name: entry.findtext(NAMESPACE + name) or ""
        targets = [(text(entry, "Key"), text(entry, "VersionId")) for entry in root.findall(NAMESPACE + "Object")]
        number = self.note("POST", [(f"{bucket}/{key}", version) for key, version in targets])
        entries = []
        for key, version in targets:
            path = f"{bucket}/{key}"
            kind = self.server.damage and self.server.damage("POST", number, path, version)
            if isinstance(kind, tuple):
                entries.append(("Error", key, version, *kind))
                continue
            if kind != "kept":
                with self.server.lock:
                    self.remove(path, version)
            entries.append(("Deleted", key, version))
        kind = self.server.damage and self.server.damage("ANSWER", number, entries, "")
        if kind == "slow":
            time.sleep(0.05)
        elif kind == "late":
            time.sleep(3)
        elif kind == "cut":
            self.close_connection = True
            return None
        elif isinstance(kind, int):
            return self.reply(kind, b"<Error><Code>SlowDown</Code><Message>later</Message></Error>")
        elif isinstance(kind, bytes):
            return self.reply(200, kind)
        elif kind is not None:
            entries = kind
        return self.reply(200, answer(entries))


def answer(entries):
    rows = []
    for name, key, version, *error in entries:
        row = f"<Key>{escape(key)}</Key>" + (f"<VersionId>{escape(version)}</VersionId>" if version else "")
        if error:
            row += f"<Code>{escape(error[0])}</Code><Message>{escape(error[1])}</Message>"
        rows.append(f"<{name}>{row}</{name}>")
    return ('<?xml version="1.0" encoding="UTF-8"?>\n<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            + "".join(rows) + "</DeleteResult>").encode()


TOTALS = ("schema_version request_unit object_unit batch_unit mode configured_batch_size selection_order "
          "requests_attempted requests_full_success requests_partial requests_failed requests_unresolved "
          "objects_selected objects_attempted objects_accepted objects_failed objects_unattempted objects_unresolved "
          "batch_actual_requests batch_actual_objects batch_full_count batch_partial_count terminal_reconciled").split()
REQUESTS = "schema_version request_id batch_id target_count outcome node start_us duration_us latency_us".split()
OBJECTS = ("schema_version request_id target_id target_index bucket key size version_id outcome error_classification "
           "error").split()
VERIFICATION = ("schema_version target_id target_index bucket key size version_id operational_outcome pre_enabled "
                "pre_presence post_enabled post_presence correctness_failure inconclusive residual").split()
FILES = {"delete.metrics.total": TOTALS, "delete.requests": REQUESTS, "delete.objects": OBJECTS, "items": MANIFEST,
         "delete.verification": VERIFICATION}
HEADED = ("bucket", "key", "size", "version_id")


def identity(kind, targets):
    """The name of a request or an object in the evidence of v5."""
    text = lambda value: len(value.encode()).to_bytes(4) + value.encode()
    parts = [text(bucket) + text(key) + int(size).to_bytes(8) + text(version) for bucket, key, size, version in targets]
    return f"delete-{kind}-{sha(len(parts).to_bytes(4) + b''.join(parts))}"


class Run(stages.Run):
    storage = Storage
    at = -1  # The step to look at.

    def measured_step(self, cleaned):
        """Look at the delete in front of a cleanup, which had `cleaned` requests."""
        names = [step.name.split("-", 3)[3] for step in self.steps]
        assert names[-2:] == ["delete", "cleanup"] and not self.objects.keys() & self.stored(), names
        self.at, last = len(names) - 2, self.log[len(self.log) - cleaned:]
        assert all(kind == "DELETE" for kind, *_ in last), last
        self.log = self.log[:len(self.log) - cleaned]
        return sorted(path for _, ((path, _),), _ in last)

    def stored(self):
        """What the seed phase has created."""
        return {f"/{bucket}/{key}" for bucket, key, *_ in manifest(self.steps[0] / "written.csv")}

    def file(self, name, header):
        text = (self.steps[self.at] / f"{name}.csv").read_text()
        rows = list(csv.reader(text.splitlines()))
        assert rows[0] == header and all(len(row) == len(header) for row in rows), (name, rows[:3])
        return [dict(zip(header, row)) for row in rows[1:]]

    def log_line(self, text):
        lines = [line for line in (self.steps[self.at] / "messages.log").read_text().splitlines() if text in line]
        assert len(lines) == 1, (self.steps[self.at] / "messages.log").read_text()
        return lines[0]

    def evidence(self, nodes=1):
        """The objects by outcome, once all files agree with each other and with the server."""
        step = self.steps[self.at]
        assert not list(step.glob("integrity.*")), list(step.iterdir())
        assert (step / "delete.complete.json").exists(), (self.output, (step / "errors.log").read_text())
        complete = json.loads((step / "delete.complete.json").read_text())
        digests = complete["sha256"]
        assert list(digests) == [*(f"{name}.csv" for name in list(FILES)[:4]), "verify-input.csv",
                                 "verify-input.complete.json", "delete.verification.csv"], complete
        for name, digest in digests.items():
            assert sha((step / name).read_bytes()) == digest, name
        names = [f"{name}.node-{n:03}" for name in FILES for n in range(nodes)]
        found = [path.stem for path in step.glob("*.node-*.csv") if path.name.split(".node")[0] in FILES]
        assert sorted(found) == sorted(names)
        together = {}
        for name, header in FILES.items():
            rows = together[name] = self.file(name, header)
            own = [self.file(f"{name}.node-{n:03}", header) for n in range(nodes)]
            if name == "delete.metrics.total":
                (rows,) = rows
                for key in header[7:-1]:
                    rows[key] = int(rows[key])
                    assert rows[key] == sum(int(part[0][key]) for part in own), key
                together[name] = rows
                continue
            order = {"delete.requests": "request_id", "items": None}.get(name, "target_id")
            if order:
                assert [row[order] for row in rows] == sorted(row[order] for row in rows), name
            as_text = lambda rows: sorted(json.dumps(row) for row in rows)
            assert as_text(rows) == as_text([row for part in own for row in part]), name
        total, requests, objects, residual, checks = together.values()
        listed = manifest(step / "verify-input.csv")
        # Every engine has each n-th object, and knows its place among its own.
        for n in range(nodes):
            own = [dict(zip(HEADED, map(str, row))) for row in listed[n::nodes]]
            for name in "delete.objects", "delete.verification":
                for row in self.file(f"{name}.node-{n:03}", FILES[name]):
                    assert own[int(row["target_index"])].items() <= row.items(), (name, n, row)
            assert {row["node"] for row in self.file(f"delete.requests.node-{n:03}", REQUESTS)} <= {
                complete["contributors"][n]}, complete
        assert manifest(step / "items.csv") == [tuple(row[key] for key in HEADED) for row in residual]
        assert [total[key] for key in TOTALS[:4]] == ["1", "logical_api_requests", "object_identities",
                                                      "logical_api_requests"], total
        batch = int(total["configured_batch_size"])
        assert (total["mode"], total["selection_order"]) == ("single" if batch == 1 else "batch", "canonical"), total
        record = {"version": 2, "status": "complete", "schema_version": "1", "mode": total["mode"],
                  "configured_batch_size": batch, "selection_order": "canonical", "request_rows": len(requests),
                  "target_rows": len(objects), "residual_rows": len(residual), "verification_rows": len(checks)}
        assert record.items() <= complete.items() and len(complete["contributors"]) == nodes, complete

        # Every object is once in the files, with its own name.
        target = lambda row: tuple(row[key] for key in HEADED)
        for rows in objects, checks:
            assert sorted(map(target, rows)) == sorted(listed), len(rows)
            assert all(row["target_id"] == identity("target", [target(row)]) for row in rows)
        by_outcome, of_request = defaultdict(list), defaultdict(list)
        for row in objects:
            by_outcome[row["outcome"]].append(row)
            if row["outcome"] != "unattempted":
                of_request[row["request_id"]].append(row)
            else:
                assert (row["request_id"], row["error_classification"], row["error"]) == ("", "none", ""), row
            wrong = row["outcome"] == "failed"
            assert (row["error"] != "") == wrong and (row["error_classification"] == "none") != wrong, row
        outcomes = Counter()
        assert len(of_request) == len(requests), (len(of_request), len(requests))
        for row in requests:
            rows = sorted(of_request[row["request_id"]], key=lambda row: int(row["target_index"]))
            assert row["request_id"] == row["batch_id"] == identity("request", map(target, rows)), row
            assert int(row["target_count"]) == len(rows) <= batch and len({row["bucket"] for row in rows}) == 1, rows
            ends = {row["outcome"] for row in rows}
            outcomes[row["outcome"]] += 1
            expected = {"accepted": "full_success", "failed": "failed", "unresolved": "unresolved"}
            assert row["outcome"] == (expected[ends.pop()] if len(ends) == 1 else "partial"), (row, rows)
            start, duration, latency = (int(row[key]) for key in REQUESTS[-3:])
            assert abs(time.time() - start / 1e6) < 120 and latency <= duration < 60e6, row
            assert duration or row["outcome"] in ("failed", "unresolved"), row
        counts = {key: len(by_outcome[key]) for key in ("accepted", "failed", "unattempted", "unresolved")}
        attempted = len(listed) - counts["unattempted"]
        full = sum(int(row["target_count"]) == batch for row in requests)
        assert [total[key] for key in TOTALS[7:-1]] == [
            len(requests), outcomes["full_success"], outcomes["partial"], outcomes["failed"], outcomes["unresolved"],
            len(listed), attempted, counts["accepted"], counts["failed"], counts["unattempted"], counts["unresolved"],
            len(requests), attempted, full, len(requests) - full], total

        # The server saw the same requests.
        sent = [tuple(sorted((*path[1:].split("/", 1), version) for path, version in targets))
                for kind, targets, _ in self.log if kind in ("DELETE", "POST")]
        known = [tuple(sorted((row["bucket"], row["key"], row["version_id"]) for row in rows))
                 for rows in of_request.values()]
        self.unsent = sorted(set(known) - set(sent))
        assert len(set(sent)) == len(sent) and set(sent) <= set(known), (sent, known)

        # What was left, by the last look at each object, or else by the answer about it.
        ends = {target(row): row["outcome"] for row in objects}
        for row in checks:
            assert row["operational_outcome"] == ends[target(row)], row
            enabled, found = row["post_enabled"] == "true", row["post_presence"]
            assert (found == "disabled") != enabled and (row["pre_presence"] == "disabled") == (row["pre_enabled"] == "false"), row
            looked = found not in ("disabled", "unattempted")
            accepted, tried = row["operational_outcome"] == "accepted", row["operational_outcome"] != "unattempted"
            left = found != "absent" if looked else not accepted
            assert [row[key] for key in VERIFICATION[-3:]] == [
                str(flag).lower() for flag in (looked and accepted and found != "absent",
                                               tried and found == "unresolved", left)], row
        assert sorted(map(target, residual)) == sorted(target(row) for row in checks if row["residual"] == "true")
        return total, {key: [row["key"] for row in rows] for key, rows in by_outcome.items() if rows}

    def measured(self):
        """The metrics count requests, and time those that had an answer."""
        (row,) = self.rows()
        assert row["OpType"] == "DELETE" and int(row["Size"]) == 0, row
        return int(row["CountSucc"]), int(row["CountFail"])


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def held(n, prefix="/fixture/a b/o"):
    return {f"{prefix}{i:04}": [("", b"x" * (10 + i % 7), {})] for i in range(n)}


def inventory(work, objects):
    """A committed list of every version of these objects."""
    path = work.with_name(work.name + "-input") / "verify-input.csv"
    path.parent.mkdir(exist_ok=True)
    # Commons CSV quotes more than it has to.
    plain = lambda text: not text or text[0] > "#" and text[-1] > " " and not set(text) & set(',"\r\n')
    quoted = lambda text: text if plain(text) else '"' + text.replace('"', '""') + '"'
    rows = [(*name[1:].split("/", 1), str(len(data)), version)
            for name, versions in objects.items() for version, data, _ in versions]
    rows.sort(key=lambda row: [row[i].encode() for i in (0, 1, 3)])
    path.write_text("".join(",".join(map(quoted, row)) + "\n" for row in [MANIFEST, *rows]), newline="")
    text, n = path.read_bytes(), len(rows)
    path.with_name("verify-input.complete.json").write_text(json.dumps({
        "version": 2, "status": "complete", "run_id": 77, "producer_kind": "cli_stager", "producer_id": "probe",
        "artifact": path.name, "source_record_count": n, "unique_record_count": n, "selected_record_count": n,
        "excluded_delete_marker_count": 0, "manifest_bytes": len(text), "manifest_sha256": sha(text)}))
    return path


def budget(failed=0, percent=None, grace=0):
    """A limit of failed objects, or of their part."""
    return {"mode": "fixed" if percent is None else "percentage", "maxFailedObjects": failed,
            "maxFailurePercent": percent or 0, "graceSeconds": grace}


BEFORE = {"preValidation": True, "verificationTimeoutMillis": 1000}
AFTER = {"postVerification": True, "verificationTimeoutMillis": 1000}
BOTH = BEFORE | AFTER


def config(path, batch, budget=budget(100), limits=None, storage=None, threads=2, op=None, step="delete", **settings):
    """The settings of a delete of all objects in a list, as the command line writes them."""
    given = {"provenance": "cli_stager", "expectedProducerId": "probe"}
    return {
        "storage": {"driver": {"limit": {"concurrency": threads}},
                    "integrity": {"mode": "metadata", "algorithm": "sha256", "input": given}} | (storage or {}),
        "item": {"type": "data", "input": {"file": str(path)}},
        "load": {"op": {"type": "delete", "delete": {"standalone": True, "batchSize": batch, "duration": bool(limits),
                                                     "selectionOrder": "canonical"} | settings,
                        "failureBudget": budget, "recycle": {"mode": False}, "retry": False,
                        "wait": {"finish": True}} | (op or {}),
                 "step": {"id": step} | ({"limit": limits} if limits else {})}}


def delete(work, objects, batch, *args, **settings):
    """A delete of all `objects` in an own script."""
    source = work.with_name(work.name + ".js")
    source.write_text(f"DeleteLoad.config({json.dumps(config(inventory(work, objects), batch, **settings))}).run();\n")
    return ["engine", f"--run-scenario={source}", "--run-id=77", "--output-metrics-average-period=0", *args]


def refuse(*ends, kind="POST", code="AccessDenied", text="not, \"yours\""):
    """An error for the objects with these last characters."""
    return lambda op, n, path, version: (code, text) if op == kind and path.endswith(ends) else None


def told(kind, number=1):
    """Something else instead of the answer to this batch, or to each."""
    return lambda op, n, entries, version: kind if op == "ANSWER" and number in (0, n) else None


@case
def every_object_of_a_batch_is_accounted_for(run, work):
    objects = held(7)
    for batch, sizes in ((3, [3, 3, 1]), (1, [1] * 7), (7, [7]), (1000, [7])):
        r = run(delete(work, objects, batch, **BOTH), objects=objects)
        total, ends = r.evidence()
        assert r.code == 0 and not r.objects and list(ends) == ["accepted"], (r.output, ends)
        assert sorted(len(targets) for kind, targets, _ in r.log if kind != "HEAD") == sorted(sizes), r.log
        assert r.count["HEAD"] >= 14 and r.measured() == (len(sizes), 0), r.count
        line = r.log_line("Standalone DELETE")
        assert "| INFO |" in line and "completed cleanly: fixed failed-object limit 100, operational failed" in line, line


@case
def a_setting_without_any_use_is_said(run, work):
    for delay, times in ("0s", 0), ("1s", 1):
        r = run(delete(work, held(2), 1, f"--item-output-delay={delay}"), objects=held(2))
        assert r.code == 0 and not r.objects, r.output
        assert (r.steps[-1] / "messages.log").read_text().count("item.output.delay has no effect") == times, delay


@case
def refused_objects_stay_within_the_budget(run, work):
    objects = held(7)
    r = run(delete(work, objects, 3, budget=budget(1), **BOTH), objects=objects, damage=refuse("4"))
    total, ends = r.evidence()
    assert r.code == 0 and ends["failed"] == ["a b/o0004"] and len(ends["accepted"]) == 6, (r.output, ends)
    assert list(r.objects) == ["/fixture/a b/o0004"] and r.measured() == (2, 1)
    (row,) = [row for row in r.file("delete.objects", OBJECTS) if row["outcome"] == "failed"]
    assert row["error_classification"] == "operational" and "AccessDenied" in row["error"], row
    line = r.log_line("Standalone DELETE")
    assert "| WARN |" in line and "completed within failure budget" in line and "percent=14.285714285714286%" in line, line


@case
def too_many_refused_objects_fail_the_step(run, work):
    objects = held(7)
    r = run(delete(work, objects, 3, budget=budget(), **AFTER), objects=objects, damage=refuse("4"))
    total, ends = r.evidence()
    assert r.code == 1 and ends["failed"] == ["a b/o0004"], (r.output, ends)
    assert "failed-object budget: fixed failed-object limit 0" in r.output and "| ERROR |" in r.log_line("Standalone DELETE")
    everything = lambda op, *_: ("InternalError", "") if op == "POST" else 403 if op == "DELETE" else None
    r = run(delete(work, objects, 3, **AFTER), objects=objects, damage=everything)
    total, ends = r.evidence()
    assert r.code == 1 and len(ends["failed"]) == 7 and total["requests_failed"] == 3, (r.output, ends)
    assert "zero fully successful requests" in r.output and len(r.objects) == 7, r.output


@case
def a_budget_ends_a_step_that_goes_on(run, work):
    objects = held(4000)
    slow = lambda op, n, path, version: ("slow" if op == "ANSWER" else ("AccessDenied", "no") if op == "POST"
                                         and path[-2:] in ("03", "04") else None)
    r = run(delete(work, objects, 10, budget=budget(5)), objects=objects, damage=slow)
    total, ends = r.evidence()
    assert r.code == 1 and "failed-object budget exceeded" in r.output and r.seconds < 20, r.output
    # The requests on their way add to it: two lanes with two refused objects.
    assert 6 <= len(ends["failed"]) <= 10 and len(ends["unattempted"]) > 3000, total
    # A part says nothing before its time of grace.
    for grace, code in ((0, 1), (30, 0)):
        some = held(200)
        early = lambda op, n, path, version: ("AccessDenied", "no") if op == "POST" and int(path[-4:]) < 8 else None
        r = run(delete(work, some, 10, budget=budget(percent=5, grace=grace)), objects=some, damage=early)
        total, ends = r.evidence()
        assert r.code == code and ("unattempted" in ends) == bool(code), (r.output, total)


@case
def a_late_success_does_not_mend_the_budget(run, work):
    def damage(op, n, path, version):
        if op == "ANSWER":
            time.sleep(0.2 if path[0][1] < "a b/o0030" else 1)
        elif op == "POST" and path < "/fixture/a b/o0030":
            return "AccessDenied", "no"
        return None
    objects = held(3000)
    r = run(delete(work, objects, 30, budget=budget(percent=60)), objects=objects, damage=damage)
    with fleet(work) as workers:
        several = run(delete(work, objects, 10, *workers.args, budget=budget(percent=60)), objects=objects, damage=damage)
    for r, nodes in (r, 1), (several, 3):
        total, ends = r.evidence(nodes)
        # A lane can send one more request before the controller notices.
        assert r.code == 1 and len(ends["failed"]) == 30 <= len(ends["accepted"]) <= 60, (r.output, total)
        line = r.log_line("Standalone DELETE")
        assert "outcome=FAILED, reason=failed-object budget exceeded" in line and "remains sticky" in line, line


@case
def a_percentage_just_above_the_limit_ends_the_step(run, work):
    """One half of each request fails, until the last ones would mend it."""
    objects = held(2000)
    with fleet(work, 2) as workers:
        for args, nodes in ([], 1), (workers.args, 2):
            def damage(op, n, path, version):
                if op == "ANSWER":
                    time.sleep(0.03)
                # Each of them has every n-th object, and ten in a request.
                elif op == "POST" and n <= 180 and int(path[-4:]) // nodes % 10 < 5:
                    return "AccessDenied", "no"
                return None
            r = run(delete(work, objects, 10, *args, threads=1, budget=budget(percent=49.9)), objects=objects, damage=damage)
            total, ends = r.evidence(nodes)
            assert r.code == 1 and len(ends["unattempted"]) > 1000, (r.output, total)
            assert "observed failure percent=50.0%, outcome=FAILED" in r.log_line("Standalone DELETE")


@case
def a_percentage_at_the_very_end_counts(run, work):
    """Nothing has succeeded for the first 450 ms. Then it is half of the objects, and the step is over."""
    together = threading.Barrier(2)
    with fleet(work, 2) as workers:
        # The controller can hear of all that only after the end.
        for silence in (0, 1.6):
            def damage(op, n, path, version):
                # The first 20 objects are in the first request of each worker.
                if op == "ANSWER":
                    if path[0][1] >= "a b/o0020":
                        time.sleep(0.45)
                    else:
                        if together.wait(20) == 0 and silence:
                            workers.silence_one(silence)
                        # Until then, the controller must not hear of failures from only one of them.
                        together.wait(20)
                elif op == "POST" and path < "/fixture/a b/o0020":
                    return "AccessDenied", "no"
                return None
            objects = held(40)
            r = run(delete(work, objects, 10, *workers.args, threads=1, budget=budget(percent=60)), objects=objects, damage=damage)
            total, ends = r.evidence(2)
            assert r.code == 1 and len(ends["failed"]) == len(r.objects) == 20, (silence, r.output, total)
            assert "observed failure percent=50.0%, outcome=FAILED" in r.log_line("Standalone DELETE")


@case
def a_controller_that_stands_still_invents_no_failures(run, work):
    """One worker is done at once, and everything of the other one fails later. That is never more than half."""
    still = threading.Event()
    def damage(op, n, path, version):
        if op == "ANSWER":
            first = path[0][1] < "a b/o0020"
            assert still.wait(20)
            if path[0][0] == "Error":
                time.sleep(0.35 if first else 1.9)
        elif op == "POST" and int(path[-1]) % 2:
            return "AccessDenied", "no"
        return None
    def act(process):
        pause(process.pid, 1.4)
        still.set()
    objects = held(40)
    with fleet(work, 2) as workers:
        r = run(delete(work, objects, 10, *workers.args, threads=1, budget=budget(percent=60)), objects=objects,
                damage=damage, stop=lambda server: server.count["POST"] == 2, act=act)
    total, ends = r.evidence(2)
    assert r.code == 0 and len(ends["failed"]) == len(ends["accepted"]) == 20, (r.output, total)
    assert "observed failure percent=50.0%, outcome=COMPLETED_WITHIN_BUDGET" in r.log_line("Standalone DELETE")


@case
def a_controller_that_stands_still_hides_no_failures(run, work):
    """The first request of both workers fails, and no other one. The controller hears nothing for almost as long as they
    wait for it."""
    stands, goes_on = threading.Event(), threading.Event()
    def damage(op, n, path, version):
        if op == "POST" and n <= 2:
            return "AccessDenied", "no"
        if op == "ANSWER" and n in (3, 4):
            time.sleep(0.55)
        elif op == "ANSWER":
            assert (stands if n <= 2 else goes_on).wait(20)
        return None
    def act(process):
        pause(process.pid, 12.5)
        stands.set()
        time.sleep(12)
        goes_on.set()
    objects = held(80)
    with fleet(work, 2) as workers:
        r = run(delete(work, objects, 10, *workers.args, threads=1, budget=budget(percent=60)), objects=objects,
                damage=damage, stop=lambda server: server.count["POST"] == 2, act=act)
    total, ends = r.evidence(2)
    assert r.code == 1 and len(ends["failed"]) == 20 and len(ends["accepted"]) >= 20, (r.output, total)
    assert "failed-object budget exceeded" in r.log_line("Standalone DELETE")


@case
def nothing_hides_failures_while_a_worker_has_not_started(run, work):
    """One worker fails at all its objects and is over, before the other one starts to delete all of its own."""
    other, looked = [], threading.Semaphore(0)
    with fleet(work, 2) as workers:
        class Known(Storage):
            def do_HEAD(self):
                if self.target()[0].endswith("01"):
                    other.append(workers.worker_at(self.client_address[1]))
                return super().do_HEAD()

        def damage(op, n, path, version):
            if op == "HEAD" and path.endswith("38"):
                assert all(looked.acquire(timeout=20) for _ in range(39))
                time.sleep(0.5)
                # The other one has nothing to look for any more, and has said so.
                pause(*other, 2.5)
            elif op == "HEAD":
                looked.release()
            elif op == "POST" and int(path[-1]) % 2 == 0:
                return "AccessDenied", "no"
            return None
        objects = held(40)
        r = run(delete(work, objects, 10, *workers.args, threads=1, budget=budget(percent=75, grace=1), **BEFORE), objects=objects,
                damage=damage, storage=Known)
    total, ends = r.evidence(2)
    times = [time for kind, _, time in r.log if kind == "POST"]
    assert times[2] - times[1] > 1.5 and len(ends["failed"]) == len(ends["accepted"]) == 20, (times, total)
    assert r.code == 1 and "observed failure percent=50.0%, outcome=FAILED" in r.log_line("Standalone DELETE"), r.output


@case
def a_late_report_hides_no_failures(run, work):
    """Everything fails for the first 500 ms. The controller hears of it from one worker only after 4 s."""
    begun, together = [], threading.Barrier(2)
    with fleet(work, 2) as workers:
        def damage(op, n, path, version):
            if op == "ANSWER":
                if n <= 2:
                    if together.wait(20) == 0:
                        workers.silence_one(4.2)
                        begun.append(time.monotonic())
                    # Until then, the controller must not hear of failures from only one of them.
                    together.wait(20)
                time.sleep(0.03)
            elif op == "POST" and (not begun or time.monotonic() < begun[0] + 0.5):
                return "AccessDenied", "no"
            return None
        objects = held(5000)
        r = run(delete(work, objects, 10, *workers.args, threads=1, budget=budget(percent=60)), objects=objects, damage=damage)
    total, ends = r.evidence(2)
    assert r.code == 1 and len(ends["unattempted"]) > 500, (r.output, total)
    # By the time of the report, the failures are far fewer than the budget allows.
    assert len(ends["accepted"]) > 2 * len(ends["failed"]), (r.output, total)
    assert "failed-object budget exceeded" in r.log_line("Standalone DELETE")


@case
def an_answer_that_cannot_be_right_ends_the_step(run, work):
    objects = held(7)
    for reply, reason in (
            (lambda entries: entries[1:], "DELETE response is missing requested identities"),
            (lambda entries: [*entries, entries[0]], "DELETE response contains a duplicate identity"),
            (lambda entries: [("Deleted", "other", ""), *entries[1:]], "DELETE response contains an unexpected identity"),
            (lambda entries: answer(entries).replace(b"<Deleted>", b"<Deleted invalid>", 1), ""),
            (lambda entries: b"<Error/>", ""), (lambda entries: b"", ""), (lambda entries: b"<DeleteResult", "")):
        damage = lambda op, n, entries, version: reply(entries) if op == "ANSWER" and n == 1 else None
        r = run(delete(work, objects, 3, budget=budget(100), threads=1), objects=objects, damage=damage)
        total, ends = r.evidence()
        assert r.code == 1 and len(ends["failed"]) == 3 and len(ends["unattempted"]) == 4, (r.output, total)
        errors = {(row["error_classification"], row["error"]) for row in r.file("delete.objects", OBJECTS) if row["error"]}
        ((kind, error),) = errors
        assert kind == "protocol" and reason in error, errors
        assert "outside operational budget room" in r.output, r.output


@case
def a_request_without_an_answer_fails_all_its_objects(run, work):
    objects = held(7)
    for kind in (503, 403, "cut"):
        r = run(delete(work, objects, 3, **AFTER), objects=objects, damage=told(kind))
        total, ends = r.evidence()
        assert r.code == 0 and len(ends["failed"]) == 3 and r.measured() == (2, 1), (r.output, total)
        rows = [row for row in r.file("delete.objects", OBJECTS) if row["outcome"] == "failed"]
        assert {(row["error_classification"], row["error"]) for row in rows} == {
            ("operational", "S3 DELETE request failed at the transport or service boundary")}, rows
        timed = [int(row["duration_us"]) > 0 for row in r.file("delete.requests", REQUESTS)]
        assert sum(timed) == (2 if kind == "cut" else 3), (kind, timed)
        # The server did delete them, which the last look finds.
        assert not r.file("items", MANIFEST), r.file("items", MANIFEST)


@case
def an_object_that_was_not_there_prevents_the_step(run, work):
    objects = held(7)
    there = {path: versions for path, versions in objects.items() if path[-1] != "2"}
    r = run(delete(work, objects, 3, **BOTH), objects=there)
    total, ends = r.evidence()
    assert r.code == 1 and list(ends) == ["unattempted"] and len(r.objects) == 6, (r.output, total)
    assert "strict pre-validation failed for 1 selected identity/identities before timing" in r.output, r.output
    found = Counter((row["pre_presence"], row["post_presence"]) for row in r.file("delete.verification", VERIFICATION))
    assert found == {("present", "unattempted"): 6, ("absent", "unattempted"): 1}, found
    assert not list(r.steps[-1].glob("metrics*")) and len(r.file("items", MANIFEST)) == 7
    # Without that look it is as good as deleted.
    r = run(delete(work, objects, 3, **AFTER), objects=there)
    assert r.code == 0 and list(r.evidence()[1]) == ["accepted"], r.output


@case
def the_last_look_finds_what_the_service_kept(run, work):
    objects = held(7)
    r = run(delete(work, objects, 3, **AFTER), objects=objects,
            damage=lambda op, n, path, version: "kept" if op == "POST" and path.endswith("1") else None)
    total, ends = r.evidence()
    assert r.code == 1 and len(ends["accepted"]) == 7 and len(r.file("items", MANIFEST)) == 1, (r.output, total)
    assert "post-verification reported correctness or inconclusive failures" in r.output, r.output
    r = run(delete(work, objects, 3, **AFTER), objects=objects,
            damage=lambda op, n, path, version: 500 if op == "HEAD" and path.endswith("1") else None)
    total, ends = r.evidence()
    found = Counter(row["post_presence"] for row in r.file("delete.verification", VERIFICATION))
    assert r.code == 1 and found == {"absent": 6, "unresolved": 1}, (r.output, found)
    line = r.log_line("unresolved after")
    assert "post-verification left 1 selected identity/identities unresolved after" in line and "last cause: HTTP 500" in line, line
    # An object can take a while to disappear.
    shown = Counter()
    def later(op, n, path, version):
        if op == "HEAD" and path.endswith("1"):
            shown[path] += 1
            return "there" if shown[path] < 4 else None
    r = run(delete(work, objects, 3, **AFTER), objects=objects, damage=later)
    assert r.code == 0 and not r.file("items", MANIFEST), r.output


@case
def a_timed_step_needs_enough_objects(run, work):
    objects = held(3000)
    slow = lambda op, *_: "slow" if op in ("DELETE", "ANSWER") else None
    for batch in (1, 10):
        r = run(delete(work, objects, batch, limits={"time": "2s"}), objects=objects, damage=slow)
        total, ends = r.evidence()
        assert r.code == 0 and ends["accepted"] and ends["unattempted"] and len(ends) == 2, (r.output, total)
        assert 2 < r.seconds < 15 and r.custody()["stop"] == "Deadline", r.seconds
    r = run(delete(work, held(7), 1, limits={"time": "30s"}), objects=held(7))
    total, ends = r.evidence()
    assert r.code == 1 and "inventory slice exhausted before the requested duration" in r.output, r.output
    assert total["objects_accepted"] == 7 and r.seconds < 15, total


@case
def a_count_limits_the_requests(run, work):
    objects = held(20)
    r = run(delete(work, objects, 3, op={"limit": {"count": 2}}), objects=objects)
    total, ends = r.evidence()
    assert r.code == 0 and total["requests_attempted"] == 2 and len(r.objects) == 14, (r.output, total)


@case
def buckets_take_turns_and_never_share_a_request(run, work):
    objects = held(4, "/fixture/o") | held(2, "/other/o") | held(3, "/third/o")
    r = run(delete(work, objects, 1, threads=1), objects=objects)
    r.evidence()
    order = [targets[0][0].split("/")[1] for kind, targets, _ in r.log if kind == "DELETE"]
    assert r.code == 0 and order == ["fixture", "other", "third"] * 2 + ["fixture", "third", "fixture"], order
    r = run(delete(work, objects, 3, threads=1), objects=objects)
    total, _ = r.evidence()
    sizes = [(kind, len(targets)) for kind, targets, _ in r.log if kind != "HEAD"]
    assert sizes == [("POST", 3), ("DELETE", 1), ("POST", 2), ("POST", 3)], sizes


@case
def every_version_is_an_object(run, work):
    objects = {f"/fixture/v{i}": [(f"id-{i}-{n}", b"x" * n, {}) for n in range(1, 4)] for i in range(4)}
    for batch in (1, 5):
        r = run(delete(work, objects, batch, **BOTH), objects=objects)
        total, ends = r.evidence()
        assert r.code == 0 and total["objects_accepted"] == 12 and not r.objects, (r.output, total)


@case
def unusual_keys_are_deleted(run, work):
    keys = ["a&b<c>\"d'", "é/ü", "trailing ", " leading", "a,b", "a\"b", "+%2B", "a?b#c", "tab\there", "-", "x//y", "😀"]
    objects = {f"/fixture/{key}": [("", b"x", {})] for key in keys}
    for batch in (1, 5, 1000):
        r = run(delete(work, objects, batch, **BOTH), objects=objects)
        assert r.code == 0 and not r.objects, (r.output, r.objects)
        r.evidence()
    # XML has no way to name this one, so its request cannot exist.
    objects = held(5, "/fixture/o") | {"/fixture/o0001\x01": [("", b"x", {})]}
    r = run(delete(work, objects, 2, threads=1, **AFTER), objects=objects)
    total, ends = r.evidence()
    assert r.code == 0 and total["requests_failed"] == 1 and len(r.objects) == 2 and len(r.unsent) == 1, (r.output, total)


@case
def nobody_waits_forever_for_an_answer(run, work):
    objects = held(20)
    for batch, unresolved in ((3, 6), (1, 2)):
        r = run(delete(work, objects, batch, "--load-op-wait-limit=1", limits={"time": "1s"}, **AFTER), objects=objects,
                damage=lambda op, *_: "late" if op in ("DELETE", "ANSWER") else None)
        total, ends = r.evidence()
        assert r.code == 1 and len(ends["unresolved"]) == unresolved and total["requests_unresolved"] == 2, (r.output, total)
        text = f"has {unresolved} unresolved object identity/identities after the configured 1-second drain bound"
        assert text in r.output and len(ends["unattempted"]) == 20 - unresolved, (r.output, total)
        assert "scheduled=10" in r.log_line("phase timing"), r.log_line("phase timing")


@case
def a_cancelled_step_says_what_it_did(run, work):
    objects = held(3000)
    slow = lambda op, *_: "slow" if op == "ANSWER" else None
    r = run(delete(work, objects, 10, **AFTER), objects=objects, damage=slow, stop=lambda server: server.count["POST"] > 5)
    total, ends = r.evidence()
    assert r.code != 0 and ends["accepted"] and ends["unattempted"] and "cancelled" in r.output, (r.output, total)
    assert len(r.objects) == 3000 - len(ends["accepted"]), total


@case
def a_cancelled_look_still_counts(run, work):
    objects = held(3)
    def damage(op, n, path, version):
        if op == "HEAD" and n == 2:
            time.sleep(1)
        return "kept" if op == "POST" else None
    r = run(delete(work, objects, 3, threads=1, **AFTER), objects=objects, damage=damage, stop=lambda server: server.count["HEAD"] > 1)
    total, ends = r.evidence()
    assert r.code != 0 and len(ends["accepted"]) == 3 and r.count["HEAD"] == 2, (r.output, total)
    assert [row["key"] for row in r.file("items", MANIFEST)] == ["a b/o0000"], r.file("items", MANIFEST)
    # One of several workers is stopped while it looks, and the others are ready.
    objects = held(6)
    with fleet(work) as workers:
        r = run(delete(work, objects, 1, *workers.args, threads=1, **AFTER | {"verificationTimeoutMillis": 9000}), objects=objects,
                damage=lambda op, n, path, version: time.sleep(3) if op == "HEAD" and path[-1] == "2" else None,
                stop=lambda server: server.count["HEAD"] > 4 and time.sleep(0.5) is None)
        total, ends = r.evidence(3)
    found = Counter(row["post_presence"] for row in r.file("delete.verification", VERIFICATION))
    assert r.code != 0 and len(ends["accepted"]) == 6 and found == {"absent": 4, "unattempted": 2}, (r.output, found)
    assert not r.file("items", MANIFEST), r.file("items", MANIFEST)


@case
def a_nic_set_does_the_same(run, work):
    objects = held(40)
    for batch in (1, 7):
        r = run(delete(work, objects, batch, "--storage-net-interfaces=lo", threads=4, **BOTH), objects=objects,
                damage=lambda op, n, path, version: refuse("7")(op, n, path, version)
                or (403 if op == "DELETE" and path.endswith("7") else None))
        total, ends = r.evidence()
        assert r.code == 0 and len(ends["failed"]) == 4 and len(r.objects) == 4, (r.output, total)
        assert (r.steps[-1] / "nic.paths.csv").exists()


@case
def workers_delete_as_one_host_does(run, work):
    objects = held(41)
    damage = refuse("07", "20", "33")
    with fleet(work) as workers:
        r = run(delete(work, objects, 4, *workers.args, budget=budget(3), **BOTH), objects=objects, damage=damage)
    total, ends = r.evidence(3)
    assert r.code == 0 and len(r.objects) == 3, r.output
    assert {name: len(keys) for name, keys in ends.items()} == {"accepted": 38, "failed": 3}, ends
    assert r.measured() == (total["requests_full_success"], total["requests_partial"]) and total["requests_attempted"] == 12
    assert r.count["HEAD"] >= 82
    assert "completed within failure budget" in r.log_line("Standalone DELETE")


@case
def workers_share_one_budget(run, work):
    objects = held(2400)
    # Each worker may fail as many objects as it does, but all of them together may not.
    def damage(op, n, path, version):
        return "slow" if op == "ANSWER" else ("AccessDenied", "no") if op == "POST" and int(path[-4:]) < 30 else None
    with fleet(work) as workers:
        for limit, code in ((budget(29), 1), (budget(30), 0), (budget(percent=3), 1), (budget(percent=3, grace=30), 0)):
            r = run(delete(work, objects, 10, *workers.args, budget=limit), objects=objects, damage=damage)
            total, ends = r.evidence(3)
            assert r.code == code and len(ends["failed"]) == 30, (limit, r.output, total)
            assert len(ends.get("unattempted", [])) > 1000 if code else "unattempted" not in ends, (limit, total)
            assert ("failed-object budget exceeded" in r.output) == bool(code), r.output
        # An answer that cannot be right ends the work of all.
        r = run(delete(work, objects, 10, *workers.args), objects=objects,
                damage=lambda op, n, entries, version: b"" if op == "ANSWER" and n == 20 else damage(op, n, entries, version))
        total, ends = r.evidence(3)
        assert r.code == 1 and len(ends["unattempted"]) > 1000 and "outside operational budget room" in r.output, r.output


@case
def no_worker_starts_if_another_misses_an_object(run, work):
    objects = held(40)
    there = {path: versions for path, versions in objects.items() if path[-2:] not in ("07", "10", "12")}
    with fleet(work) as workers:
        r = run(delete(work, objects, 3, *workers.args, **BOTH), objects=there)
        total, ends = r.evidence(3)
        assert r.code == 1 and list(ends) == ["unattempted"] and len(r.objects) == 37, (r.output, total)
        assert "strict pre-validation failed for 3 selected identity/identities before timing" in r.output, r.output
        found = Counter((row["pre_presence"], row["post_presence"]) for row in r.file("delete.verification", VERIFICATION))
        assert found == {("present", "unattempted"): 37, ("absent", "unattempted"): 3}, found
        assert not list(r.steps[-1].glob("metrics*")) and len(r.file("items", MANIFEST)) == 40
        # The looks have as much time as they need, each in its own limit.
        r = run(delete(work, objects, 3, *workers.args, limits={"time": "3s"}, **BEFORE), objects=objects,
                damage=lambda op, *_: time.sleep(0.5) if op == "HEAD" else None)
        # The first worker without work ends the step for all.
        assert r.code == 1 and "inventory slice exhausted" in r.output and len(r.objects) < 40, (r.output, r.evidence(3))


@case
def workers_need_not_all_have_objects(run, work):
    with fleet(work) as workers:
        for n, batch in ((1, 1), (2, 1), (2, 100), (4, 3)):
            objects = held(n)
            r = run(delete(work, objects, batch, *workers.args, **BOTH), objects=objects)
            total, ends = r.evidence(3)
            assert r.code == 0 and not r.objects and total["requests_attempted"] == min(n, 4 if batch == 1 else 3), r.output
            assert r.measured() == (total["requests_attempted"], 0), total
        # No worker may run out of objects before the time is over.
        objects, slow = held(2400), lambda op, *_: "slow" if op == "ANSWER" else None
        r = run(delete(work, objects, 10, *workers.args, limits={"time": "1s"}), objects=objects, damage=slow)
        total, ends = r.evidence(3)
        assert r.code == 0 and len(ends) == 2 and ends["unattempted"], (r.output, total)
        r = run(delete(work, held(2), 10, *workers.args, limits={"time": "60s"}), objects=held(2))
        total, ends = r.evidence(3)
        assert r.code == 1 and "inventory slice exhausted before the requested duration" in r.output, r.output
        assert r.seconds < 40, r.seconds
        # The others stop when one has run out.
        objects = held(600)
        r = run(delete(work, objects, 1, *workers.args, limits={"time": "30s"}), objects=objects,
                damage=lambda op, n, path, version: "slow" if int(path[-4:]) % 3 == 1 else None)
        total, ends = r.evidence(3)
        assert r.code == 1 and "inventory slice exhausted before the requested duration" in r.output, r.output
        assert len(ends["unattempted"]) > 100 and len(ends["accepted"]) > 200, total


@case
def workers_take_turns_in_each_bucket(run, work):
    objects = held(7, "/fixture/o") | {path: versions for i in range(120) for path, versions in held(2, f"/b{i:03}/o").items()}
    with fleet(work) as workers:
        for batch in (1, 4):
            r = run(delete(work, objects, batch, *workers.args, **BOTH), objects=objects, damage=lambda op, n, path, version:
                    403 if op == "DELETE" and path == "/b007/o0001" else ("no", "no") if path == "/b007/o0001" else None)
            total, ends = r.evidence(3)
            assert r.code == 0 and list(r.objects) == ["/b007/o0001"] and ends["failed"] == ["o0001"], (r.output, total)


@case
def workers_stop_together(run, work):
    objects = held(3000)
    slow = lambda op, *_: "slow" if op == "ANSWER" else None
    with fleet(work) as workers:
        r = run(delete(work, objects, 10, *workers.args, **AFTER), objects=objects, damage=slow,
                stop=lambda server: server.count["POST"] > 20)
        total, ends = r.evidence(3)
        assert r.code != 0 and ends["accepted"] and ends["unattempted"] and "cancelled" in r.output, (r.output, total)
        assert len(r.objects) == 3000 - len(ends["accepted"]), total
        # Each waits only so long for the last answers.
        r = run(delete(work, held(60), 3, "--load-op-wait-limit=1", *workers.args, limits={"time": "1s"}),
                objects=held(60), damage=lambda op, *_: "late" if op == "ANSWER" else None)
        total, ends = r.evidence(3)
        assert r.code == 1 and len(ends["unresolved"]) == 18 and total["requests_unresolved"] == 6, (r.output, total)
        assert "has 18 unresolved object identity/identities after the configured 1-second drain bound" in r.output, r.output


@case
def a_lost_worker_leaves_the_files_of_the_others(run, work):
    objects = held(3000)
    with fleet(work) as workers:
        r = run(delete(work, objects, 10, *workers.args, **AFTER), objects=objects, act=workers.kill_one,
                damage=lambda op, *_: "slow" if op == "ANSWER" else None, stop=lambda server: server.count["POST"] > 20)
    step = r.steps[-1]
    found = {path.name for name in FILES for path in step.glob(f"{name}*")}
    lost = {name.split(".node-")[1] for name in found}
    assert r.code == 1 and len(lost) == 2 and len(found) == 2 * len(FILES), (r.output, found)
    assert "incomplete worker evidence" in r.output and not (step / "delete.complete.json").exists(), r.output
    # What was to be deleted is still known.
    assert len(manifest(step / "verify-input.csv")) == 3000


@case
def workers_with_a_nic_set_do_the_same(run, work):
    objects = held(40)
    with fleet(work) as workers:
        r = run(delete(work, objects, 3, "--storage-net-interfaces=lo", *workers.args, threads=4, **BOTH), objects=objects,
                damage=lambda op, n, path, version: refuse("7")(op, n, path, version)
                or (403 if op == "DELETE" and path.endswith("7") else None))
        total, ends = r.evidence(3)
    assert r.code == 0 and len(ends["failed"]) == 4 and len(r.objects) == 4, (r.output, total)
    assert len(list(r.steps[-1].glob("nic.paths.node-00?.csv"))) == 3


@case
def settings_are_checked_before_any_request(run, work):
    objects = held(3)
    for text, more in (
            ("batchSize must be between 1 and 1000", {"batch": 0}),
            ("batchSize must be between 1 and 1000", {"batch": 1001}),
            ("requires a positive load-step-limit-time", {"duration": True}),
            ("cannot use load-op-limit-count", {"limits": {"time": "1s"}, "op": {"limit": {"count": 1}}}),
            ("does not support recycle mode", {"op": {"recycle": {"mode": True}}}),
            ("does not support load-op-retry", {"op": {"retry": True}}),
            ("cannot use load-op-shuffle", {"op": {"shuffle": True}}),
            ("selectionOrder must be canonical", {"selectionOrder": "random"}),
            ("verificationTimeoutMillis must be positive", BEFORE | {"verificationTimeoutMillis": 0}),
            ("must be fixed or percentage", {"budget": {"mode": "some"}}),
            ("storage-integrity-mode=metadata", {"storage": {"integrity": {"mode": "none"}}})):
        more = {"batch": 2} | more
        r = run(delete(work, objects, more.pop("batch"), **more), objects=objects)
        assert r.code == 1 and text in r.output and not r.log, (text, r.output, r.log)


def spt(*args):
    """The command line, with settings that other tests do not use."""
    return ["delete", "-t", "2", "--delete-batch-size", "7", *args]


def setup(r):
    """How long the command line says that the phases before the delete took."""
    text = (r.steps[r.at] / "config.yaml").read_text()
    found = dict(re.findall(r'"?(seedMillis|discoveryMillis|workflowStartedEpochNanos)"?: (\d+)', text))
    assert abs(time.time() - int(found.pop("workflowStartedEpochNanos")) / 1e9) < 120, text
    return {key: int(value) for key, value in found.items()}


@case
def a_seeded_run_deletes_only_its_own_objects(run, work):
    others = held(9, "/fixture/team/root/")
    for versioned in (False, True):
        for prefix, root in (("/team/root/", "team/root/"), ("", "")):
            r = run(spt("-n", "30", "--prefix", prefix, "--verify"), objects=others, versioned=versioned)
            total, ends = r.evidence()
            assert r.code == 0 and len(ends["accepted"]) == 30 and r.objects == others, (r.output, total)
            assert r.count["PUT"] == 30 and r.count["POST"] == 5 and r.measured() == (5, 0), r.count
            (run_id,) = {key.removeprefix(root + "spt-delete-").split("/")[0] for key in ends["accepted"]}
            assert run_id == str(json.loads((r.steps[0] / "written.complete.json").read_text())["run_id"])
            rows = manifest(r.steps[1] / "verify-input.csv")
            assert {row[2] for row in rows} == {"1024"} and all(bool(row[3]) == versioned for row in rows), rows[:3]
            assert list(setup(r)) == ["seedMillis"] and setup(r)["seedMillis"] < r.seconds * 1000, setup(r)
            assert "DELETE selection order: canonical" in r.output and "Verification disabled" not in r.output
            assert not r.extra(), r.work


@case
def without_options_2500_objects_go_in_batches_of_100(run, work):
    r = run(["delete"])
    total, ends = r.evidence()
    assert r.code == 0 and len(ends["accepted"]) == 2500 and not r.objects, (r.output, total)
    assert r.count == {"PUT": 2500, "POST": 25, "plain": 2500} and "Verification disabled; results" in r.output, r.count
    assert "Warning" not in r.output, r.output
    r = run(["delete", "-t", "4", "-n", "399"])
    assert r.code == 0 and "399 objects are too few for 4 concurrent requests of 100 objects" in r.output, r.output


@case
def a_timed_run_seeds_enough_and_cleans_up(run, work):
    slow = lambda op, *_: "slow" if op == "ANSWER" else None
    for more in ([], ["--verify", "--verification-timeout=1s"], ["--interfaces", "lo"]):
        r = run(spt("-d", "1s", "--seed-objects", "800", "--cleanup", *more), damage=slow, versioned=True)
        assert r.code == 0 and not r.objects and r.count["PUT"] == 800, r.output
        # The cleanup also deletes the version that this run has created, and no other one.
        assert all(version.startswith("v") for kind, targets, _ in r.log if kind in ("POST", "DELETE") for _, version in targets), r.log
        left = 800 - 7 * r.count["POST"]
        assert left > 100 and r.count["DELETE"] == left, r.count
        text = f"-cleanup: seeded DELETE cleanup completed in "
        assert text in r.output and f"(selected={left}, succeeded={left}, failed=0); benchmark verdict unch" in r.output, r.output
        cleaned = r.measured_step(left)
        total, ends = r.evidence()
        assert sorted(f"/fixture/{key}" for key in ends["unattempted"]) == cleaned, total
    r = run(spt("-d", "30s", "--seed-objects", "20", "--cleanup"))
    total, ends = r.evidence()
    assert r.code == 1 and "exhausted before the requested duration" in r.output and len(ends["accepted"]) == 20, r.output
    assert len(r.steps) == 2 and "-cleanup DELETE" not in r.output, r.output


@case
def a_cleanup_never_changes_the_verdict(run, work):
    # Three of 30 objects cannot be deleted in a batch.
    bad = lambda op, n, path, version: refuse("5")(op, n, path, version)
    for more, code in ([], 0), (["--max-failed-objects", "2"], 1), (["--max-failure-percent=0", "--verify", "--verification-timeout=1s"], 1):
        r = run(spt("-n", "30", "--cleanup", "--engine-override=item.naming.type=serial",
                    "--engine-override=item.naming.radix=10", *more), damage=bad)
        assert r.code == code and not r.objects, (more, r.output)
        cleaned = r.measured_step(r.count["DELETE"])
        total, ends = r.evidence()
        left = ends["failed"] + ends.get("unattempted", [])
        assert len(ends["failed"]) in (1, 2, 3) and sorted(f"/fixture/{key}" for key in left) == cleaned, (total, ends)
        assert ("failed-object budget" in r.output) == (code == 1), r.output
    for code, more in (0, []), (1, ["--max-failed-objects=0"]):
        r = run(spt("-n", "30", "--cleanup", "--engine-override=item.naming.type=serial",
                    "--engine-override=item.naming.radix=10", *more),
                damage=lambda op, n, path, version: 403 if op == "DELETE" else bad(op, n, path, version))
        assert r.code == code and len(r.objects) == r.count["DELETE"] > 0, (r.output, r.count)
        assert "seeded DELETE cleanup completed with errors after" in r.output and "verdict unchanged: " in r.output, r.output


@case
def a_cancelled_run_cleans_nothing_up(run, work):
    for kind in "PUT", "POST":
        r = run(spt("-n", "3000", "--cleanup"), stop=lambda server, kind=kind: server.count[kind] > 20,
                damage=lambda op, *_: "slow" if op == "ANSWER" else None)
        assert r.code == 1 and r.objects and not r.count["DELETE"] and "cancelled" in r.output, (r.output, r.count)
        assert "-cleanup DELETE" not in r.output and len(r.steps) == (1 if kind == "PUT" else 2), r.output


@case
def a_failed_seed_deletes_nothing(run, work):
    r = run(spt("-n", "40", "--cleanup"), mode="refuse-some")
    assert r.code == 1 and not r.count["POST"] + r.count["DELETE"] and len(r.steps) == 1, (r.output, r.count)
    assert "cleanup skipped" in r.output and r.objects, r.output


@case
def a_cleanup_takes_no_list_of_others(run, work):
    others = held(2, "/fixture/a/")
    text = "bucket,key,size,version_id\nfixture,a/0000,10,\n"
    runs = work.with_name(work.name.removesuffix("-files"))
    # The last one comes last.
    steps = lambda name: sorted(runs.glob(f"*/log/*-{name}"), key=lambda path: path.stat().st_ctime_ns)

    def before(op, *_):
        if op == "PUT":
            (seed,) = steps("seed")
            step = seed.with_name(seed.name.replace("mt-001-", "mt-002-").removesuffix("seed") + "delete")
            step.mkdir()
            (step / "items.csv").write_text(text)
            return 403

    r = run(spt("-n", "1", "--cleanup"), objects=others, damage=before)
    assert r.code == 1 and r.objects == others and not r.count["DELETE"] + r.count["POST"], (r.output, r.log)
    assert "cleanup skipped, as the delete did not leave its items.csv" in r.output, r.output

    def during(op, n, *_):
        if op == "POST" and n == 1:
            path = steps("delete")[-1] / "verify-input.csv"
            if "a/0000" not in (rows := path.read_text()):
                other = path.with_name("other.csv")
                other.write_text(text + "".join(row + "\n" for row in rows.splitlines()[2:]))
                other.replace(path)
        return 503 if op == "ANSWER" and n == 1 else None

    r = run(spt("-n", "14", "--cleanup"), objects=others, damage=during)
    assert r.code == 1 and others.items() <= r.objects.items() and not r.count["DELETE"], (r.output, r.log)
    assert "verify-input.csv is not the list of this step any more" in r.output and "cleanup skipped" in r.output, r.output
    left = {path.name for path in r.steps[1].iterdir()}
    assert not left & {"items.csv", "delete.complete.json"} and "items.node-000.csv" in left, left

    def beside(op, *_):
        if op == "POST":
            (steps("delete")[-1] / "items.csv").write_text(text)

    r = run(spt("-n", "2", "--cleanup"), objects=others, damage=beside)
    assert r.code == 1 and r.objects == others and not r.count["DELETE"] and r.count["POST"] == 1, (r.output, r.log)
    assert "cleanup skipped" in r.output and not (r.steps[1] / "delete.complete.json").exists(), r.output

    # What another run has left belongs together, but not to this one.
    earlier = run(delete(work, others, 1), objects=others,
                  damage=lambda op, n, path, version: 403 if path.endswith("0000") else None).steps[0]
    assert "a/0000" in (earlier / "items.csv").read_text()

    def copied(op, *_):
        if op == "POST":
            for name in "items.csv", "delete.complete.json":
                shutil.copy(earlier / name, steps("delete")[-1])

    r = run(spt("-n", "2", "--cleanup"), objects=others, damage=copied)
    assert r.code == 1 and r.objects == others and not r.count["DELETE"] and "cleanup skipped" in r.output, (r.output, r.log)
    r = run(spt("-n", "2", "--cleanup"), objects=others, damage=lambda op, *_: op == "POST" and os.mkfifo(steps("delete")[-1] / "items.csv"))
    assert r.code == 1 and r.objects == others and not r.count["DELETE"] and "cleanup skipped" in r.output, (r.output, r.log)


@case
def a_time_limit_of_the_run_hides_no_broken_budget(run, work):
    service = {"driver": {"type": "s3", "limit": {"concurrency": 2}}}
    given = {"net.node.addrs": "127.0.0.1", "net.node.port": "PORT", "auth.uid": "fixture", "auth.secret": integrity.SECRET,
             "auth.version": "4"}
    target = [f"--engine-override=storage.{name}={value}" for name, value in given.items()]
    with fleet(work, 2) as workers:
        for i, more in enumerate(([], workers.args)):
            made, script = work.with_name(f"limited-{i}.csv"), work.with_name(f"limited-{i}.js")
            # Workers can need some time to begin. An answer that is late comes after the limit.
            limit = 5 if more else 2
            late = limit + 1.0
            write = {"storage": service | {"integrity": {"mode": "metadata", "algorithm": "sha256"}},
                     "item": {"data": {"size": "10"}, "output": {"path": "/fixture", "file": str(made)}},
                     "load": {"op": {"limit": {"count": 40}}, "step": {"id": "first"}}}
            source = {"provenance": "engine_step", "expectedProducerId": "first"}

            def stopped(damage, time="0", code=1, lanes=2, limit=limit, drain=30, **settings):
                """A short run that creates objects and deletes them like that."""
                for old in made.parent.glob(made.stem + "*"):
                    old.unlink()
                remove = config(made, 1, budget=budget(2), storage=service | {
                    "integrity": {"mode": "metadata", "algorithm": "sha256", "input": source}})
                remove["load"]["op"]["delete"] |= settings | {"duration": time != "0"}
                remove["load"]["step"]["limit"] = {"time": time}
                remove["load"]["op"]["wait"] = {"limit": drain}
                remove["storage"]["driver"] = {"type": "s3", "limit": {"concurrency": lanes}}
                script.write_text(f"CreateLoad.config({json.dumps(write)}).run();\nDeleteLoad.config({json.dumps(remove)}).run();\n")
                r = run(["--scenario", str(script), f"--auto-terminate-seconds={limit}", *target, *more], damage=damage)
                assert r.code == code, (more, r.output[-900:])
                return r
            # The step is over its budget and still waits for the first answer.
            r = stopped(lambda op, n, *_: None if op != "DELETE" else late if n == 1 else 403)
            assert "run cancelled: Standalone DELETE failed-object budget" in r.output, r.output[-900:]
            log = (r.steps[0] / "messages.log").read_text()
            assert r.steps[0].name == "delete" and "was cancelled; failure-budget status only" in log, log
            # The objects are still there. The first worker waits for an answer, and the other knows it for certain.
            r = stopped(lambda op, n, *_: None if op != "DELETE" else late if n == 1 and more else "kept",
                        **AFTER | {"verificationTimeoutMillis": 300 if more else 20000})
            assert "run cancelled: Standalone DELETE post-verification reported" in r.output, r.output[-900:]
            # Later looks without an answer do not change that.
            if not more:
                r = stopped(lambda op, n, *_: "kept" if op == "DELETE" else 500 if op == "HEAD" and n > 40 else None,
                            **AFTER | {"verificationTimeoutMillis": 20000})
                assert "run cancelled: Standalone DELETE post-verification reported" in r.output, r.output[-900:]
            # There were too few objects for the time.
            r = stopped(lambda op, *_: time.sleep(late) if op == "HEAD" else None, time="30s",
                        **AFTER | {"verificationTimeoutMillis": 20000})
            assert "run cancelled: Standalone DELETE inventory slice exhausted" in r.output, r.output[-900:]
            # So it is if the last requests still wait for their answers.
            last = 36 if more else 38
            r = stopped(lambda op, n, *_: late if op == "DELETE" and n > last else None, time="30s")
            assert "run cancelled: Standalone DELETE inventory slice exhausted" in r.output, r.output[-900:]
            assert more or not r.objects, r.objects
            # A step whose own time was over before is complete, also if it waits for all its objects.
            r = stopped(lambda op, *_: limit + 3.0 if op == "DELETE" else None, time="1s", code=0, lanes=40, limit=limit + 2)
            assert f"stopped at the {limit + 2} s deadline" in r.output and not r.objects, r.output[-900:]
            assert r.custody(0)["stop"] == "Deadline", r.custody(0)
            # Nor did it need more objects if the answers came after that time.
            slow = limit + 3.0
            r = stopped(lambda op, *_: slow if op == "DELETE" else None, time=f"{limit + 1}s", code=0, lanes=40)
            assert not r.objects and r.custody(0)["stop"] == "Cancelled", (r.custody(0), r.output[-900:])
            # That says nothing about another worker, whose last answer came before.
            if more:
                def waits(op, n, path, *_):
                    if op != "DELETE":
                        return None
                    # The workers take turns at the rows of the list.
                    names = [f"/{bucket}/{key}" for bucket, key, *_ in integrity.manifest(made)]
                    return limit + (1.0 if names.index(path) % 2 else 6.0)
                r = stopped(waits, time=f"{limit + 3}s", lanes=40)
                assert "run cancelled: Standalone DELETE inventory slice exhausted" in r.output, r.output[-900:]
            # Without an answer that can never be known.
            r = stopped(lambda op, *_: slow if op == "DELETE" else None, time="30s", lanes=40, drain=1)
            assert "run cancelled with unreconciled operations" in r.output, r.output[-900:]
            # Nobody knows yet whether all objects are there.
            r = stopped(lambda op, n, *_: None if op != "HEAD" else 404 if n == 3 else time.sleep(late) if n > 3 else None,
                        preValidation=True, verificationTimeoutMillis=20000)
            assert "run cancelled before the step had looked for all its objects" in r.output, r.output[-900:]
            assert not r.count["DELETE"] and len(r.objects) == 40, (r.count, r.output)


@case
def a_worker_lost_in_a_cleanup_does_not_change_the_verdict(run, work):
    def damage(op, n, path, version):
        time.sleep(0.1 if op == "DELETE" else 0)
        return ("AccessDenied", "no") if op == "POST" and n < 50 else None
    with fleet(work) as workers:
        r = run(spt("-n", "700", "--cleanup", *workers.args), damage=damage, act=workers.kill_one,
                stop=lambda server: server.count["DELETE"] > 5)
    assert r.code == 0 and "cleanup completed with errors after" in r.output, r.output
    assert "Worker shutdown could not be confirmed" in r.output and r.objects, r.output


@case
def existing_objects_need_their_exact_prefix(run, work):
    others = held(5, "/fixture/other/") | held(5, "/fixture/exac/") | held(3, "/fixture/exact")
    objects = others | held(1200, "/fixture/exact/")
    existing = lambda prefix, *args: spt("--delete-existing", f"--prefix={prefix}", *args)
    r = run(existing("exact/", "--validate-inventory"), objects=objects)
    total, ends = r.evidence()
    assert r.code == 0 and len(ends["accepted"]) == 1200 and r.objects == others, (r.output, total)
    assert r.count["LIST"] and r.count["HEAD"] >= 2400 and not r.count["PUT"], r.count
    assert ('DANGER: --delete-existing will delete all discovered identities (unbounded) under bucket "fixture" '
            'prefix "exact/".') in r.output and list(setup(r)) == ["discoveryMillis"], r.output
    r = run(existing("exact/", "-n", "10", "--integrity-runtime-identity-tier=payload"), objects=objects)
    total, ends = r.evidence()
    assert r.code == 0 and sorted(ends["accepted"]) == [f"exact/{i:04}" for i in range(10)] and len(ends) == 1, (r.output, total)
    assert "will delete the frozen current-key selection" in r.output and len(r.objects) == len(objects) - 10, r.output
    # No override can take the place of the prefix.
    r = run(existing("", "--allow-empty-prefix", "--engine-override=item.naming.prefix=exac/",
                     "--engine-override=load.op.limit.count=3"), objects=others)
    assert r.code == 0 and len(r.evidence()[1]["accepted"]) == 13 and not r.objects, r.output
    assert 'prefix "(empty; entire bucket)"' in r.output, r.output
    r = run(existing("none/"), objects=objects)
    assert r.code == 1 and len(r.steps) == 1 and r.objects == objects and not r.count["POST"], r.output
    # A service that lists other objects.
    for text in "<Key>other/0000</Key>", "<Key>exact0001</Key>":
        r = run(existing("exact/"), objects=objects, mode=lambda n, query, answer: re.sub("<Key>[^<]*</Key>", text, answer, count=1))
        assert r.code == 1 and r.objects == objects and not r.count["POST"], r.output


def listed(work, text, name="list.csv"):
    path = work.with_name(f"{work.name}-{name}")
    path.write_bytes(text.encode() if isinstance(text, str) else text)
    return f"--items-file={path}"


@case
def a_manifest_is_sorted_checked_and_capped(run, work):
    objects = held(20, "/fixture/m/") | held(4, "/third/")
    row = lambda path, size=5: ",".join([*path[1:].split("/", 1), str(size), ""])
    text = "\r\n".join(["bucket,key,size,version_id", *map(row, sorted(objects, reverse=True)), row("/fixture/m/0003")])
    first = [path for path in objects if "/m/" in path][:9]
    for more, n in (["-n", "9"], 9), ([], 24):
        r = run(spt(listed(work, text), "-b", "", "--delete-batch-size=1", "--verify", *more), objects=objects)
        total, ends = r.evidence()
        assert r.code == 0 and total["objects_selected"] == n == len(objects) - len(r.objects), (r.output, total)
        assert n == 24 or not set(first) & set(r.objects)
        record = json.loads((r.steps[0] / "verify-input.complete.json").read_text())
        assert [record[f"{key}_record_count"] for key in ("source", "unique", "selected")] == [25, 24, n], record
        assert (record["producer_kind"], record["producer_id"]) == ("cli_stager", "spt-cli-items-stager-v1"), record
        assert not r.extra() and setup(r) == {}, list(r.work.iterdir())
    for reason, text, more in (
            ("it has objects of several buckets; use --delete-batch-size=1", text, ["-b", ""]),
            ('record 2 has the bucket "third", which does not match --bucket "fixture"', text, []),
            ("DELETE manifest must contain at least one object identity", "bucket,key,size,version_id\n", []),
            ("conflicting sizes", "bucket,key,size,version_id\nfixture,a,1,\nfixture,a,2,\n", []),
            ("record 2 is a row of a saved items file under the header", "bucket,key,size,version_id\n/fixture/a,0,1,0/0\n", []),
            ("line 1 has an object name that does not start with", "fixture,a,1,\n", [])):
        r = run(spt(listed(work, text), *more), objects=objects)
        assert r.code == 1 and reason in r.output and not r.log and not r.steps, (reason, r.output)
        assert not list(r.work.iterdir()), list(r.work.iterdir())
    r = run(spt(f"--items-file={work}-none.csv"))
    assert r.code == 1 and "cannot use --items-file: open it" in r.output and not r.log, r.output


@case
def versions_of_a_manifest_are_deleted_exactly(run, work):
    first = run(["write-verify", "-n", "12", "-o", "1KB"], versioned=True)
    newer = {path: [*held, ("newer", b"xy", {})] for path, held in first.objects.items()}
    r = run(spt(f"--items-file={first.work / 'verified.csv'}", "--validate-inventory"), objects=newer)
    total, ends = r.evidence()
    assert r.code == 0 and len(ends["accepted"]) == 12, (r.output, total)
    assert {path: held[1:] for path, held in newer.items()} == r.objects, r.objects
    # A read takes the same list, but the latest version. Its cleanup names that of the list.
    r = run(["read", "-d", "1s", "--read-phase-pause-seconds=1", f"--items-file={first.work / 'verified.csv'}", "--cleanup"], objects=newer)
    assert r.code == 0 and {path: held[1:] for path, held in newer.items()} == r.objects, (r.output, r.objects)


@case
def the_list_of_a_write_needs_no_conversion(run, work):
    first = run(["write", "-n", "12", "-o", "1KB", "--save-items", "--prefix=w/"])
    (path,) = first.work.glob("log/*/items.csv")
    others = held(5)
    for args in ([], ["-b", "", "--delete-batch-size", "1"]):
        r = run(spt(f"--items-file={path}", "--validate-inventory", *args), objects=first.objects | others)
        total, ends = r.evidence()
        assert r.code == 0 and len(ends["accepted"]) == 12 and r.objects == others, (r.output, total)
        assert ('DELETE Source: saved S3 items file (write --save-items), 12 rows converted to current-key deletes; '
                'buckets: "fixture"\n') in r.output, r.output
    # The source can be a pipe, which is read once.
    pipe = work.with_name(work.name + ".pipe")
    os.mkfifo(pipe)
    writer = threading.Thread(target=lambda: pipe.write_bytes(path.read_bytes()))
    writer.start()
    r = run(spt(f"--items-file={pipe}"), objects=first.objects)
    writer.join()
    assert r.code == 0 and not r.objects and r.count["POST"] == 2, r.output
    row = "/fixture/k{},0,{},0/0\n".format
    for reason, text in (
            ("line 3 is blank", row(1, 1) + row(2, 1) + "\n" + row(3, 1)),
            ("lines 2 and 4 give the same object two sizes", row(1, 1) + row(2, 1) + row(2, 1) + row(2, 3)),
            ("line 2 has a bucket (the first segment of its object name) that does not match --bucket \"fixture\"",
             row(1, 1) + "/other/k,0,1,0/0\n")):
        r = run(spt(listed(work, text)), objects=held(3, "/fixture/k"))
        assert r.code == 1 and reason in r.output and not r.log and "/k" not in r.output, (reason, r.output)
    names = [f"b{i:02}" + "ü" * 40 for i in range(5)]
    objects = {f"/{name}/k": b"x" for name in names}
    r = run(spt(listed(work, "".join(f"{path},0,1,0/0\n" for path in objects)), "-b", "", "--delete-batch-size=1"), objects=objects)
    assert f'buckets: "b00{"ü" * 30}"…, "b01' in r.output and '"…, ... (5 buckets)' in r.output, r.output
    # The storage decides which bucket names there are.
    assert r.code == 0 and not r.objects, r.output


@case
def workers_run_every_phase(run, work):
    others = held(9, "/fixture/other/")
    saved = "".join(f"{path},0,5,0/0\n" for path in reversed(held(40, "/fixture/x/")))
    with fleet(work) as workers:
        # Four of 40 objects, so that some of the six requests succeed.
        bad = refuse("5")
        r = run(spt("-n", "40", "--cleanup", "--verify", "--verification-timeout=1s", "--engine-override=item.naming.type=serial",
                    "--engine-override=item.naming.radix=10", *workers.args), objects=others, damage=bad)
        assert r.code == 0 and r.objects == others, r.output
        cleaned = r.measured_step(r.count["DELETE"])
        total, ends = r.evidence(3)
        assert sorted(f"/fixture/{key}" for key in ends["failed"]) == cleaned and len(ends["accepted"]) > 20, total
        assert list(setup(r)) == ["seedMillis"] and f"succeeded={len(cleaned)}, failed=0)" in r.output, r.output
        for args in ([listed(work, saved)], ["--delete-existing", "--prefix=x/"]):
            r = run(spt("--validate-inventory", *args, *workers.args), objects=others | held(40, "/fixture/x/"))
            total, ends = r.evidence(3)
            assert r.code == 0 and len(ends["accepted"]) == 40 and r.objects == others, (r.output, total)
            assert total["batch_actual_requests"] == 6 and not r.extra(), total
        r = run(spt(listed(work, "/fixture/x\n"), *workers.args))
        assert r.code == 1 and "line 1 has 1 fields" in r.output and not r.log, r.output


@case
def rdma_settings_do_not_change_a_delete(run, work):
    r = run(spt("-n", "20", "-o", "2MB", "--use-rdma", "--rdma-local-ip=127.0.0.1"))
    total, ends = r.evidence()
    assert r.code == 0 and len(ends["accepted"]) == 20 and not r.objects, (r.output, total)
    assert r.count["token"] == 20 and "no payload moved over RDMA" not in r.output, (r.count, r.output)


@case
def the_command_line_refuses_what_could_delete_too_much(run, work):
    objects = held(5)
    items = listed(work, "/fixture/a b/o0000,0,1,0/0\n")
    for text, args in (
            ("--delete-existing requires --prefix", ["--delete-existing"]),
            ("use both --prefix='' and --allow-empty-prefix", ["--delete-existing", "--prefix="]),
            ("must not start with a slash", ["--delete-existing", "--prefix=/a"]),
            ("--allow-empty-prefix requires --delete-existing", ["--allow-empty-prefix"]),
            ("either from --items-file or with --delete-existing", ["--delete-existing", "--prefix=a", items]),
            ("--items-file cannot be combined with --prefix", ["--prefix=a", items]),
            ("cleanup removes only what the run has created", ["--cleanup", items]),
            ("cleanup removes only what the run has created", ["--cleanup", "--delete-existing", "--prefix=a"]),
            ("cannot specify both --object-count and --duration", ["-n", "5", "-d", "1s"]),
            ("does not support --auto-terminate-seconds", ["--auto-terminate-seconds=5"]),
            ("Standalone DELETE cannot use load-op-shuffle", ["--engine-override=load.op.shuffle=true"]),
            ("Standalone DELETE cannot use generic single-item operation tracing", ["--engine-override=output.metrics.trace.persist=true"]),
            ("invalid --bucket", ["-b", "/", items]),
            ("invalid --bucket", ["-b", " //", items]),
            ("invalid run arguments", ["--delete-everything"])):
        r = run(["delete", *args], objects=objects)
        text = text.replace("cleanup removes", "--cleanup removes")
        assert r.code == 2 and text in r.output and not r.log and not r.steps, (text, r.output, r.log)


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
