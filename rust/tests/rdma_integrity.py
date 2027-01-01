"""Integrity runs over S3-RDMA, without RDMA hardware.

The storage of `integrity.py` moves objects through the substitute verbs
library of `rdma.py`. An object that a client finds in its registered memory
must prove itself like one that arrives over HTTP.
"""

import itertools
import os
import subprocess
from collections import Counter
from pathlib import Path

import integrity
import listing
import rdma
from integrity import (FAILURES, committed, counts, create, describe, discard, fleet, flipped, inventory, manifest,
                       read, stored, write_verify)

LO = ["--interfaces", "lo", "--use-rdma", "--rdma-threshold", "0"]
ENGINE = ["--storage-driver-type=s3-rdma", "--storage-net-interfaces=lo", "--storage-rdma-thresholdBytes=0"]
ONE = "--storage-driver-limit-concurrency=1"
NUMBERS = itertools.count()


class Storage(listing.Storage):
    def memory(self):
        token = self.headers.get("x-amz-rdma-token")
        with self.server.lock:
            self.server.count["token" if token else "plain"] += 1
        if token:
            assert "x-amz-rdma-token" in self.signed(), "unsigned token"
            return rdma.Memory(self.directory, token)

    def receive(self):
        body, headers = super().receive()
        memory = self.memory()
        if memory is None:
            return body, headers
        assert not body
        data = memory.access()
        assert data is not None
        return data, [("x-amz-rdma-reply", "200")]

    def deliver(self, data, headers):
        memory, mode = self.memory(), self.server.mode
        if memory is None:
            return super().deliver(data, headers)
        if mode == "declined":
            return super().deliver(data, [*headers, ("x-amz-rdma-reply", "501")])
        if memory.length != len(data) and mode != "another size":
            return self.reply(400)
        with self.server.lock:
            self.server.count["offer"] += 1
            number = self.server.count["offer"]
        # A broken server may answer before it has moved everything.
        written = {"silent": 0, "stops": len(data) if number == 1 else 0,
                   "part": len(data) if number == 1 else len(data) // 8192 * 4096,
                   "hole": len(data) if number == 1 else 5000}.get(mode, len(data))
        if mode == "stride":
            # The first byte of every page never arrives.
            for start in range(0, len(data), 4096):
                assert memory.access(data[start + 1:start + 4096], start + 1) is not None
        else:
            assert memory.access(data[:written]) is not None
        if mode == "hole":
            assert memory.access(data[5100:], 5100) is not None
        headers = [*headers, ("x-amz-rdma-reply", "200"), ("x-amz-rdma-bytes-transferred", str(len(data)))]
        if mode == "no length":
            return self.unframed(b"", headers)
        self.reply(200, b"", headers)


def fake(options):
    """A device without hardware, and what a process needs to find it."""
    # Short, because it also holds Unix sockets.
    home = options.homes / str(next(NUMBERS))
    home.mkdir()
    rdma.fixture(home)
    return home, {"LD_LIBRARY_PATH": str(options.libraries), "LD_PRELOAD": str(options.libraries / "redirect.so"),
                  "SPT_RDMA_FIXTURE": str(home)}


class Run(integrity.Run):
    storage = Storage

    def __init__(self, options, work, args, fault="", device=None, env=None, storage=None, **settings):
        home, own = device or fake(options)
        handler = type("Handler", (storage or self.storage,), {"directory": home})
        super().__init__(options, work, args, handler=handler,
                         env=own | {"SPT_RDMA_FAULT": fault} | (env or {}), **settings)
        events = home / "events"
        self.events = Counter([line.split()[1] for line in events.read_text().splitlines()] if events.exists() else [])
        for path in work.glob("log/*/*.*"):
            assert "ffff7f000001" not in path.read_text(), path
        assert "ffff7f000001" not in self.output
        rdma.Run.released(self)


def prepare(options, root):
    options.homes, options.libraries = root / "h", root / "lib"
    options.homes.mkdir(), options.libraries.mkdir()
    rdma.build(options.libraries)
    Run.options = options


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def copies(n, data):
    return {f"/fixture/o{i:03}": [("", data, describe(data))] for i in range(n)}


@case
def a_run_moves_and_proves_every_object(run, work):
    for versioned in (False, True):
        r = run(write_verify(40, "--cleanup", *LO), versioned=versioned)
        assert r.code == 0 and not r.objects, r.output
        assert r.count == {"PUT": 40, "GET": 40, "DELETE": 40, "token": 80, "offer": 40}, r.count
        assert counts(r.index()) == [40, 40, 40, 0, 0]
        assert {len(version) > 0 for *_, version in manifest(r.work / "written.csv")} == {versioned}
        for step, phase in enumerate(["write_prehash", "read_verify"]):
            (row,) = r.table("integrity.performance.csv", integrity.PERFORMANCE, step)
            assert (row["phase"], row["objects"], row["bytes"]) == (phase, "40", str(40 * 10240)), row
            assert row["driver"] == "s3-rdma", row
        # Every buffer was reused, as each object proved to be right.
        assert r.events["reg"] == 8, r.events


@case
def workers_move_and_prove_every_object(run, work):
    device = fake(Run.options)
    with fleet(work, more=" ".join(f"{name}={value}" for name, value in device[1].items())) as workers:
        r = run(write_verify(41, *LO, *workers.args), versioned=True, device=device)
        assert r.code == 0 and counts(r.index()) == [41, 41, 41, 0, 0], r.output
        assert r.count == {"PUT": 41, "GET": 41, "token": 82, "offer": 41}, r.count
        for step, phase in enumerate(["write_prehash", "read_verify"]):
            assert sorted(workers.hashed(r, phase, step, "s3-rdma").values()) == [13, 14, 14]
        assert len(manifest(r.work / "verified.csv")) == 41
        # Each worker has registered memory of its own.
        used = {line.split()[0] for line in (device[0] / "events").read_text().splitlines() if " reg " in line}
        assert len(used) == 3 and str(r.pid) not in used, used


@case
def listed_objects_are_moved_and_proven(run, work):
    objects = listing.named([f"d{i}/{j}" for i in range(4) for j in range(5)], 5000)
    device = fake(Run.options)
    with fleet(work, more=" ".join(f"{name}={value}" for name, value in device[1].items())) as workers:
        for args in ([], workers.args):
            r = run(listing.read_verify(*LO, *args), objects=objects, device=device)
            assert r.code == 0 and counts(r.index()) == [20, 20, 20, 0, 0], r.output
            assert r.count["token"] == 20 == r.count["GET"] and r.count["LIST"] > 0, r.count
            assert manifest(r.work / "verified.csv") == listing.rows(objects)


@case
def the_metadata_is_that_of_the_moved_payload(run, work):
    r = run(create(work, 20, *ENGINE))
    assert r.code == 0 and r.count == {"PUT": 20, "token": 20}, r.output
    assert all(meta == describe(data) and len(data) == 10240 for (_, data, meta), in r.objects.values())
    assert len(committed(work.with_name(work.name + ".csv"), "create")) == 20


@case
def damage_is_found_and_its_buffer_is_dropped(run, work):
    objects = stored(12)
    path = inventory(work, objects)
    for mode in ("", "declined"):
        r = run(read(path, *ENGINE, ONE, "--storage-rdma-fallback=true"), objects=objects, mode=mode,
                damage=lambda n, _, data, meta: (flipped(data, 0), meta) if n in (3, 4, 9) else None)
        assert r.code == 0 and (r.custody()["accepted"], r.custody()["failed"]) == (9, 3), r.output
        assert r.total("CountCorrupt") == 3 and r.count["token"] == 12
        rows = r.table("integrity.failures.csv", FAILURES)
        for row in rows:
            data = objects[f"/fixture/{row['key']}"][0][1]
            assert (row["reason"], row["driver"]) == ("digest_mismatch", "s3-rdma")
            assert row["actual_digest"] == integrity.sha(flipped(data, 0)) and row["actual_size"] == str(len(data))
            assert row["expected_digest"] == integrity.sha(data) and row["request_id"].startswith("request-")
        assert len(rows) == 3 and r.performance("read_verify", driver="s3-rdma")[0] == 12
        # A buffer that was not filled still has its altered content.
        assert r.events["reg"] == (12 if mode else 4), r.events
        out = path.with_name(path.name + ".out.csv")
        assert len(committed(out, "read")) == 9
        discard(out)


@case
def success_without_a_transfer_is_corruption(run, work):
    # Neither fresh zeros nor the same object from the last read may pass.
    same = os.urandom(20000)
    for number, (mode, data, right) in enumerate([
            ("silent", bytes(20000), 0), ("silent", b"\xff" * 16, 0), ("silent", bytes(4097), 0),
            ("stops", same, 1), ("part", same, 1), ("part", bytes(20000), 1), ("hole", same, 1)]):
        for reuse in ("true", "false"):
            objects = copies(10, data)
            path = inventory(work, objects, f"{number}-{reuse}")
            r = run(read(path, *ENGINE, ONE, f"--storage-rdma-bufferPool={reuse}"), objects=objects, mode=mode)
            assert r.count["token"] == 10 and r.custody()["accepted"] == right, (mode, r.output)
            assert r.total("CountCorrupt") == 10 - right and r.code == (0 if right else 1), r.output
            rows = r.table("integrity.failures.csv", FAILURES)
            assert {row["reason"] for row in rows} == {"digest_mismatch"} and len(rows) == 10 - right
    objects = copies(40, bytes(40960))
    r = run(read(inventory(work, objects, "stride"), *ENGINE), objects=objects, mode="stride")
    assert r.count["token"] == 40 == r.total("CountCorrupt"), r.output
    # The end of the connection does not excuse registered memory.
    objects = stored(4, 20000)
    r = run(read(inventory(work, objects, "unframed"), *ENGINE), objects=objects, mode="no length",
            damage=lambda n, _, data, meta: (data, meta | {"x-amz-meta-spt-integrity-size": "25000"}))
    assert r.count["offer"] == 4 == r.total("CountCorrupt"), r.output
    assert {row["reason"] for row in r.table("integrity.failures.csv", FAILURES)} == {"size_mismatch"}


@case
def another_version_proves_nothing(run, work):
    for mode in ("two names", "then none", "none first"):
        r = run(write_verify(8, "--cleanup", *LO), versioned=True, mode=mode)
        assert r.code == 1 and len(r.objects) == 8 and r.count == {"PUT": 8, "GET": 8, "token": 16, "offer": 8}, r.count
        assert "another object version" in (r.steps[1] / "errors.log").read_text(), r.output
        # It was hashed all the same.
        assert r.performance("read_verify", 1, "s3-rdma")[0] == 8, r.output


@case
def a_failed_request_is_not_corruption(run, work):
    objects = stored(10)
    path = inventory(work, objects)
    # Declined without a fallback, or an object of another size.
    smaller = lambda n, _, data, meta: (data[1:], describe(data[1:]))
    for mode, damage, args, reason in [
            ("declined", None, [], "declined"), ("", lambda n, _, data, meta: (data + b"more", meta), [], "HTTP 400"),
            ("another size", smaller, [], "invalid RDMA reply"),
            ("declined", smaller, ["--storage-rdma-fallback=true"], "another size than in its manifest")]:
        r = run(read(path, *ENGINE, *args), objects=objects, mode=mode, damage=damage)
        assert r.code == 1 and r.custody()["failed"] == 10 == r.count["token"], r.output
        assert reason in (r.steps[0] / "errors.log").read_text(), (reason, (r.steps[0] / "errors.log").read_text())
        assert r.total("CountCorrupt") == 0 and r.table("integrity.failures.csv", FAILURES) == []
        # An intact object of another size was hashed all the same.
        hashed = r.table("integrity.performance.csv", integrity.PERFORMANCE)
        assert [row["objects"] for row in hashed] == (["10"] if args else []), hashed
        discard(path.with_name(path.name + ".out.csv"))


@case
def small_objects_are_proven_over_http(run, work):
    objects = stored(5, 100) | {key + "-large": value for key, value in stored(5, 9000).items()}
    path = inventory(work, objects)
    r = run(read(path, *ENGINE[:2], "--storage-rdma-thresholdBytes=4096"), objects=objects,
            damage=lambda n, path, data, meta: (data, {}) if "o002" in path else None)
    assert r.code == 0 and (r.count["token"], r.count["plain"]) == (5, 5), r.output
    assert (r.custody()["accepted"], r.total("CountCorrupt")) == (8, 2)
    # So few bytes could match memory that no transfer has filled.
    objects = copies(10, b"\xff") | {"/fixture/larger": [("", bytes(16), describe(bytes(16)))]}
    path = inventory(work, objects, "tiny")
    r = run(read(path, *ENGINE), objects=objects)
    assert r.code == 0 and r.custody()["accepted"] == 11, r.output
    assert (r.count["token"], r.count["plain"]) == (1, 10), r.count


if __name__ == "__main__":
    integrity.main(CASES, prepare, Run)
