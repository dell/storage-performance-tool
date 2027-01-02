"""Steps that measure the pages of a listing.

The storage of `listing.py` answers the requests. Unlike the selection of a
verification, such a step has only counts and times as its result.
"""

import csv
import json
import socket
import threading
import time
import urllib.request

import integrity
import listing
from integrity import fleet, free_port
from listing import named


class Storage(listing.Storage):
    """Knows who asked for what, and how many requests it had at the same time."""

    def do_GET(self):
        server = self.server
        with server.lock:
            server.now += 1
            server.most = max(server.most, server.now)
            server.asked.append(self.path)
        self.open = 1
        try:
            super().do_GET()
        finally:
            self.close()

    def close(self):
        with self.server.lock:
            self.server.now -= self.open
        self.open = 0

    def end_headers(self):
        # Once the client has the answer, another lane can ask for the next page.
        if "list-type" in self.path or "versions" in self.path:
            self.close()
        super().end_headers()


class Server(integrity.Server):
    def __init__(self, *args):
        super().__init__(*args)
        self.now, self.most, self.asked = 0, 0, []


class Run(integrity.Run):
    service = Server

    def __init__(self, *args, **settings):
        super().__init__(*args, handler=Storage, **settings)

    def pages(self):
        """The requests of the step itself."""
        custody = self.custody()
        return custody["accepted"] + custody["failed"]

    def messages(self):
        return (self.steps[-1] / "messages.log").read_text()

    def errors(self):
        return (self.steps[-1] / "errors.log").read_text()


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def lists(*args, prefix="", threads=4):
    return ["engine", "--load-op-type=list", "--load-step-id=list", "--run-id=77", "--item-type=path",
            "--item-input-path=/fixture", f"--item-naming-prefix={prefix}", "--output-metrics-average-period=0",
            f"--storage-driver-limit-concurrency={threads}", *args]


def paths(port):
    """Two of them, of which one has another port."""
    return ["--storage-net-interfaces=lo", f"--storage-net-node-addrs=127.0.0.1:PORT,127.0.0.1:{port}"]


def shards(run, work, *args, **settings):
    """What the last metrics of a step say about them. The script goes on for a while, and so do its metrics."""
    path = work.with_suffix(".js")
    path.write_text("ListLoad.run();\njava.lang.Thread.sleep(20000);\n")
    port, last = free_port(), []

    def is_over(server):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics/json", timeout=5) as answer:
                (row,) = json.load(answer)
        except OSError:
            return False
        last[:] = [row]
        return row.get("terminal", False)
    run(lists(*args, f"--run-scenario={path}", f"--api-port={port}"), stop=is_over, **settings)
    return last[0].get("list_shards")


def slow(seconds):
    def answer(number, query, text):
        time.sleep(seconds)
        return text
    return answer


TREE = named([f"d{i}/{j:02}" for i in range(6) for j in range(10 + i)])
PAGES = sum((10 + i + 3) // 4 for i in range(6))
SMALL = "--load-op-list-max_keys=4"


@case
def every_object_counts_once(run, work):
    # One request for each of the delimiters, then the pages of six prefixes.
    r = run(lists(SMALL), objects=TREE)
    assert r.code == 0 and r.count["LIST"] == 4 + PAGES, (r.count, r.output)
    assert r.pages() == PAGES and (r.total("CountSucc"), r.total("CountFail"), r.total("Size")) == (75, 0, 0)
    assert "LIST seeding via delimiter '/' produced 6 prefixes (target concurrency=4)" in r.messages()
    assert r.custody()["listed_objects"] == 75 and "sharding summary" not in r.messages()
    assert not list(r.steps[0].glob("integrity.*")) and not r.errors(), r.errors()
    # One lane lists without them.
    r = run(lists(SMALL, threads=1), objects=TREE)
    assert r.code == 0 and r.count["LIST"] == r.pages() == 19 and r.total("CountSucc") == 75, r.count
    assert "LIST" not in r.messages()
    for prefix in ("d5/", "/d5/", "/fixture/d5/"):
        r = run(lists(SMALL, prefix=prefix, threads=1), objects=TREE)
        assert r.code == 0 and r.count["LIST"] == 4 and r.total("CountSucc") == 15, r.output
    # So it does if it must not divide the names.
    r = run(lists(SMALL, "--load-op-list-sharding-mode=none"), objects=TREE, mode=slow(0.01))
    assert r.code == 0 and r.count["LIST"] == 19 and r.server.most == 1, (r.count, r.server.most)
    assert "WARN | StorageDriver | main | list: LIST sharding mode=none with concurrency=4" in r.messages()


@case
def the_lanes_share_the_shards(run, work):
    r = run(lists(SMALL, threads=6), objects=TREE, mode=slow(0.05))
    assert r.code == 0 and r.server.most == 6 and r.total("CountSucc") == 75, (r.server.most, r.output)
    # More lanes than shards wait for the next page of one.
    first = ["--load-op-list-sharding-mode=static", "--load-op-list-sharding-charset=ddd"]
    r = run(lists(SMALL, *first, threads=7), objects=TREE, mode=slow(0.01))
    assert r.code == 0 and r.count["LIST"] == 4 + 19 and r.server.most == 1, (r.count, r.server.most)
    assert r.total("CountSucc") == 75 and "produced 1 shards (radix=1)" in r.messages()


@case
def names_can_be_divided_by_their_first_character(run, work):
    names = named([f"p{c}{i}" for c in "0aZ+" for i in range(5)])
    # As in v5, nobody lists the ones that start with something else.
    r = run(lists(prefix="p"), objects=names)
    assert r.code == 0 and r.count["LIST"] == 4 + 62 and r.total("CountSucc") == 15, (r.count, r.output)
    assert "LIST seeding via Base62 fallback produced 62 shards (radix=62)" in r.messages()
    for more, n in [(["--load-op-list-sharding-charset=Z+a"], 15), (["--load-op-list-sharding-radix=11"], 10)]:
        r = run(lists(*more, prefix="p"), objects=names)
        assert r.code == 0 and r.total("CountSucc") == n, r.output
    # Blanks are no delimiters.
    r = run(lists("--load-op-list-sharding-delimiters= "), objects=TREE)
    assert r.code == 0 and "delimiter '/' produced 6 prefixes" in r.messages(), r.output
    # The delimiter with the most groups wins, also over names beside them.
    both = named([f"{i}-{j}/x" for i in range(5) for j in range(3)] + ["beside"])
    r = run(lists(), objects=both)
    assert r.code == 0 and r.total("CountSucc") == 15 and "delimiter '/' produced 15 prefixes" in r.messages()
    # Not every service knows delimiters.
    r = run(lists(), objects=TREE, mode=lambda n, query, text: 501 if "delimiter" in query else text)
    assert r.code == 0 and r.messages().count('Delimiter probe failure for "') == 4, r.messages()
    assert 'WARN | StorageDriver | main | list: Delimiter probe failure for "/": HTTP 501' in r.messages()
    assert r.total("CountSucc") == 75


@case
def metrics_describe_the_shards(run, work):
    found = shards(run, work, SMALL, objects=TREE)
    assert (found["total_pages"], found["total_objects"], found["total_splits"]) == (PAGES, 75, 0), found
    assert [(s["prefix"], s["pages"], s["objects"], s["active"]) for s in found["shards"]] == [
        (f"d{i}/", (13 + i) // 4, 10 + i, False) for i in range(6)], found
    assert all(s["last_page_max_keys"] == 4 and s["avg_page_millis"] > 0 for s in found["shards"]), found
    assert shards(run, work, SMALL, "--storage-driver-limit-concurrency=1", objects=TREE) is None
    r = run(lists(SMALL, "--load-op-list-sharding-summary=true"), objects=TREE)
    assert "INFO | StorageDriver | main | list: LIST sharding summary: no adaptive splits (6 shards observed)" in r.messages()
    # The other lanes have shards, and the limit is reached before their pages are due.
    r = run(lists(SMALL, "--load-op-list-sharding-summary=true", "--load-op-limit-count=4", "--load-op-limit-rate=2"), objects=TREE)
    assert r.pages() == 1 and "(1 shards observed)" in r.messages(), r.messages()


@case
def versions_and_groups_are_listed_as_asked(run, work):
    objects = {f"/fixture/k{i}": [(f"v{j}", b"x", {}) for j in range(3)] + [("m", None, {})] * (i % 2) for i in range(10)}
    every = "--load-op-list-include_versions=true"
    r = run(lists(every, SMALL, threads=1), objects=objects)
    assert r.code == 0 and r.count["LIST"] == 9 and r.total("CountSucc") == 35, (r.count, r.output)
    custody = r.custody()
    assert (custody["listed_objects"], custody["listed_delete_markers"]) == (30, 5), custody
    # Groups are not objects, as in v5.
    r = run(lists("--load-op-list-delimiter=/", threads=1), objects=TREE | named(["a", "b"]))
    assert r.code == 0 and r.count["LIST"] == 1 and r.total("CountSucc") == 2, r.output


@case
def a_count_limits_pages_and_objects(run, work):
    for n, pages in [(1, 1), (4, 1), (5, 2), (9, 3), (75, 19), (1000, 19)]:
        r = run(lists(SMALL, f"--load-op-limit-count={n}", threads=1), objects=TREE)
        assert r.code == 0 and r.count["LIST"] == pages == r.pages(), (n, r.count)
        assert r.total("CountSucc") == min(4 * pages, 75) and r.custody()["stop"] == "Exhausted"
    # Pages that wait for their turn don't go out after that.
    for more in ([], ["--storage-net-interfaces=lo"]):
        r = run(lists(SMALL, *more, "--load-op-limit-count=4", "--load-op-limit-rate=2"), objects=TREE)
        assert r.code == 0 and r.pages() == 1 and r.total("CountSucc") == 4, (r.pages(), r.output)
    # Nothing to list ends the step, which has found what there is.
    r = run(lists("--load-op-limit-count=5", prefix="none/"), objects=TREE)
    assert r.code == 0 and r.total("CountSucc") == 0 and r.pages() == 5, r.output
    r = run(lists("--load-op-recycle-mode=true", prefix="none/", threads=1), objects=TREE)
    assert r.code == 0 and r.count["LIST"] == 1, r.output


@case
def other_limits_apply_to_pages(run, work):
    one = ["--load-op-list-max_keys=1"]
    r = run(lists(*one, "--load-op-limit-rate=40", "--load-step-limit-time=1s"), objects=TREE)
    assert r.code == 0 and 30 <= r.pages() <= 45 and r.custody()["stop"] == "Deadline", (r.pages(), r.output)
    r = run(lists(*one, "--load-step-limit-size=1KB"), objects=TREE)
    assert r.code == 0 and r.total("CountSucc") == 75, r.output
    assert "WARN | StorageDriver | main | list: load.step.limit.size has no effect on a LIST step" in r.messages()
    r = run(lists(*one), objects=TREE, mode=slow(0.05), stop=lambda server: server.count["LIST"] > 20)
    assert r.code == 1 and "cancelled" in r.output and 0 < r.total("CountSucc") < 75, r.output


@case
def a_failed_page_ends_its_shard(run, work):
    def answer(wrong, page=2):
        def change(number, query, text):
            if query.get("prefix") != "d3/" or query.get("continuation-token", "")[-2:] != "03":
                return text
            return wrong(text) if callable(wrong) else wrong
        return change
    for wrong, reason in [(503, "HTTP 503"), (lambda text: text[:-3], "not well-formed"),
                          (lambda text: text.replace("d3/07</NextC", "d3/03</NextC"), "was there before")]:
        r = run(lists(SMALL), objects=TREE, mode=answer(wrong))
        assert r.code == 0 and (r.total("CountSucc"), r.total("CountFail")) == (75 - 9, 1), (reason, r.output)
        assert "1 storage operations failed. First error: " in r.errors() and reason in r.errors(), r.errors()
        assert r.count["LIST"] == 4 + PAGES - 2, r.count
        (shard,) = [s for s in shards(run, work, SMALL, objects=TREE, mode=answer(wrong))["shards"] if s["prefix"] == "d3/"]
        assert (shard["active"], shard["pages"], shard["objects"]) == (False, 1, 4), shard
    # A way back over several pages names nothing twice.
    def circle(number, query, text):
        return text.replace("d</NextC", "a</NextC")
    r = run(lists("--load-op-list-max_keys=1", "--load-op-limit-count=5", threads=1), objects=named("abcdef"), mode=circle)
    assert (r.code, r.total("CountSucc"), r.total("CountFail")) == (0, 3, 1) and "was there before" in r.errors(), r.output
    # No page at all is no result.
    r = run(lists(threads=1), objects=TREE, mode=lambda *_: 403)
    assert r.code == 1 and "HTTP 403" in r.errors() and "step failed (0 succeeded, 1 failed)" in r.output, r.output
    # A limit of failures stops the others.
    r = run(lists(SMALL, "--load-op-limit-fail-count=2", threads=1), objects=TREE, mode=lambda n, query, text: 503 if n > 8 else text)
    assert r.code == 0 and r.total("CountFail") == 1, r.output
    spread = ["--load-op-list-sharding-mode=static", "--load-op-limit-fail-count=2"]
    r = run(lists(SMALL, *spread, threads=1), objects=TREE, mode=lambda n, query, text: 503 if n > 8 else text)
    assert r.code == 0 and r.total("CountFail") == 3 and r.custody()["stop"] == "FailureLimit", (r.total("CountFail"), r.output)


@case
def other_routes_list_the_same(run, work):
    for more in (["--storage-net-interfaces=lo"], ["--storage-net-endpoint-selection=round-robin"]):
        r = run(lists(SMALL, *more, threads=8), objects=TREE, mode=slow(0.005))
        assert r.code == 0 and r.pages() == r.count["LIST"] - 4 and r.total("CountSucc") == 75 - 0, (more, r.output)
        r = run(lists(SMALL, *more), objects=TREE, mode=lambda n, query, text: 503 if n == 9 else text)
        assert r.code == 0 and r.total("CountFail") == 1, r.output
    assert run(lists("--storage-net-interfaces=lo"), objects=TREE).steps[0].joinpath("nic.paths.csv").exists()


@case
def a_dead_path_gets_few_pages(run, work):
    """Lanes that wait for a page have chosen a path before that, which may be avoided by then.
    A debug build ends if one of them uses it all the same."""
    # One of them gets a page once the others have paused, which takes some hundred of them.
    objects = named([f"{c}{i:03}" for c in "abc" for i in range(400)])
    few = ["--load-op-list-sharding-mode=static", "--load-op-list-sharding-charset=abc", "--load-op-list-max_keys=1"]
    def attempts(*more):
        with socket.socket() as dead:
            dead.bind(("127.0.0.1", 0))
            r = run(lists(*few, *paths(dead.getsockname()[1]), "--storage-driver-threads=1", *more, threads=6), objects=objects)
        with (r.steps[0] / "metrics.total.csv").open(newline="") as f:
            (row,) = csv.DictReader(f)
        failed, seconds = int(row["CountFail"]), float(row["StepDuration[s]"])
        assert r.code == 0 and 1 <= failed, (row, r.output)
        # The pauses are 0.1 s, 0.2 s and so on, and each attempt costs a shard.
        return seconds >= 0.1 * (2 ** (failed - 1) - 1)
    assert attempts()
    # Likewise if they wait for their turn. If the host is busy, two of them can have it at the same time.
    assert any(attempts("--load-op-limit-rate=70", "--load-op-limit-count=6") for _ in range(4))


@case
def a_page_without_a_connection_was_not_asked_for(run, work):
    few = ["--load-op-list-sharding-mode=static", "--load-op-list-sharding-charset=ab", "--load-op-list-sharding-summary=true"]
    # Whoever comes after the first one waits for a connection, until the step ends.
    with socket.create_server(("127.0.0.1", 0), backlog=0) as full, socket.create_connection(full.getsockname()):
        r = run(lists(*few, *paths(full.getsockname()[1]), "--load-step-limit-time=1s", threads=2), objects=named("ab"))
    assert r.code == 0, r.output
    assert (r.pages(), r.total("CountSucc")) == (1, 1), r.custody()
    assert "(1 shards observed)" in r.messages(), r.messages()


@case
def a_lane_that_waits_takes_all_paths(run, work):
    objects = named([f"{i:02}" for i in range(20)])
    with Server(objects, "", False, None, Storage) as other:
        threading.Thread(target=other.serve_forever, args=(0.05,)).start()
        try:
            r = run(lists(*paths(other.server_port), "--load-op-list-sharding-mode=none", "--load-op-list-max_keys=1",
                          "--load-op-limit-rate=200", threads=1), objects=objects)
        finally:
            other.shutdown()
    assert r.code == 0 and r.total("CountSucc") == 20, r.output
    assert len(r.server.asked) == len(other.asked) == 10, (r.server.asked, other.asked)


@case
def every_worker_lists_all_of_it(run, work):
    with fleet(work) as workers:
        r = run(lists(SMALL, *workers.args), objects=TREE)
        assert r.code == 0 and r.count["LIST"] == 3 * (4 + PAGES), (r.count, r.output)
        assert r.pages() == 3 * PAGES and r.total("CountSucc") == 3 * 75 == r.custody()["listed_objects"], r.custody()
        for node in range(3):
            own = json.loads((r.steps[0] / f"custody.node-{node:03}.json").read_text())
            assert (own["accepted"], own["listed_objects"]) == (PAGES, 75), own
        # A limit is shared among them.
        r = run(lists(SMALL, "--load-op-limit-count=27", *workers.args, threads=1), objects=TREE)
        assert r.code == 0 and r.pages() == 9 and r.total("CountSucc") == 36, (r.custody(), r.output)
        r = run(lists(SMALL, "--storage-net-interfaces=lo", *workers.args), objects=TREE, mode=lambda n, query, text: 503 if n == 30 else text)
        assert r.code == 0 and r.total("CountFail") == 1, r.output


@case
def the_command_lists_a_bucket(run, work):
    for more in ([], ["--interfaces", "lo"]):
        r = run(["list", "-t", "4", *more], objects=TREE)
        assert r.code == 0 and r.count["LIST"] == 4 + 6 and r.total("CountSucc") == 75, (r.count, r.output)
        assert set(r.count) == {"LIST"}, r.count
    r = run(["list", "--prefix", "/d5/", "-n", "1", "--engine-override", "load.op.list.max_keys=6"], objects=TREE)
    assert r.code == 0 and r.count["LIST"] == 1 and r.total("CountSucc") == 6, r.output
    r = run(["list", "--prefix", "none/"], objects=TREE)
    assert r.code == 0 and r.total("CountSucc") == 0, r.output
    r = run(["list"], objects=TREE, mode=lambda *_: 403)
    assert r.code == 1 and "HTTP 403" in r.errors(), r.output
    with fleet(work) as workers:
        r = run(["list", "-t", "2", *workers.args], objects=TREE)
        assert r.code == 0 and r.total("CountSucc") == 3 * 75, r.output


@case
def settings_are_checked_before_any_request(run, work):
    for args, text in [
        (["--item-type=data"], "requires item.type=path"),
        (["--item-input-path=/fixture/a"], "requires a bucket in item.input.path"),
        (["--item-input-path="], "requires a bucket in item.input.path"),
        (["--item-input-file=x.csv"], "cannot have an item.input.file"),
        ([f"--item-output-file={work}.csv"], "item.output.file only with storage.integrity.mode=metadata"),
        (["--load-op-list-sharding-mode=some"], "must be auto, static or none"),
        (["--load-op-list-sharding-radix=63"], "radix is 63, and the charset has only 62 characters"),
        (["--load-op-list-sharding-radix=3", "--load-op-list-sharding-charset=aab"], "has only 2 characters"),
        (["--storage-driver-type=dummy-mock"], "requires the s3, s3-rdma or s3-aws storage driver"),
    ]:
        r = run(lists(*args), objects=TREE)
        assert r.code == 2 and text in r.output and not r.count, (args, r.code, r.output)


if __name__ == "__main__":
    integrity.main(CASES, launch=Run)
