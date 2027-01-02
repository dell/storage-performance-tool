"""Selecting the objects of a verification by listing them.

The storage of `integrity.py` answers list requests page by page, and can give
wrong answers. A selection has to name exactly what the server holds.
"""

import itertools
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import parse_qsl, unquote, urlsplit
from xml.sax.saxutils import escape

import integrity
from integrity import FAILURES, counts, describe, discard, engine, fleet, manifest, stored

COUNTS = "source_record_count unique_record_count selected_record_count excluded_delete_marker_count".split()


class Storage(integrity.Storage):
    def do_HEAD(self):
        self.reply(404 if self.server.mode == "no bucket" else 200)

    def do_GET(self):
        url = urlsplit(self.path)
        bucket, _, key = unquote(url.path)[1:].partition("/")
        if key:
            return super().do_GET()
        pairs = parse_qsl(url.query, keep_blank_values=True, strict_parsing=True)
        query = dict(pairs)
        assert len(query) == len(pairs) and (pairs == sorted(pairs) or not self.server.sorts), url.query
        assert ("versions" in query) != (query.get("list-type") == "2"), url.query
        server = self.server
        with server.lock:
            server.count["LIST"] += 1
            number = server.count["LIST"]
            objects = {k.split("/", 2)[2]: v for k, v in server.objects.items() if k.startswith(f"/{bucket}/")}
        text = versions(objects, query) if "versions" in query else current(objects, query)
        answer = server.mode(number, query, text) if callable(server.mode) else text
        if answer == "gone":
            self.leave()
            return self.reply(200, text.encode(), [("Connection", "close")])
        if isinstance(answer, int):
            return self.reply(answer)
        self.reply(200, answer.encode())


def element(name, *children):
    return f"<{name}>{''.join(children)}</{name}>"


def current(objects, query):
    """The newest version of each key, unless that is a delete marker."""
    prefix, delimiter = query.get("prefix", ""), query.get("delimiter")
    after = query.get("continuation-token", "").removeprefix("after+/= ") or query.get("start-after", "")
    keys = sorted((k for k, v in objects.items() if v[-1][1] is not None and k.startswith(prefix)),
                  key=lambda k: k.encode())
    names = {}
    for key in keys:
        head, found, _ = key[len(prefix):].partition(delimiter) if delimiter else ("", "", "")
        name = prefix + head + delimiter if found else key
        names.setdefault(name, None if found else len(objects[key][-1][1]))
    names = [(name, size) for name, size in names.items() if name.encode() > after.encode()]
    page = names[:int(query["max-keys"])]
    rest = len(page) < len(names)
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + element(
        "ListBucketResult", element("Name", "fixture"), element("Prefix", escape(prefix)),
        *(element("Contents", element("Key", escape(name)), element("Size", str(size)),
                  element("Owner", element("ID", "someone"))) for name, size in page if size is not None),
        *(element("CommonPrefixes", element("Prefix", escape(name))) for name, size in page if size is None),
        element("IsTruncated", str(rest).lower()),
        element("NextContinuationToken", escape("after+/= " + page[-1][0])) if rest else "")


def versions(objects, query):
    """Every version, the newest one of a key first."""
    entries = [(key, version, data) for key in sorted(objects, key=lambda k: k.encode())
               if key.startswith(query.get("prefix", "")) for version, data, _ in reversed(objects[key])]
    if "key-marker" in query:
        marker = query["key-marker"], query["version-id-marker"]
        entries = entries[[entry[:2] for entry in entries].index(marker) + 1:]
    page = entries[:int(query["max-keys"])]
    rest = len(page) < len(entries)
    return element(
        "ListVersionsResult", *(
            element("DeleteMarker" if data is None else "Version", element("Key", escape(key)),
                    element("VersionId", escape(version)), "" if data is None else element("Size", str(len(data))))
            for key, version, data in page),
        element("IsTruncated", str(rest).lower()), *(
            (element("NextKeyMarker", escape(page[-1][0])), element("NextVersionIdMarker", escape(page[-1][1])))
            if rest else ()))


class Run(integrity.Run):
    def __init__(self, *args, **settings):
        super().__init__(*args, handler=Storage, **settings)


CASES = {}


def case(function):
    CASES[function.__name__.replace("_", "-")] = function
    return function


def read_verify(*args):
    return ["read-verify", "--threads=4", *args]


def discover(work, *args, prefix=""):
    """A LIST step on its own."""
    return engine("list", "list", "--item-type=path", "--item-input-path=/fixture", f"--item-naming-prefix={prefix}",
                  f"--item-output-file={selection(work)}", *args)


def selection(work):
    return work.with_name(work.name + ".csv")


def frozen(path, producer="list", run=77):
    """The rows of a selection, and the counts in its record."""
    record = json.loads(path.with_name(path.name.removesuffix(".csv") + ".complete.json").read_text())
    text = path.read_bytes()
    assert record["version"] == 2, record
    assert (record["manifest_bytes"], record["manifest_sha256"]) == (len(text), integrity.sha(text)), record
    assert (record["producer_id"], record["run_id"], record["status"]) == (producer, run, "complete"), record
    rows = manifest(path)
    assert len(rows) == record["selected_record_count"]
    return rows, [record[name] for name in COUNTS]


def rows(objects, every=False):
    """What a selection of these objects has to be."""
    found = []
    for path, held in objects.items():
        bucket, key = path[1:].split("/", 1)
        for version, data, _ in held if every else held[-1:]:
            if data is not None:
                found.append((bucket, key, str(len(data)), version if every else ""))
    return sorted(found, key=lambda row: [field.encode() for field in (row[1], row[3])])


def named(names, size=200):
    result = {}
    for i, name in enumerate(names):
        data = bytes([i % 251]) * (size + i)
        result["/fixture/" + name] = [("", data, describe(data))]
    return result


def nothing(path):
    return not path.exists() and not path.with_name(path.name.removesuffix(".csv") + ".complete.json").exists()


@case
def a_prefix_selects_what_is_verified(run, work):
    inside = named(["a/1", "a/2 b+c", "a/<&>\"'%41", "a/ünï", "a/deep/er/1", "a/x~y"])
    objects = inside | named(["A/1", "a", "b/1", "z"])
    for prefix in ["a/", "/a/"]:
        r = run(read_verify("--prefix", prefix), objects=objects)
        assert r.code == 0 and r.count["GET"] == 6 and not r.count["DELETE"], (r.count, r.output)
        summary = r.index()
        assert counts(summary) == [6, 6, 6, 0, 0], summary
        assert (summary["selection_source_count"], summary["excluded_delete_marker_count"]) == (6, 0)
        listing, _ = r.steps
        run_id = json.loads((r.work / "verify-input.complete.json").read_text())["run_id"]
        assert frozen(r.work / "verify-input.csv", listing.name, run_id) == (rows(inside), [6, 6, 6, 0])
        assert (r.work / "verified.csv").read_bytes() == (r.work / "verify-input.csv").read_bytes()
        assert (r.total("CountSucc", 0), r.total("CountFail", 0)) == (6, 0)
        custody = r.custody(0)
        assert (custody["accepted"], custody["listed_objects"], custody["stop"]) == (1, 6, "Exhausted"), custody
        assert not list(listing.glob("integrity.*"))
    r = run(read_verify(), objects=objects)
    assert r.code == 0 and counts(r.index()) == [10, 10, 10, 0, 0], r.output


@case
def a_listing_may_be_divided(run, work):
    objects = named([f"d{i}/{j:02}" for i in range(6) for j in range(10 + i)])
    small = "--load-op-list-max_keys=4"
    path = selection(work)
    pages = sum((10 + i + 3) // 4 for i in range(6))

    def log(r):
        return (r.steps[0] / "messages.log").read_text()
    # One request for each of the delimiters, then the pages of six prefixes.
    r = run(discover(work, small), objects=objects)
    assert r.code == 0 and r.count["LIST"] == 4 + pages and "INFO | StorageDriver | main | list: listing 6" in log(r)
    assert frozen(path) == (rows(objects), [75, 75, 75, 0])
    assert r.custody()["accepted"] == pages and r.total("CountSucc") == 75
    discard(path)
    # Too few prefixes, one lane, or a wish for only one listing.
    whole = (75 + 3) // 4
    for args, probes in [(["--storage-driver-limit-concurrency=7"], 4), (["--storage-driver-limit-concurrency=1"], 0),
                         (["--load-op-list-sharding-mode=none"], 0), (["--load-op-list-sharding-delimiters=-"], 1)]:
        r = run(discover(work, small, *args), objects=objects)
        assert r.code == 0 and r.count["LIST"] == probes + whole and "prefixes" not in log(r), (args, r.count)
        assert frozen(path)[0] == rows(objects)
        discard(path)
    r = run(discover(work, small, "--storage-driver-limit-concurrency=1", "--load-op-list-sharding-mode=static"),
            objects=objects)
    assert r.code == 0 and r.count["LIST"] == 4 + pages and frozen(path)[0] == rows(objects), r.count
    discard(path)
    # A name beside the prefixes would be lost.
    r = run(discover(work, small), objects=objects | named(["e"]))
    assert r.code == 0 and r.count["LIST"] == 4 + 19 and frozen(path)[1][0] == 76, r.count
    discard(path)
    # Not every service knows delimiters.
    r = run(discover(work, small), objects=objects, mode=lambda n, query, text: 501 if "delimiter" in query else text)
    assert r.code == 0 and frozen(path)[0] == rows(objects), r.output
    assert log(r).count("WARN | StorageDriver | main | list: cannot divide the listing by") == 4
    assert "by '/': HTTP 501" in log(r)
    discard(path)
    # One delimiter shows an object that the groups of another one leave out.
    r = run(discover(work), objects=objects, mode=lambda n, query, text: text.replace(
        "<CommonPrefixes><Prefix>d5/</Prefix></CommonPrefixes>", "") if query.get("delimiter") == "/" else text)
    assert r.code == 0 and r.count["LIST"] == 4 + 1 and frozen(path)[0] == rows(objects), (r.count, r.output)
    discard(path)
    # It shows an object that is missing when its group is listed.
    also = objects | named(["d5/also"])
    for args, whole in [([], False), (["--load-op-list-sharding-mode=none"], True)]:
        r = run(discover(work, *args), objects=also, mode=lambda n, query, text: re.sub(
            "<Contents><Key>d5/also.*?</Contents>", "", text) if query.get("prefix") == "d5/" else text)
        assert r.code == (0 if whole else 1), r.output
        if whole:
            assert frozen(path)[0] == rows(also)
            discard(path)
        else:
            assert nothing(path) and "left out names that the storage had shown just before" in r.output, r.output
    # The name of the prefix is an object too, and only that one is missing.
    both = objects | named(["d5/"])
    r = run(discover(work), objects=both, mode=lambda n, query, text: re.sub(
        "<Contents><Key>d5/</Key>.*?</Contents>", "", text) if query.get("prefix") == "d5/" else text)
    assert r.code == 1 and nothing(path) and "left out names" in r.output, r.output
    r = run(discover(work), objects=both)
    assert r.code == 0 and frozen(path)[0] == rows(both), r.output
    discard(path)
    # Nor may it be missing where the listing stays whole, for want of groups
    # or because the delimiters disagree.
    for lanes, hides in [(4, "d5/also"), (7, "d5/also"), (4, "d5/")]:
        def hide(n, query, text):
            if "delimiter" not in query:
                return re.sub(f"<Contents><Key>{hides}</Key>.*?</Contents>", "", text)
            return text if lanes == 7 else text.replace("<CommonPrefixes><Prefix>d5/</Prefix></CommonPrefixes>", "")
        r = run(discover(work, f"--storage-driver-limit-concurrency={lanes}"), objects=also | both, mode=hide)
        assert r.code == 1 and nothing(path) and "left out names" in r.output, (lanes, hides, r.output)
    # A prefix from elsewhere would select foreign objects.
    r = run(discover(work, small, prefix="d1"), objects=objects,
            mode=lambda n, query, text: text.replace("d1/", "x/") if "delimiter" in query else text)
    assert r.code == 1 and "a common prefix outside the requested one" in r.output and nothing(path), r.output


@case
def names_seen_before_a_timeout_are_not_lost(run, work):
    """The last of the requests that try to divide a listing never ends."""
    objects = named(["a", "b"])

    def go(hides):
        def answer(n, query, text):
            if n == 4:
                time.sleep(31)
            return text if n <= 4 else re.sub(f"<Contents><Key>{hides}</Key>.*?</Contents>", "", text)
        directory = work.with_name(f"{work.name}-{hides}")
        r = run(read_verify(), objects=objects, mode=answer, directory=directory)
        says = (r.steps[0] / "messages.log").read_text()
        # The limits of the request and of all four of them end at nearly the same time.
        assert r.count["LIST"] == 5 and ("dividing the listing timed out" in says or "cannot divide the listing by" in says), (r.count, says)
        return r
    with ThreadPoolExecutor(2) as pool:
        whole, short = pool.map(go, ["c", "b"])
    assert whole.code == 0 and counts(whole.index()) == [2, 2, 2, 0, 0], whole.output
    assert short.code == 1 and not short.index()["complete"] and "left out names" in short.output, short.output


@case
def every_version_is_selected(run, work):
    objects = {}
    for i in range(12):
        held = []
        for j in range(i % 4 + 1):
            data = b"%d.%d" % (i, j) * 50
            held.append((f"v{j}/+=", data, describe(data)))
        if i % 3 == 0:
            held.insert(len(held) // 2, (f"m{i}", None, {}))
        if i % 5 == 0:
            held.append((f"last{i}", None, {}))
        objects[f"/fixture/k{i:02}"] = held
    n = sum(data is not None for held in objects.values() for _, data, _ in held)
    markers = sum(map(len, objects.values())) - n
    r = run(read_verify("--versions=all"), objects=objects, versioned=True)
    summary = r.index()
    assert r.code == 0 and counts(summary) == [n, n, n, 0, 0] and r.count["LIST"] == 1, r.output
    assert summary["excluded_delete_marker_count"] == markers == 7
    assert " excluded_delete_markers=7\n" in r.output, r.output
    assert manifest(r.work / "verify-input.csv") == rows(objects, every=True)
    assert r.total("CountSucc", 0) == n + markers
    for size in (1, 5):
        path = selection(work)
        r = run(discover(work, "--load-op-list-include_versions=true", f"--load-op-list-max_keys={size}"),
                objects=objects)
        assert r.code == 0 and r.count["LIST"] == -(-(n + markers) // size), r.count
        assert frozen(path) == (rows(objects, every=True), [n, n, n, markers])
        discard(path)
    # Without versions, a key whose newest version is a marker does not exist.
    r = run(read_verify(), objects=objects)
    assert r.code == 0 and counts(r.index())[0] == 9, r.output
    assert manifest(r.work / "verify-input.csv") == rows(objects)


@case
def a_count_selects_the_first_objects(run, work):
    objects = stored(20, 100)
    for n in (7, 20, 21):
        r = run(read_verify(f"--object-count={n}"), objects=objects)
        kept = min(n, 20)
        assert r.code == 0 and r.count["GET"] == kept, r.output
        assert manifest(r.work / "verified.csv") == rows(objects)[:kept]
        summary = r.index()
        assert counts(summary) == [kept, kept, kept, 0, 0]
        assert (summary["selection_source_count"], summary["selection_unique_count"]) == (20, 20)


@case
def an_incomplete_listing_selects_nothing(run, work):
    objects = stored(20, 100)
    path = selection(work)
    one = ["--storage-driver-limit-concurrency=1", "--load-op-list-max_keys=6"]
    for number, change, reason in [
        (3, lambda text: 503, "HTTP 503"),
        (1, lambda text: 403, "HTTP 403"),
        (2, lambda text: text[:-3], "not well-formed"),
        (2, lambda text: text.replace("<Key>o007</Key>", "<Key></Key>"), "an entry has no key"),
        (2, lambda text: text.replace("<Size>107</Size>", "<Size>-1</Size>"), "no valid size"),
        (4, lambda text: text.replace("<IsTruncated>false</IsTruncated>", ""), "does not say whether it is complete"),
        (2, lambda text: text.replace("NextContinuationToken", "Next"), "where the next page starts"),
        (2, lambda text: text.replace("o011</NextC", "o005</NextC"), "its next page was there before"),
        (2, lambda text: text.replace("<Key>o007</Key>", "<Key>p007</Key>"), "a key outside the prefix"),
        (2, lambda text: text.replace("ListBucketResult", "Error"), "not the requested kind"),
        (2, lambda text: text.replace("<IsT", "<KeyCount>7</KeyCount><IsT"), "fewer keys than it says"),
        (2, lambda text: text.replace("<IsT", "<EncodingType>url</EncodingType><IsT"), "its keys are encoded"),
        (2, lambda text: text.replace("<IsT", "<CommonPrefixes><Prefix>o0/</Prefix></CommonPrefixes><IsT"),
         "groups of keys in place of the keys"),
        (2, lambda text: text.replace("<Prefix>o0<", "<Prefix>o<"), "a listing of another prefix"),
        (2, lambda text: text.replace("<IsT", "<KeyCount>all</KeyCount><IsT"), "it has no valid count"),
    ]:
        r = run(discover(work, *one, prefix="o0"), objects=objects,
                mode=lambda n, query, text: change(text) if n == number else text)
        assert r.code == 1 and nothing(path), (reason, r.output)
        assert "LIST discovery recorded 1 failed operation(s), refusing to publish a partial manifest" in r.output
        errors = (r.steps[0] / "errors.log").read_text()
        assert reason in errors and r.count["LIST"] == number, (reason, errors, r.count)
        assert r.custody()["listed_objects"] == r.total("CountSucc") == 6 * (number - 1)
    # Pages 2 and 3 name each other as the next one.
    r = run(discover(work, *one), objects=objects,
            mode=lambda n, query, text: text.replace("o017</NextC", "o005</NextC"))
    assert r.code == 1 and nothing(path) and "was there before" in (r.steps[0] / "errors.log").read_text(), r.output
    assert r.count["LIST"] < 9, r.count
    # A delete marker has a key as well.
    markers = objects | {"/fixture/o0/gone": [("v1", None, {})]}
    r = run(discover(work, *one, "--load-op-list-include_versions=true", prefix="o0/"), objects=markers,
            mode=lambda n, query, text: text.replace("o0/gone", "other"))
    assert r.code == 1 and nothing(path) and "a key outside the prefix" in (r.steps[0] / "errors.log").read_text()
    # An empty page there would look like the end.
    r = run(discover(work, *one, "--load-op-list-include_versions=true", prefix="o0"),
            objects={key: [("v1", *held[0][1:])] for key, held in objects.items()},
            mode=lambda n, query, text: text.replace("<NextKeyMarker>o005", "<NextKeyMarker>z"))
    assert r.code == 1 and nothing(path) and r.count["LIST"] == 1, r.output
    assert "starts outside the prefix" in (r.steps[0] / "errors.log").read_text()
    # The run never gets to its READ.
    r = run(read_verify("--threads=1"), objects=objects, mode=lambda n, query, text: 503)
    assert r.code == 1 and not r.count["GET"] and len(r.steps) == 1, r.output
    assert not r.index()["complete"] and "did not commit verify-input.csv" in r.output, r.output
    r = run(read_verify(), objects=objects, mode="no bucket")
    assert r.code == 1 and re.search(r'target bucket "\w+" does not exist; ', r.output) and not r.count, r.output


@case
def an_empty_listing_needs_permission(run, work):
    for args, code in [((), 1), (("--allow-empty-selection",), 0)]:
        r = run(read_verify("--prefix=none/", *args), objects=stored(3))
        assert r.code == code and not r.count["GET"], r.output
        assert ("verification selected zero objects; read-verify requires --allow-empty-selection" in r.output) == code
        summary = r.index()
        assert counts(summary) == [0, 0, 0, 0, 0] and summary["empty_selection"]
        assert (r.custody(0)["accepted"], r.custody(0)["listed_objects"]) == (1, 0)
        assert (r.total("CountSucc", 0), r.total("CountFail", 0)) == (0, 0)
    # A cleanup asks for at least one object.
    path = selection(work)
    r = run(discover(work, "--storage-integrity-selection-requireNonEmpty=true", prefix="none/"), objects=stored(3))
    assert r.code == 1 and "LIST discovery found no objects" in r.output and nothing(path), r.output


@case
def a_cancelled_listing_selects_nothing(run, work):
    def slow(number, query, text):
        time.sleep(0.03)
        return text
    r = run(discover(work, "--load-op-list-max_keys=1"), objects=stored(900, 10), mode=slow,
            stop=lambda server: server.count["LIST"] > 20)
    assert r.code != 0 and nothing(selection(work)) and "cancelled" in r.output, r.output
    custody = r.custody()
    assert 0 < custody["listed_objects"] < 900 and custody["stop"] == "Cancelled", custody


@case
def workers_list_everything_together(run, work):
    objects = named([f"d{i}/{j:02}" for i in range(5) for j in range(9)])
    with fleet(work) as workers:
        r = run(read_verify("--object-count=40", *workers.args), objects=objects)
        assert r.code == 0 and manifest(r.work / "verified.csv") == rows(objects)[:40], r.output
        summary = r.index()
        assert counts(summary) == [40, 40, 40, 0, 0], summary
        # Each of them names every object, as in v5.
        assert (summary["selection_source_count"], summary["selection_unique_count"]) == (3 * 45, 45)
        custody = r.custody(0)
        assert (custody["accepted"], custody["listed_objects"]) == (3 * 5, 3 * 45), custody
        assert r.total("CountSucc", 0) == 3 * 45
        for i in range(3):
            share = json.loads((r.steps[0] / f"custody.node-{i:03}.json").read_text())
            assert (share["accepted"], share["listed_objects"], share["listed_delete_markers"]) == (5, 45, 0), share
        assert not list(r.steps[0].glob("integrity.*"))
        # One bad page on one worker spoils the selection.
        bad = itertools.count()
        r = run(read_verify(*workers.args), objects=objects,
                mode=lambda n, query, text: 503 if n >= 20 and "delimiter" not in query and next(bad) == 0 else text)
        assert r.code == 1 and not r.count["GET"], r.output
        assert "LIST discovery recorded 1 failed operation(s)" in r.output, r.output
        # Nor is it whole without a name that the probes had shown.
        r = run(read_verify(*workers.args), objects=objects, mode=lambda n, query, text: re.sub(
            "<Contents><Key>d3/00</Key>.*?</Contents>", "", text) if query.get("prefix") == "d3/" else text)
        assert r.code == 1 and not r.count["GET"] and "the listing of a worker is not whole" in r.output, r.output
        logs = [path.read_text() for path in r.steps[0].glob("errors*node-*")]
        assert len(logs) == 3 and all("left out names that the storage had shown" in log for log in logs), logs
        # Only what the other workers sent is there.
        assert all(".node-" in p.name for p in r.steps[0].glob("verify-input*")), r.steps
        assert not (r.work / "verify-input.csv").exists()
        # Nothing to verify is an answer, unless a cleanup depends on it.
        r = run(read_verify("--prefix=none/", "--allow-empty-selection", *workers.args), objects=objects)
        assert r.code == 0 and counts(r.index()) == [0, 0, 0, 0, 0], r.output
        path = selection(work)
        guard = "--storage-integrity-selection-requireNonEmpty=true"
        for prefix, code in [("none/", 1), ("d1/", 0)]:
            r = run(discover(work, guard, *workers.args, prefix=prefix), objects=objects)
            assert r.code == code and nothing(path) == bool(code), r.output
        assert frozen(path)[1] == [27, 9, 9, 0]


@case
def a_nic_set_lists_the_same(run, work):
    objects = named([f"d{i}/{j:02}" for i in range(6) for j in range(10)])
    lo = ["--interfaces", "lo"]
    r = run(read_verify(*lo), objects=objects)
    assert r.code == 0 and counts(r.index()) == [60, 60, 60, 0, 0], r.output
    paths = (r.steps[0] / "nic.paths.csv").read_text().splitlines()
    assert any(",path," in line and line.split(",")[17:19] == ["6", "6"] for line in paths), paths
    path = selection(work)
    bound = "--storage-net-interfaces=lo"
    r = run(discover(work, bound, "--load-op-list-max_keys=7"), objects=objects)
    assert r.code == 0 and frozen(path) == (rows(objects), [60, 60, 60, 0]) and r.total("CountSucc") == 60, r.output
    discard(path)
    # A page that cannot even be asked for is missing too.
    r = run(discover(work, bound, "--load-op-list-max_keys=7", "--load-op-list-sharding-mode=none"), objects=objects,
            mode=lambda n, query, text: "gone" if n == 3 else text)
    assert r.code == 1 and nothing(path), r.output
    assert "LIST discovery recorded 1 failed operation(s)" in r.output, r.output
    assert (r.custody()["accepted"], r.custody()["failed"]) == (3, 1), r.custody()
    with fleet(work) as workers:
        r = run(read_verify(*lo, *workers.args), objects=objects)
        assert r.code == 0 and counts(r.index()) == [60, 60, 60, 0, 0], r.output


@case
def a_script_can_list_and_read(run, work):
    objects = stored(20, 100)
    path = selection(work)
    script = work.with_name(work.name + ".js")
    integrity = {"mode": "metadata"}
    listed = {"item": {"type": "path", "input": {"path": "/fixture"}, "output": {"file": str(path)}},
              "load": {"op": {"list": {"max_keys": 7}}, "step": {"id": "list"}}, "storage": {"integrity": integrity}}
    proof = integrity | {"input": {"provenance": "engine_step", "expectedProducerId": "list"}}
    checked = {"item": {"input": {"file": str(path)}, "output": {"file": f"{path}.out.csv"}},
               "load": {"step": {"id": "read"}}, "storage": {"integrity": proof}}
    for name in ("ListLoad", "Load"):
        if name == "Load":
            listed["load"]["op"]["type"] = "list"
        script.write_text(f"{name}.config({json.dumps(listed)}).run();\nReadLoad.config({json.dumps(checked)}).run();\n")
        r = run(["engine", f"--run-scenario={script}", "--run-id=77"], objects=objects)
        assert r.code == 0 and r.count["LIST"] == 3 and r.count["GET"] == 20, (r.count, r.output)
        assert frozen(path) == (rows(objects), [20, 20, 20, 0])
        out = path.with_name(path.name + ".out.csv")
        assert manifest(out) == rows(objects)
        discard(path), discard(out)


@case
def damage_is_found_in_a_listed_object(run, work):
    r = run(read_verify(), objects=stored(10, 100),
            damage=lambda _, path, data, meta: (data[1:], meta) if path.endswith("3") else None)
    assert r.code == 20 and counts(r.index()) == [10, 10, 9, 1, 1], r.output
    (row,) = r.table("integrity.failures.csv", FAILURES, 1)
    assert (row["key"], row["reason"]) == ("o003", "size_mismatch")


@case
def settings_are_checked_before_any_request(run, work):
    guard = "--storage-integrity-selection-requireNonEmpty=true"
    for args, text in [
        (["--load-op-limit-count=5"], "requires load.op.limit.count=0"),
        (["--load-step-limit-time=5s"], "requires load.step.limit.time=0"),
        (["--load-step-limit-size=5MB"], "requires load.step.limit.size=0"),
        (["--storage-integrity-mode=none"], "item.output.file only with storage.integrity.mode=metadata"),
        (["--load-op-recycle-mode=true"], "recycling is outside integrity metadata"),
        (["--item-type=data"], "requires item.type=path"),
        (["--item-input-path=/fixture/a"], "requires a bucket in item.input.path"),
        (["--item-input-path="], "requires a bucket in item.input.path"),
        (["--item-input-file=x.csv"], "cannot have an item.input.file"),
        (["--load-op-list-sharding-mode=some"], "must be auto, static or none"),
        ([guard, "--item-output-file="], "requireNonEmpty requires item.output.file"),
        ([guard, "--load-op-list-include_versions=true"], "requires load.op.list.include_versions=false"),
    ]:
        r = run(discover(work, *args), objects=stored(3))
        assert r.code == 2 and text in r.output and not r.count, (args, r.code, r.output)


if __name__ == "__main__":
    integrity.main(CASES, launch=Run)
