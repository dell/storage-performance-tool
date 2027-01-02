"""Compare how v5 and the native binary list the objects of a bucket.

Both engines run the same script against the server of `tests/listing.py`. They
have to send the same requests, count the same objects and say the same about
the parts into which they have divided the listing.
"""

import importlib.util
import json
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import verification  # Puts the directory of the next one before this one.

import listing  # isort: skip

spec = importlib.util.spec_from_file_location("mixes", Path(__file__).with_name("mixed.py"))
mixes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixes)
CASES = {}


def names(*forms, count=100):
    return [form.format(i) for form in forms for i in range(count)]


def case(name, keys, listed, *args, prefix=None, threads=4, limit=None, mode="", versions=1, failed=0, **options):
    """`listed` is the number of names that the step has to count."""
    objects = {f"/fixture/{key}": [*((f"v{i}", b"some data", {}) for i in range(versions)),
                                   *([("m", None, {})] if versions > 1 and key[-1] in "02468" else [])] for key in sorted(set(keys))}
    CASES[name] = {"objects": objects, "listed": listed, "failed": failed, "args": args, "prefix": prefix, "threads": threads,
                   "mode": mode, "limits": limit or {}, "options": options, "fails": False, "chance": False, "nodes": 1}


def wrong(status, *needed):
    """An error for the requests whose query has all of these."""
    def answer(number, query, text):
        return status if all(query.get(name, "").endswith(end) for name, end in needed) and dict(needed).keys() <= query.keys() else text
    return answer


FLAT = names("a{:03}", "b{:03}")
TREE = names("b/{}", "c/{}", "d/{}", "é f/{}", count=10) + [f"a/g{i:02}/{j:02}" for i in range(20) for j in range(10)]
case("one-lane", FLAT, 200, threads=1, max_keys=30)
case("pages-of-thousand", names("k{:04}", count=2300), 2300, threads=1)
case("below-a-prefix", FLAT, 100, threads=1, prefix="b")
case("below-a-slash", TREE, 200, prefix="/a/", max_keys=7)
case("by-delimiter", TREE, 240, max_keys=7)
case("by-another-delimiter", names("x{}_y", "z{}_y", count=20) + ["beside"], 40, max_keys=50)
case("by-first-character", names("{}x", "q{}", "-{}"), 200, max_keys=7)
case("by-own-characters", FLAT, 200, sharding={"mode": "static", "charset": "ba", "radix": 2})
case("no-delimiters", TREE, 230, mode=wrong(501, ("delimiter", "")), max_keys=50)
case("whole", FLAT, 200, max_keys=30, sharding={"mode": "none"})
case("grouped", TREE + ["a", "b"], 2, threads=1, delimiter="/")
case("versions", FLAT, 700, threads=1, include_versions=True, versions=3, max_keys=40)
case("versions-in-shards", TREE, 840, include_versions=True, versions=3, max_keys=40)
case("with-metadata", FLAT, 200, threads=1, fetch_metadata=True)
# v5 asks for more pages until it notices that there were enough names, so only the number of pages can be the same.
case("one-page-at-most", FLAT, 30, threads=1, max_keys=30, limit={"count": 1})
case("a-page-fails", FLAT, 90, threads=1, max_keys=30, failed=1, mode=wrong(503, ("continuation-token", "a089")))
case("settings-of-splits", TREE, 240, max_keys=7, sharding={"split": {"pages": 1}, "summary": True})


class Storage(listing.Storage):
    def do_GET(self):
        with self.server.lock:
            self.server.seen.append(tuple(sorted(parse_qsl(urlsplit(self.path).query, keep_blank_values=True))))
        super().do_GET()


class Server(listing.integrity.Server):
    sorts = False

    def __init__(self, *args):
        super().__init__(*args)
        self.seen = []


class Missed(AssertionError):
    """Fewer names were counted than listed."""


class Pair(mixes.Pair):
    handler, service = Storage, Server

    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def script(self, directory, staged):
        case = self.case
        item = {"type": "path", "input": {"path": "/fixture"}}
        if case["prefix"] is not None:
            item["naming"] = {"prefix": case["prefix"]}
        config = {"item": item, "load": {"op": {"type": "list", "list": case["options"], "limit": case["limits"]}, "step": {"id": "pair-list"}},
                  "storage": {"driver": {"limit": {"concurrency": case["threads"]}}, "targetBucket": {"provision": False}}}
        (directory / "scenario.js").write_text(f"Load.config({json.dumps(config)}).run();\n")

    def target(self, server):
        return [*super().target(server), *self.case["args"]]

    def balance(self, server, found):
        (row,) = found["steps"]["pair-list"]["metrics.total.csv"]
        listed, failed = int(row["CountSucc"]), int(row["CountFail"])
        if failed == self.case["failed"] and listed < self.case["listed"]:
            raise Missed(f"{listed} instead of {self.case['listed']} names")
        assert (listed, failed) == (self.case["listed"], self.case["failed"]), row

    def asked(self, server):
        return {"requests": sorted(server.seen)}

    def step(self, step, places):
        found = super().step(step, places)
        lines = [line.split(" | ") for line in (step / "messages.log").read_text().splitlines()]
        found["told"] = [(line[1].strip(), line[-1].removeprefix(f"{step.name}: ")) for line in lines
                         if "LIST" in line[-1] and "skipping item input scatter" not in line[-1]]
        return found


def compare(options, name, top):
    # Some machines make that likely.
    for again in range(1, 16):
        pair = Pair(options, name, top / f"{name}-{again}")
        try:
            java, java_output = pair.engine(False), pair.output + pair.log
            break
        except Missed as error:
            # v5 hands on the operation of a page before it reads its counts, so the next page may have cleared them.
            if again == 15:
                raise
            print(f"{name}: v5 counted {error}, once more", flush=True)
    native, native_output = pair.engine(True), pair.output + pair.log
    step = native["steps"]["pair-list"]
    for extra in set(step) - set(java["steps"]["pair-list"]):
        # v5 writes these only for some operations.
        assert extra.startswith("operation.lifecycle."), extra
        del step[extra]
    step["files"] = [file for file in step["files"] if not file.startswith("operation.lifecycle.")]
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != pair.case["fails"]:
        found.append(f"Java: expected {'a' if pair.case['fails'] else 'no'} failure")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
