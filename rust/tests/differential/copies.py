"""Compare how v5 and the native binary find their objects in the storage, copy them there, and name new ones.

Both engines run the same script against the server of `tests/copies.py`, which
lists its objects page by page and makes the copies itself. They have to ask for
the same objects, list the same items with the same offsets, and leave the same
objects. Which operation gets which value of an expression is a matter of
chance, so these names are compared without that.
"""

import copy
import csv
import importlib.util
import json
import re
import threading
from pathlib import Path
from urllib.parse import parse_qsl

import verification  # Puts the directory of the next one before this one.

import copies  # isort: skip
import integrity  # isort: skip

spec = importlib.util.spec_from_file_location("mixes", Path(__file__).with_name("mixed.py"))
mixes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mixes)

CASES = {}
OWN = "obj/"  # What the names of new objects start with.


def load(op, n=0, *, find=None, prefix=OWN, into=None, listed=None, out=False, verify=False, again=False, size="10000B"):
    """`find` is the path where the objects are, `into` that of new ones, and `listed` the name of an item list. With
    `out` the step writes one."""
    item = {"data": {"size": size, "verify": verify}, "naming": {"prefix": prefix}}
    given = ({"path": find} if find is not None else {}) | ({"file": f"STAGED/{listed}.csv"} if listed else {})
    output = ({"path": into} if into is not None else {}) | ({"file": "LIST"} if out else {})
    item |= ({"input": given} if given else {}) | ({"output": output} if output else {})
    return {"load": {"op": {"type": op} | ({"limit": {"count": n}} if n else {}) | ({"recycle": {"mode": True}} if again else {})}, "item": item}


def case(name, *steps, done, objects=None, staged=None, nodes=1, fails=False, varies=None, args=()):
    """Each of the `steps` is a load, or the loads of a pipeline. `done` has the successes and failures of each load.
    `varies` leaves out what differs between the names that two engines give."""
    CASES[name] = {"steps": [one if isinstance(one, list) else [one] for one in steps], "done": done, "objects": objects or {},
                   "staged": staged or {}, "nodes": nodes, "fails": fails, "varies": varies or (lambda name: name), "args": args}


NEW = load("create", 30, into="/fixture", out=True)
ALL = (30, 0)
some = copies.stored(12, "a/b/") | copies.stored(5, "other/")
rows = lambda *names: "".join(f"{name},{100 + i:x},{100 + i},0/0\n" for i, name in enumerate(names))

case("own-objects", NEW, load("read", find="/fixture", out=True), load("delete", find="/fixture"), done=[ALL] * 3)
case("compared-objects", NEW, load("read", find="/fixture/", out=True, verify=True), done=[ALL] * 2)
case("states-of-objects", NEW, load("update", find="/fixture", out=True), done=[ALL] * 2)
case("other-names", load("read", find="/fixture", prefix="a/", out=True), load("stat", find="/fixture", prefix="other/0000"),
     done=[(12, 0), (1, 0)], objects=some)
# Without the slash, v5 finds nothing, and says nothing about that.
case("whole-bucket", load("read", find="/fixture", prefix="", out=True), done=[(17, 0)], objects=some)
case("a-slash-first", load("read", find="/fixture", prefix="/a/", out=True), done=[(12, 0)], objects=some)
case("fewer-than-there-are", NEW, load("read", 7, find="/fixture", out=True), done=[ALL, (7, 0)])
case("repeated", NEW, load("read", 100, find="/fixture", again=True), done=[ALL, (100, 0)])
case("many-pages", load("read", find="/fixture", prefix="", out=True), load("delete", find="/fixture", prefix=""), done=[(2345, 0)] * 2,
     objects=copies.stored(2345, size=1))
case("pipeline-of-what-is-there", NEW, [load("read", find="/fixture"), load("delete", out=True)], done=[ALL] * 3)
case("found-for-workers", NEW, load("read", find="/fixture", out=True), load("delete", find="/fixture"), done=[ALL] * 3, nodes=2)

case("copies", NEW, load("create", find="/fixture", into="/other/new", out=True), load("read", find="/other", prefix=f"new/fixture/{OWN}", verify=True),
     done=[ALL] * 3)
case("copies-of-other-names", load("create", find="/fixture", prefix="a/", into="/other", out=True), done=[(12, 0)], objects=some)
case("fewer-copies", NEW, load("create", 4, find="/fixture", into="/other/x/", out=True), done=[ALL, (4, 0)])
case("copies-for-workers", NEW, load("create", find="/fixture", into="/other/new", out=True), done=[ALL] * 2, nodes=2)
# v5 signs a source with a character that is not ASCII in another way than it sends it, so the server refuses the copy.
strange = {f"/fixture/a b/{key}": [("", b"x" * 100, {})] for key in ("1+1", "50%", "q?x=1&y", "~z", "a=b")}
case("encoded-sources", load("create", find="/fixture", prefix="a b/", into="/other/c d", out=True), done=[(5, 0)], objects=strange)
case("copies-of-a-list", load("create", find="/fixture", into="/other/new", listed="old", out=True), done=[(3, 2)], objects=some,
     staged={"old": rows("/fixture/a/b/0000.bin", "/fixture/a/b/0001.bin", "/fixture/other/0002.bin", "/fixture/none", "/fixture/a/none")})
case("copies-of-plain-names", load("create", find="/fixture/a", into="/other/new", listed="old", out=True), done=[(2, 0)], objects=some,
     staged={"old": rows("b/0000.bin", "b/0001.bin")})
case("copies-and-then", [load("create", find="/fixture", prefix="a/", into="/other/new"), load("read"), load("delete")],
     done=[(12, 0)] * 3, objects=some)

NUMBER = "${this.last() + 1}%{0}"
numbers = lambda name: re.sub(r"[0-9]+-", "N-", name)
places = lambda name: re.sub(r"^(/[a-z]+/)([0-9a-f]/){1,2}", r"\1D/", name)
case("numbered-names", load("create", 30, into="/fixture", prefix=f"{NUMBER}-", out=True), done=[ALL], varies=numbers)
case("random-directories", load("create", 30, into="/fixture/${path:random(16, 2)}", out=True), done=[ALL], varies=places)
case("both", load("create", 30, into="/fixture/${path:random(16, 2)}", prefix=f"{NUMBER}-", out=True), done=[ALL],
     varies=lambda name: numbers(places(name)))
case("names-for-later-loads", [load("create", 30, into="/fixture", prefix=f"{NUMBER}-"), load("read", verify=True), load("delete")],
     done=[ALL] * 3, varies=numbers)
case("numbered-by-workers", load("create", 30, into="/fixture", prefix=f"{NUMBER}-", out=True), done=[ALL], varies=numbers, nodes=2)


class Pair(mixes.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def engine(self, native):
        case, directory = self.case, self.work / ("native" if native else "java")
        (directory / "staged").mkdir(parents=True)
        for name, text in case["staged"].items():
            (directory / f"staged/{name}.csv").write_text(text)
        script = ""
        for i, loads in enumerate(case["steps"]):
            common = json.dumps({"load": {"step": {"id": f"pair-{i}"}}, "storage": {"driver": {"limit": {"concurrency": 4}}}})
            texts = [json.dumps(one).replace("LIST", f"OUT/list{i}.csv") for one in loads]
            if len(loads) > 1:
                script += f"PipelineLoad.config({common})" + "".join(f".append({text})" for text in texts) + ".run();\n"
            else:
                script += f"Load.config({common}).config({texts[0]}).run();\n"
        home = directory / "out" if native else Path("/tmp/out")
        source = directory / "scenario.js"
        source.write_text(script.replace("STAGED", str(directory / "staged" if native else "/tmp/staged")).replace("OUT", str(home)))
        server = copies.Run.service(copy.deepcopy(case["objects"]), copies.Has(), False, None, copies.Storage, self.options.gateway)
        server.sorts = native
        with server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            args = ["--run-id=77", "--storage-driver-type=s3", *self.target(server), "--storage-auth-uid=fixture",
                    f"--storage-auth-secret={integrity.SECRET}", "--storage-auth-version=4", "--item-naming-type=serial",
                    "--item-naming-seed=5", *case["args"]]
            try:
                code = self.native(home, source, args) if native else self.java(directory, source, args)
            finally:
                server.shutdown()
                thread.join()
            assert server.failure is None, server.failure
        return self.found(directory, server, code, native)

    def found(self, directory, server, code, native):
        varies, done, size, told = self.case["varies"], [], [], []
        for i in range(len(self.case["steps"])):
            step = directory / f"out/log/pair-{i}"
            if not (step / "metrics.total.csv").exists():
                continue
            with (step / "metrics.total.csv").open(newline="") as f:
                for row in csv.DictReader(f):
                    done.append((int(row["CountSucc"]), int(row["CountFail"])))
                    size.append(int(row["Size"]))
            logs = [step / name for name in ("messages.log", "errors.log")]
            lines = [line for log in logs if log.exists() for line in log.read_text().splitlines()]
            told += [line.split(" | ")[-1] for line in lines if "listed key" in line or "copy output path" in line]
        expected = [tuple(one) for one in self.case["done"]]
        assert self.case["fails"] or done == expected, ("native" if native else "java", done, self.output[-2000:])
        about = lambda seen: (seen.method, *seen.target.partition("?")[::2])
        requests = [about(seen) for seen in server.seen]
        objects = [(method, varies(copies.unquote(path)), query) for method, path, query in requests
                   if path.count("/") > 1 and "list-type" not in query]
        pages = [dict(parse_qsl(query, keep_blank_values=True)) for method, _, query in requests if method == "GET" and "list-type" in query]
        lists = {}
        for path in sorted((directory / "out").glob("list*.csv")):
            with path.open(newline="") as f:
                # A name with a value of chance can go with another offset.
                lists[path.name] = sorted([varies(row[0]), *row[1:]] for row in csv.reader(f))
        return {
            "failed": code != 0, "done": done, "bytes": size, "told": sorted(told), "lists": lists,
            # v5 asks for a page after the last one if that was full, and says where each begins.
            "listed": sorted({(page.get("prefix", ""), page["list-type"]) for page in pages}),
            # v5 repeats the objects in the order in which they come back.
            "requests": sorted(set(objects)), "number of requests": len(objects),
            "copies": sorted(copied for kind, *copied, _ in server.log if kind == "COPY"),
            # v5 has made 256 names before the first object, to find out how large objects are.
            "numbers": sorted(int(number) - (0 if native else 256) for path in server.objects for number in re.findall("([0-9]+)-", path)),
            "objects": sorted((varies(path), integrity.sha(versions[-1][1])) for path, versions in server.objects.items()),
        }


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output
    native, native_output = pair.engine(True), pair.output
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != bool(pair.case["fails"]):
        found.append(f"Java: expected {'a' if pair.case['fails'] else 'no'} failure")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
