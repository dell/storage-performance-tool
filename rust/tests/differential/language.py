"""Compare scripts with several steps at the same time, and with programs, of v5 and the native binary.

Both engines run the same script against the server of `tests/mixed.py`. A
script throws if a call gives it another value than the one it expects. Its
steps have to leave the same files with the same rows. Where time ends a step,
chance decides the numbers, and only the rest has to agree.
"""

import importlib.util
from pathlib import Path

import verification

# Another module of `tests` has this name too.
spec = importlib.util.spec_from_file_location("steps", Path(__file__).with_name("stages.py"))
steps = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steps)

# The engines of v5 do not know all of today's JavaScript.
SOURCE = """
var SECONDS = java.util.concurrent.TimeUnit.SECONDS, LIST = "OUT/left.csv";
function expect(value, wanted) { if (value !== wanted) throw new Error(value + " instead of " + wanted); }
function step(type, id, count, item) {
    item.data = {size: "10KB"};
    return Load.config({load: {op: {type: type, limit: {count: count}}, step: {id: id}}, item: item});
}
function create(id, count, file) {
    return step("create", id, count, {output: file ? {path: "/fixture/" + id, file: file} : {path: "/fixture/" + id}});
}
function read(id, file) { return step("read", id, 0, {input: {file: file}}); }
"""
CASES = {}


def case(name, source, done, chance=False, nodes=1, fails=False):
    """`done` has the operation of each step and the number of its successes, None if chance decides that."""
    CASES[name] = {"source": source, "done": done, "chance": chance, "nodes": nodes, "fails": fails, "objects": {}, "mode": "",
                   "manifest": False, "kind": "Load", "threads": 4}


A, B = {"pair-a": ("CREATE", 120)}, {"pair-b": ("CREATE", 80)}
TOGETHER = """
    var a = create("pair-a", 120).start(), b = create("pair-b", 80).start();
    expect(b.await(20, SECONDS), true);
    a.await();
    a.close();
    b.close();"""
case("at-the-same-time", TOGETHER, A | B)
case("on-workers", TOGETHER, A | B, nodes=2)
case("one-after-the-other", 'create("pair-a", 120).start().await().close(); create("pair-b", 80).start().await().close();', A | B)
case("nobody-waits", 'create("pair-a", 120).start(); java.lang.Thread.sleep(4000);', A)
case("the-script-ends-first", 'create("pair-a", 0).start(); java.lang.Thread.sleep(2000);', {"pair-a": ("CREATE", None)}, chance=True)
case("the-time-is-over", """
    var a = create("pair-a", 0, LIST).start();
    expect(a.await(2, SECONDS), false);
    a.close();
    read("pair-b", LIST).run();""", {"pair-a": ("CREATE", None), "pair-b": ("READ", None)}, chance=True)
case("stopped", 'var a = create("pair-a", 0).start(); java.lang.Thread.sleep(2000); a.stop(); a.close(); create("pair-b", 80).run();',
     {"pair-a": ("CREATE", None)} | B, chance=True)
case("used-twice", 'var a = create("pair-a", 120); a.run(); a.run();', A, fails=True)
case("started-and-run", 'var a = create("pair-a", 120); a.start(); a.start(); a.run(); create("pair-b", 80).run();', A | B)
case("a-program", """
    var one = new java.lang.ProcessBuilder("sh", "-c", "sleep 1; echo first; echo second; exit 3").start();
    var two = new java.lang.ProcessBuilder("sh", "-c", "echo other >&2").start();
    create("pair-a", 120).run();
    expect(one.waitFor(), 3);
    expect(two.waitFor(), 0);
    var lines = new java.io.BufferedReader(new java.io.InputStreamReader(one.getInputStream()));
    expect(String(lines.readLine()) + lines.readLine() + lines.readLine(), "firstsecondnull");
    expect(String(new java.io.BufferedReader(new java.io.InputStreamReader(two.getErrorStream())).readLine()), "other");""", A)


class Pair(steps.Pair):
    def __init__(self, options, name, work):
        self.options, self.name, self.work, self.case = options, name, work, CASES[name]
        work.mkdir()

    def script(self, directory, staged):
        source = (SOURCE + self.case["source"]).replace("OUT", str(Path(staged).parent / "out"))
        (directory / "scenario.js").write_text(source)

    def step(self, step, places):
        found = super().step(step, places)
        # v5 creates this one with its first line.
        found["files"] = [name for name in found["files"] if name != "errors.log"]
        return found

    def balance(self, server, found):
        given = self.case["done"]
        assert found["steps"].keys() == given.keys(), (found["steps"].keys(), self.log)
        for name, (op, count) in given.items():
            (row,) = found["steps"][name]["metrics.total.csv"]
            assert row["OpType"] == op and (int(row["CountSucc"]) == count or count is None and int(row["CountSucc"])), row
            if count is None:
                del row["CountSucc"], row["Size"]
        if self.case["chance"]:
            del found["left"]


def compare(options, name, top):
    pair = Pair(options, name, top / name)
    java, java_output = pair.engine(False), pair.output + pair.log
    native, native_output = pair.engine(True), pair.output + pair.log
    found = [text for _, text in verification.differences(java, native)]
    if java["failed"] != pair.case["fails"]:
        found.append(f"Java: expected {'a' if pair.case['fails'] else 'no'} failure")
    if found and options.verbose:
        found += ["Java: " + java_output[-3000:], "native: " + native_output[-3000:]]
    return found


if __name__ == "__main__":
    verification.main(CASES, compare, __doc__)
