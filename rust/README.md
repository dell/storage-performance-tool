# Native SPT preview

This workspace contains the experimental bake-off tools and the native CLI preview. From this directory, run the following with a recent Rust toolchain.

```sh
cargo build --locked -p spt-bin
./target/debug/spt --version
./target/debug/spt version
./target/debug/spt version --json
```

The text commands print the same three lines as the Go CLI. Both build profiles
include `dummy-mock`, `fs`, `js` and `s3`. On Linux x86-64 and arm64 they also report
`worker-session`. The default build also includes
[`s3-aws`](#send-requests-with-the-aws-sdk),
[`s3-tables`](#measure-tables-in-s3-tables) and, on Linux glibc,
[`s3-rdma`](crates/spt-driver-rdma/README.md). Build `spt-bin`
with `--no-default-features` to omit them, or add `--features s3-aws` or
`--features s3-tables` to keep that one. The shipped Go CLI and Java engine remain available.

The [worker launcher](crates/spt-orchestrator/README.md#launch-a-worker-session)
reserves `spt node --worker-session` for private control over one-way pipes
and authenticated RPCs. The private protocol supports preparing and
starting individual native steps and fetching their terminal files.
Only trusted launchers may send work. A worker can contact configured
S3 endpoints. It accepts no scripts. The only host path that it takes from a controller is that of
`item.data.input.file`, which it reads, except with the `fs` driver, where it works on the files that
its controller names. Use plain `spt node` for REST.

## Run a local step

```sh
./target/debug/spt run mock -t 4 -o 4KiB -n 100 --headless
./target/debug/spt engine --log-dir results --load-step-id=sample --load-op-limit-count=100
./target/debug/spt run --scenario tests/differential/fixtures/handoff.js --log-dir handoff
```

Each `spt run` makes [its own results directory](#read-the-results-of-a-run).
With `--log-dir`, use a fresh one when repeating a named step. Results live under
`<log-dir>/log/<step-id>/`. The runner refuses to overwrite an existing step or
item list. It closes the seed inventory before the next step opens it.
`custody.json` reports selected, attempted, accepted, failed, unattempted and
unresolved operations, and more for [objects in parts](#store-and-read-objects-in-parts). A drain timeout leaves unresolved operations visible
and fails the run. Ctrl-C and SIGTERM request a stop. Argument errors exit 2
and execution failures exit 1. As in v5, a step that succeeds on some requests
and fails on others can exit 0. Inspect the failure counts before using results.
A step that repeats its objects, such as a read with a duration, leaves out those on
which an operation has failed, and ends once no other is left, as in v5. Requests that are
already under way can still ask for one of them. Each worker repeats its own objects, after it
has had each of them once. If a count of operations ends the step, a worker can have fewer of them than objects.
`messages.log`, or `messages.node-NNN.log` of each worker, says how many a step with one load left out.
A positive `--load-op-limit-fail-count=N` allows N failures and requests a
stop on the next failure. Already running requests may still finish. Zero
disables the limit. The next step receives only successful items. A step
with no successes fails.
Explicit naming seeds stay fixed across steps. Default seeds refresh per step.
Measured timings below one microsecond use the one-microsecond bucket.
After at least one millisecond idle the client checks for a closed connection
before reuse. A close racing transmission fails the request without replay.

The [CLI guide](crates/spt-cli/README.md) covers S3 flags, environment settings
and cleanup. Use a dedicated test bucket. An explicit cleanup of an existing
inventory deletes its objects. By default S3 uses one path-style endpoint. It supports fixed
object sizes, signature versions 2 and 4 and verified TLS with the system roots
or `SSL_CERT_FILE`. PQC modes are `off`, `prefer` and `require`. Choose an
explicit inventory for reads or let the CLI seed one. Keep input files immutable
during the run. The engine caches small lists and uses a bounded index for large
ones. A CSV row may contain at most 8192 bytes. Optional
drivers are outside this preview. [Configuration](crates/spt-config/README.md) documents the full
schema and expression subset. Schema visibility alone does not imply execution
support.

Local JavaScript is **trusted code**. Use a dedicated home and only run scripts
you trust with the selected credentials and storage. QuickJS runs Load,
CreateLoad, PreconditionLoad, ReadLoad, UpdateLoad, StatLoad, DeleteLoad, ListLoad,
MixedLoad and NoopLoad steps, and
[PipelineLoad and WeightedLoad](#run-several-loads-in-one-step), one after the
other or [at the same time](#run-steps-at-the-same-time). Promises and general
Java class loading are unavailable. Helpers support sleep, echo,
[a few commands for item files and other programs](#commands-of-scripts). They
require Unix. As in v5, a script has the variables of the environment as its own.
Groovy and Python scenarios are refused.

## Read the results of a run

`spt run` ends with a summary of its steps: what ran where and with which
options, the rates, bandwidths, latencies and failures of each phase, and
warnings about all that makes the numbers doubtful. In a terminal it prints a
short one. The whole summary is always in the results directory.

```sh
spt results                    # The runs below ./results, the newest first
spt results results/RUN        # The summary of one of them
```

`spt results` also reads the results directories of v5. Without a stored
summary, for example after a crash, or for the steps of `spt engine`, it makes
one from the files that are there.

A run makes the directory `<label>-<timestamp>` in `./results`, or in the
directory that `--results-dir` names. `--log-dir` and `SPT_LOG_DIR` name
exactly the directory of the run. It has these files:

| File | Content |
| --- | --- |
| `spt_<name>_results_summary.txt` | The summary |
| `index.json` | Each step with its files, and the outcome of a [verification](#verify-object-integrity) |
| `spt_run_params.json` | The options without secrets, the hosts, how the run ended, the details of deletes and the counters of the S3-RDMA driver |
| `engine.info.json` | The [build](#engine-build-identity) of the engine |
| `log/<step-id>/` | The files of each step |
| A `.js` file | The script of a run with `--scenario` |

- The names of files in `index.json` begin at the results directory. v5 has
  the files of all steps side by side, as `<step-id>.<name>`.
- Another run with the same `--log-dir` replaces these files. If they are those
  of a verification, or if nobody can read their `index.json`, SPT refuses the
  run before it starts.
- A run exits 1 if a phase, or one operation of a mixed phase, has failures and
  no success, as in v5. A clean-up may fail. Each load of a script with an ID of
  its own is a phase.
- A run also exits 1 if its summary cannot be produced, for example because one
  of these files cannot be written. The files of its steps stay. The exit code
  of a run that was stopped does not depend on its summary.
- `--auto-terminate-seconds N` stops the whole run after N seconds, or that long
  after the workers have started. The run then exits 0 if none of its phases has only
  failures, every request got its result within the drain time and no worker was lost.
  It exits 1 if a delete step has broken its failure budget, found kept objects, run out
  of objects before its time or not yet looked for all its objects, or if no step has
  begun. So does a verification, as it has not checked all objects.
- A step that ended early says why, for example because of its failure limit.
  v6 takes the reason from `custody.json`. v5 infers it from the limits and counts.
- With S3-RDMA, the phase has a line with the requests that moved their payload
  over RDMA and over HTTP. If a worker did not report its counters, a warning
  takes the place of this line.

## Run an archived workload again

`spt replay` takes the launch script and the scenario of an old run of SPT or
Mongoose from a web server, turns them into a scenario for the storage of
today and runs that. First look at what it would do:

```sh
spt replay --from https://archive.example.com/results/42/ --generate-only -O preview
spt replay --from https://archive.example.com/results/42/ --bucket mine --headless
```

- The folder needs a listing with links to the files, a launch script (`.sh`)
  and the scenario that this script names. A results directory of
  `spt run` has no launch script, so its scenario is for `spt run --scenario`.
- Endpoints, credentials, workers and the network options come from the same flags
  and variables as for `spt run`, never from the archive. The exception is an archived
  setting that turns TLS on or off, and a warning says if the endpoints disagree with it.
  Without `--bucket` and `S3_BUCKET`, the bucket has the name of the old one.
- If a step names an item file of this host by its absolute path, the file has to be
  there. SPT refuses each item list that names an object of another bucket: such a
  file before the start, and one below the results directory when its step begins.
- The archive decides sizes, limits, concurrency and the order of the steps. SPT
  refuses options such as `--threads`, and changes no concurrency if there are more or
  fewer endpoints or workers than in the archive.
- Each step gets a new ID, `<label>-<number>-<timestamp>-<operation>`, and paths
  of item files follow it.
- SPT never runs a command of an archive. It knows `sleep`, `echo`, `rm`, `cat`,
  `cp`, `mv`, `shuf`, `split -l` and `sed /REGEX/d` on item files, and refuses
  others.
- The report before the start has the source, the target, all steps, the
  commands and warnings. In a terminal, SPT then waits for Enter.
  If any step cannot run, nothing starts, and a line
  `Replay failure class: <class>` names the reason for programs, as in v5.
- The results directory also gets `replay-scenario.js` and `replay-metadata.json`.
  With `-O`, they go there instead, together with `defaults.yaml`, which has the
  settings of the run without its secrets.
- Downloads follow `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`. A file can have up to 16 MiB.

Differences from v5:

- A JavaScript archive runs in a recorder that only notes its steps and
  commands, so variables, loops and functions work, and a name that
  the program puts together is not missed. Other Java classes are refused.
- Replays over RDMA run. Rate and size limits of JSON archives
  and bucket counts of JavaScript archives are kept.
- A step that reads the objects below a path, without an item file, is refused, and so is a URL
  with credentials or a query.
- Settings of a JavaScript archive that SPT does not know are refused by name,
  and the other ones of v5's `spt replay` that belong to Docker or the Java engine are gone.

### Commands of scripts

Any trusted script can use the same commands without a shell:

```javascript
const list = spt.homeDir() + "/log/first/items.csv";
spt.exec(["cat", list, list], {stdout: {to: spt.homeDir() + "/twice.csv"}});
spt.exec(["shuf", "twice.csv"], {cwd: spt.homeDir(), stdout: {appendTo: "more.csv"}});
spt.sleep(1500);
```

Files have to be in the results directory of the run, and a command cannot
read the file that it writes. A failure is an error, which ends a scenario that does
not catch it.

`java.lang.ProcessBuilder` starts any program of this host, also several at the same
time and beside the steps, on Linux and macOS:

```javascript
const program = new java.lang.ProcessBuilder("sh", "-c", "iostat -x 5 > iostat.txt").start();
CreateLoad.config({load: {op: {limit: {count: 100000}}}}).run();
program.destroy();
```

- A program starts in the working directory of SPT unless the script sets another,
  has the environment of SPT, which can hold credentials, and gets no input.
- SPT keeps up to 1 MiB each of its output and its errors. Use `redirectOutput`, or a
  shell as above, for more. To read a line that is not complete makes the script wait.
- At the end of the scenario, SPT stops programs that still run, with all that
  they have started in the background. After two seconds it kills them. It does not find
  those that have left the process group of their program, as with `setsid`.
- A redirect to a named pipe waits until somebody reads from it.
- On Windows, `ProcessBuilder` only knows `sleep` and `echo`. Scripts for `spt node` have
  neither these nor programs.

## Look at a run from outside

- `--api-port PORT` serves the measurements of the run on 127.0.0.1 while it lasts, like
  [the one of the engine](#monitor-and-control), for `spt status` or a scraper of
  `/metrics`. Unlike in v5, a run without this option listens on no port.
- `--trace-file FILE` also writes everything that SPT prints to a file, with the time (UTC)
  of each line. That includes what a script prints, and its programs after `inheritIO()`.
  An older trace with this name is replaced, or kept with `--trace-append`. SPT knows it by
  its first lines and never writes into any other file that exists. Unlike in v5, a run does
  not make a trace by itself.
- `--generate-only` writes the steps of a run to `spt-scenario-<run ID>.js` in the current
  directory, prints them and runs nothing. `--keep-scenario` writes them and runs them.
  The file begins with the command that runs it, on the same workers. It has no
  credentials. Each run needs a results directory of its own, so give the command another
  `--log-dir` before you run the steps again. In a run, SPT also cleans up after a failure,
  skips a cleanup without objects, and judges the evidence of a verification or a delete,
  which the script alone does not. `read-verify` and `delete` with `--items-file` cannot be
  written as a script, as SPT checks and copies the list before the steps.

### Options of v5 that are gone

SPT needs no container, no Java and no ports between its processes any more.

| Options | Now |
|---|---|
| `--spt-image`, `--skip-image-pull`, `--network-mode`, `--attach-existing` | Refused (exit 2). Each run brings its own executable to the workers. `--skip-image-pull=false` and `--attach-existing=false` have no effect, with a warning. |
| `--force`, `--force-cleanup`, `--rmi-port-start`, `--rmi-port-count`, `--rmi-registry-port`, `--service-threads`, `--shutdown-on-complete`, `--shutdown-linger`, `--auto-results-debug`, `--create-prefix`, `--output-dir` of `spt run`, and `--api-port` of `spt verify` | No effect, with a warning. |
| `--debug`, `--log-level`, `--log-file`, `--log-append` | No effect, with a warning. Failures are in the `errors.log` of their step, and `--trace-file` has the rest. |

`SPT_IMAGE`, `SPT_SKIP_IMAGE_PULL` and `SPT_SERVICE_THREADS` are ignored.

## Verify object integrity

`write-verify` stores each object with the SHA-256 digest of its payload,
then reads all of them back and compares. `read-verify` checks objects that
such a run stored before. It reads the manifest of that run or lists what is
in the bucket now.

```sh
spt run write-verify -b bench -e https://store.example -n 1000 -t 16
spt run read-verify -b bench -e https://store.example --items-file results/RUN/written.csv
spt run read-verify -b bench -e https://store.example --prefix backups/
```

The rules and files are those of the
[v5 integrity guide](../cli/docs/S3_INTEGRITY.md).

- The digest, its algorithm and the size are signed object metadata. A write
  hashes its payload first. That time counts toward the duration of the
  operation, not toward its latency.
- A read hashes the body while it arrives. Content that does not match its
  own metadata, or missing metadata, makes it a failed, corrupt operation. A
  broken transfer is an ordinary failure.
- An intact object proves nothing if it is not the selected one. A reply that
  names another version, or an object of another size than in the manifest,
  is therefore an ordinary failure too. v5 accepts both. If replies name no
  version at all, `messages.log` states how many. An unversioned bucket may
  do that.
- Both commands accept `--interfaces` and [`--use-rdma`](#run-s3-over-rdma).
  Before an RDMA read, SPT fills the registered buffer with random content. A
  service that reports success without writing the whole object is therefore
  caught, unless what it left out matches by chance. For a single byte that
  chance is 1 in 256. The buffer is used again only after a read that had the
  right content. Objects of less than 16 bytes use HTTP.
- `--defer-verification` stops after the writes. Keep `written.csv` for a
  later `read-verify`.
- `--cleanup` deletes only the objects that were verified.
- With [workers](#run-a-distributed-step), each one hashes and verifies its
  own share. The controller compares their evidence with their operation
  counts and writes the same files as a run on one host. The column `node`
  names the worker. What each worker sent stays in the step directory as
  `*.node-NNN.csv`. If a worker is lost, the run fails, but the corrupt
  objects that it had reported still count, without a row for each of them.
- `--items-file` takes `written.csv`, `verified.csv` or
  `verify-remaining.csv` of an earlier run, or any CSV with their header.
  The order does not matter, repeated rows count once. SPT checks and copies
  the file before the first request, so it can also be a pipe. An `items.csv`
  has no digests and is refused. A file without objects needs `--allow-empty-selection`.
- Without `--items-file`, a LIST step first selects the current objects with
  `--prefix`, or all of the bucket. `--versions all` selects every version.
  `--object-count` keeps only the first objects in the order of their names.
  A page that fails, is incomplete or contradicts the request ends the run,
  because the missing objects would go unnoticed. A selection without objects needs
  `--allow-empty-selection`.
- Concurrent lanes divide a listing when the names below the prefix form at
  least as many groups as there are lanes. `messages.log` notes the number of
  groups. SPT asks for the groups first, and the selection fails if a name
  that it saw then is missing later (`listing_gap` in `custody.json`). Deleting
  objects at the same time can cause this,
  `--engine-override=load.op.list.sharding.mode=none` avoids it.
  Every worker lists all objects, as in v5, so
  `selection_source_count` counts each object once per worker.
- `ListLoad` in a script selects objects with `storage.integrity.mode=metadata`,
  `item.type=path` and the bucket in `item.input.path`. Without that mode it
  [measures the listing](#measure-listings).

The results directory holds these files, and the directory of each step its
own part:

| File | Content |
| --- | --- |
| `written.csv` or `verify-input.csv` | The objects to verify |
| `verified.csv` | The objects that have the right content |
| `verify-remaining.csv` | The others, to verify again |
| `integrity.failures.csv` | One row per corrupt object with its reason |
| `integrity.performance.csv` | The work of hashing per phase |
| `index.json` | These files and all counts under `integrity` |

A `*.complete.json` beside a list of objects commits it. A list without one
comes from an interrupted step and is not evidence. SPT never replaces the
files of another run, including its `index.json`, so use a fresh results
directory.

| Exit code | Meaning |
| --- | --- |
| 0 | All selected objects are right, or the verification is deferred |
| 1 | The run failed, or some objects could not be read |
| 2 | An argument is wrong |
| 20 | At least one object is corrupt, whatever else happened |

## Read a part of each object

With `--range-size`, each read requests that many bytes of an object, and not
all of it. The options and rules are those of the
[v5 guide](../cli/docs/PARTIAL_READS.md).

```sh
spt run read -b bench -e https://store.example --items-file items.csv -d 1m -t 16 --range-size 64KiB --range-align 4KiB
spt run read -b bench -e https://store.example --items-file items.csv -n 1000 --range-size 1MiB --range-offset 0
```

- Without `--range-offset`, each read draws its own offset. All multiples of
  `--range-align` that leave room for the range are equally likely. An object
  that is smaller than the range fails without a request. Such failures are at
  least a millisecond apart, so a list of them does not end at once.
- With `--range-offset`, all reads request the same range, whatever size the
  item list states. The offset has to be a multiple of `--range-align`.
- Only a 206 reply with one `Content-Range`, which names the requested bytes,
  and with exactly these bytes counts as a success. A reply with the whole
  object is a failure. SPT closes the connection after a wrong reply.
- A time limit or a count larger than the list reads the objects again, each
  time with a new offset. An object whose read failed is not read again. The
  load ends when none is left.
- Only the read phase uses ranges, not the seeds or the cleanup. Ranges need
  the default S3 driver without `--use-rdma`. `--interfaces` and
  [workers](#run-a-distributed-step) apply as in other reads.

In a script or on the engine command, the settings are `load.op.read.range.size`,
`offset` and `align`, also for loads of a pipeline or a weighted step. With
`load.op.retry`, a read sends up to
`load.op.retryLimit` further requests for the same range after the
[same failures](#try-operations-again) as other loads. The
rate limit counts requests, and a retry waits for its turn too.

`range.read.csv` in the step directory has the columns of v5 and a row for each
such load of each worker. It has the settings, the outcome of the reads, the
number of requests and the reasons for failures. The path evidence of
`--interfaces` counts requests, so its failures can be more than those of the
step.

These points differ from v5:

- `worker_id` is the number of the worker, as in `operation.lifecycle.csv`.
- `selected` counts only reads that a lane has taken. v5 also counts objects
  that it has queued to read them again, and reports them as unattempted.
- A read that waits for its next request keeps its lane, for up to a second.
- Headers after the body of a chunked reply are ignored.

## Update objects and verify their data

Steps of scripts, and of `spt engine`, change a part of each object, read only some parts of
it, and compare what they read with what the object should have:

```javascript
CreateLoad.config({
    "load": {"op": {"limit": {"count": 1000}}},
    "item": {"data": {"size": "1MB"}, "output": {"path": "/my-bucket", "file": "new.csv"}}
}).run();
UpdateLoad.config({
    "item": {"data": {"ranges": {"random": 4}}, "input": {"file": "new.csv"}, "output": {"file": "changed.csv"}}
}).run();
ReadLoad.config({
    "item": {"data": {"verify": true}, "input": {"file": "changed.csv"}}
}).run();
```

| Setting | Effect |
|---|---|
| `load.op.type=update` | Replace data of each object with a PUT that has a `Range` header. Without ranges, that is the whole object. |
| `item.data.ranges.random=N` | Work on N cells of each object, which chance chooses. Its cells have 1, 2, 4, … bytes, one after the other, and the last one ends with the object. |
| `item.data.ranges.fixed` | Work on these ranges, a list of texts: `0-99` for 100 bytes, `5000-` from byte 5000 on, `-100` for the last 100 bytes, `-100-` to append 100 bytes, with UPDATE only. Numbers can have units, such as `4KB`. They win over `random`. |
| `item.data.verify=true` | A READ has failed if its data is not what the object should have. `errors.log` names the first wrong byte. |
| `load.op.recycle.content.update=true` | With `load.op.recycle.mode=true`, a CREATE or an UPDATE of whole objects gives an object new content each time that it comes again. |
| `item.data.input.file` | Take the data of objects from this file. Each worker needs one with the same content at the same place. |

`UpdateRandomRangeLoad`, `ReadRandomRangeLoad`, `ReadVerifyLoad` and `ReadVerifyRandomRangeLoad`
set the ranges and the comparison themselves, with one cell.

**Use an UPDATE of a part only with services that support `Range` in a PUT. Amazon S3 ignores
it, and replaces the whole object by the part.** The fs driver works too.

As in v5, a random UPDATE gives its cells the next layer of data. The item list has the layer of
each object, and which of its cells have the next one already. So a later step has to use the
list that the last UPDATE has written. Reads with an older one fail. Use the same
`item.data.input` settings in all these steps.

- The ranges of an operation make one request. A READ needs an answer with exactly those
  ranges, in any order, with status 206. A server may join ranges, and only the bytes of the
  ranges themselves count. An operation fails without a request if the object does not
  have the bytes, if two ranges have a byte in common, or if the object has fewer than N cells.
- The list for a step that changes data can have each object only once. Otherwise the step
  does not start, as nobody could say what the object has in the end. While it looks for that,
  SPT needs 16 to 32 bytes of memory for each object. It cannot tell if a file is reached through a
  link or through `..`, or by a name that differs only in upper and lower case, which some
  file systems take for the same. Nor does it compare the lists of different loads, so the loads of a weighted step, and
  steps that run at the same time, must not change the same objects. Otherwise their lists
  can say something else than the objects have.
- All loads of a pipeline that changes data have to work on the same objects, as SPT knows
  one content for each. So they use one kind of storage, files, S3 or the mock, except a
  load with `load.op.type=noop`.
- If SPT makes the names of the objects that a step changes, each has to be a new one. So the
  step does not start if serial names repeat within its `load.op.limit.count`, or within the
  first 2^48 of each worker if it has no such limit. Of random names, SPT only compares the
  first million. This is not about a CREATE alone. Its objects have the data that belongs to
  their names, so one that is written twice is the same as before, and its list has it twice. Only
  with a [prefix that changes](#names-that-change) can the second one have other data.
- If a step that changes objects has an `item.naming.prefix` that [can change](#names-that-change), the prefix has to
  end with a character that no number has, such as `-`. Otherwise nobody could tell `1` after `11` from
  `11` after `1`.
- An UPDATE changes the current version of an object, also if the list names another one. So
  use the list of the last UPDATE with versioning as well.
- Repeated updates of an object wait for each other, as in v5. So no more of them go on at the
  same time than there are objects.
- A file has to end where its list says. An UPDATE of a whole file cuts off what it has beyond
  that, and a READ with `item.data.verify` of the whole file, or of a range up to its end such as `5000-` or
  `-100`, fails. Reads of other ranges do not look at the end.
- Mixed steps, metadata integrity mode, tags and `load.op.read.range` do not go with ranges,
  updates or `item.data.verify`. Neither does an integrity manifest with updates and
  `item.data.verify`, as it does not say what the objects have.
- The `s3-aws` driver only updates whole objects. With `s3-rdma`, reads of ranges and all
  updates use HTTP. Both refuse `item.data.verify`.
- `load.op.recycle.content.update` needs a step with a single load and whole objects. A CREATE
  also needs `item.data.ranges.threshold=0`, which an UPDATE ignores.
- `item.data.verify` has no effect with `item.data.dedupable=false` or the mock, and
  `messages.log` says so.

These points differ from v5:

- New data always fits the state of the object. In v5, fixed ranges after a random UPDATE write data of the
  first layer, which a later READ finds wrong.
- An UPDATE with a fixed range past the end makes the object larger in its list too. One that
  begins behind the end fails.
- An object in a list keeps its marked cells only as long as they differ from the rest. In v5,
  a CREATE or an UPDATE of a whole object can list them for content that does not have them.
- A checksum is the one of the data in the request. v5 sends that of the whole object with a part.
- The `s3-aws` and `s3-rdma` drivers of v5 ignore ranges or the comparison without a word.
- READ with any 2xx status counts as a success in v5, also if the answer is the whole object.
- READ of several ranges can also compare its data, and counts only the bytes of the ranges.
  v5 takes the lines between them in the answer for data, so each comparison fails.

## Find objects, copy them and name them

Steps of scripts, and of `spt engine`, do not need an item list for objects that are there:

```javascript
ReadLoad.config({
    "item": {"input": {"path": "/my-bucket"}, "naming": {"prefix": "logs/"}}
}).run();
CreateLoad.config({
    "item": {"input": {"path": "/my-bucket"}, "naming": {"prefix": "logs/"},
             "output": {"path": "/other-bucket/copies", "file": "copies.csv"}}
}).run();
```

The first step reads all objects of the bucket `my-bucket` whose keys start with `logs/`. The
second one copies them, so that `logs/a` becomes `copies/my-bucket/logs/a` in `other-bucket`.

### Objects that are there

`item.input.path` without `item.input.file` names a bucket, or a directory with the
[fs driver](#create-read-and-delete-files). As in v5, SPT lists it once before the step
starts, and chooses the names that start with `item.naming.prefix`.

- READ, UPDATE, STAT, DELETE and NOOP work on these objects, and so do the first load of a
  pipeline, the loads of a weighted step, and the objects that a mixed step reads. With [workers](#run-a-distributed-step), the
  controller lists them and deals them out.
- The listing ends at `load.op.limit.count` objects. Steps that repeat them only repeat these. Mixed
  steps and [`load.op.randomItems`](#change-the-order-or-the-list) use all there are.
- As in v5, the name of an object of SPT says where its data begins, if `item.naming.radix` is the
  one of the step that made it. So `item.data.verify=true` works, but not after an UPDATE of
  some of its data, or with other names. Without the comparison, the data of other names begins at 0 in the output list,
  and `errors.log` has a warning.
- In a directory, only the files themselves count, without those further below. Links to files do as well.

Differences from v5:

- A step that finds nothing fails, as does one that cannot list the place. v5 ends without an operation.
- SPT asks up to three times for a page if the service is busy or has no answer.
- The name of a bucket can come without a slash at its start, where v5 finds nothing. That
  of a directory has to be a whole path.
- Names with a comma or a line break are refused, because no item list can have them. With
  `storage.object.versioning=true`, so are keys that look as if they had a version.
- SPT refuses a path below a bucket, such as `/my-bucket/logs`, and says what to write
  instead, because S3 can only list whole buckets. The mock has nothing to list.

### Copies

A CREATE step with `item.input.path` has the service copy these objects, or those in
`item.input.file`, with one request for each and without moving their data. Each copy gets
the whole path of its source below `item.output.path`, as in v5. The metrics count the sizes of the sources.

- The path of the copies cannot be the bucket of the sources, or a directory that has the
  sources below it. If only some sources can be their own copies, there is a warning, and
  these fail without a request. An older version can replace the latest one.
- SPT refuses an item list if the copy of one object would replace another one that the step
  copies too, as in a copy of `a` and `sub/a` to the directory `sub`. It also refuses different sources whose copies
  would have the same name, such as two versions of one object, also with `storage.object.versioning=true`, as
  the bucket may not keep both. These rules are for the whole list, even if
  a limit ends the step before. v5 copies what is there when it is the turn of an object.
- Sources of a step with `storage.object.versioning=true` are the listed versions, or the
  current ones. If a manifest in `item.input.file` names versions, each step copies these,
  as its sizes are theirs.
- The fs driver copies the data itself. It never copies a file onto itself, and a source
  that is shorter than its list says is a failure. SPT compares the paths of different files as they
  are written, so it does not see that links or `..` lead to the same one. Manifests with versions are refused.
- SPT refuses copies with `storage.checksum.enabled`, tags, `storage.integrity.mode=metadata`,
  several target buckets or `load.op.recycle.content.update`, and with
  `item.data.ranges.threshold` if an object reaches it. v5 has no copies in parts either.
- As in v5, an answer with status 200 and an error document is a failure. With `load.op.retry`, the copy is
  only tried again if the document says that the service was busy or had a problem of its own.
- With `s3-rdma`, copies go over HTTP, as they have no data.

### Names that change

`item.output.path` and `item.naming.prefix` can have the
[expressions](#headers-and-arguments-that-change) `${...}` and `#{...}`, which give each new
object a directory or a start of its name of its own:

```javascript
CreateLoad.config({
    "load": {"op": {"limit": {"count": 1000}}},
    "item": {"output": {"path": "/my-bucket/${path:random(16, 2)}"}, "naming": {"prefix": "${this.last() + 1}%{0}-"}}
}).run();
```

- Each of them needs a value when the step starts, [as in a header](#headers-and-arguments-that-change).
- An expression `%{...}` that does not follow one of these has a single value for all objects, as
  in `/%{env:get('S3_BUCKET')}/${path:random(16, 2)}`. So it can be a bucket.
- The bucket cannot change. Neither can names of steps with several target buckets, of mixed steps, or of
  objects from a listing or an item list. SPT refuses those before the step.
- Each load and each worker has values of its own. A name with a comma ends the step if there
  is an `item.output.file`.
- In a pipeline, SPT remembers the names until the last load has had them.
- End a prefix with a constant, such as the `-` above. After an expression, two objects can get the same name
  from different values and numbers. The later one replaces the other, a list has both, and a verified
  read of that list fails for one of them. A step that changes its objects refuses such a prefix.
- Operations run at the same time, so which object gets which value can differ between two runs.
- v5 takes the first 256 values of a prefix before it names an object, so a number there begins
  with 257.

## Run a mixed workload

`mixed` issues GET, STAT, PUT and DELETE requests at the same time. It first
seeds the objects to read, then mixes for the given time.

```sh
spt run mixed -b bench -e https://store.example -t 16 -d 2m --seed-objects 5000 --cleanup
spt run mixed -b bench -e https://store.example -t 16 -d 2m --read-items-file items.csv \
  --get-distrib 70 --put-distrib 30 --stat-distrib 0 --delete-distrib 0
```

- The four percentages are `--get-distrib` (45), `--stat-distrib` (30),
  `--put-distrib` (15) and `--delete-distrib` (10). They have to sum to 100,
  with at least two above zero. The step repeats a shuffled schedule of 1000
  operations, so every 1000 of them have these shares.
- GET and STAT pick any seeded object, or any of `--read-items-file`.
- While a phase creates the objects to read, for `mixed` or `read`, an engine
  override of `item.input.file` is refused, since that phase would write over
  the objects of the list.
- DELETE removes the objects of `--delete-items-file`, then the ones that PUT
  has created, the oldest first. While there is nothing to delete, another
  operation takes its turn. That is why DELETE may have a higher percentage
  than PUT only with such a file.
- PUT and DELETE never touch what GET and STAT read, as long as no object is in
  both files. With such a file, and with `item.input.path` in a script, the names
  of new objects have a random part after `item.naming.prefix`, and with `--delete-items-file` the names of seeded
  objects have the time of the run, so they never replace those of an earlier
  step.
- `put-remaining.csv` in the step directory lists every object that the step
  created, as in v5. This includes those that it deleted again.
- `--cleanup` deletes the seeded and the created objects. It cannot be
  combined with the two file options.
- `metrics.csv`, `metrics.total.csv`, `metrics.steady.total.csv` and
  `result.xml` have an entry per operation, and so has the REST output.
  `completion_percent` counts one operation against the limit of the step,
  `overall_completion_percent` counts all of them.
- A step stops after its time, or in a script after `load.op.limit.count`
  operations of any kind. It ignores `load.op.limit.rate`, with a warning.
- With [workers](#run-a-distributed-step), each one mixes its own share of the
  objects, so every worker needs at least one to read. `--interfaces` and
  [`--use-rdma`](#run-s3-over-rdma) apply as in a write or read. STAT and DELETE always use HTTP.

In a script, `MixedLoad` takes the weights as `load.op.weights.get`, `put`,
`delete` and `stat`. They are relative and need no sum. A weight that is not
named keeps its default, so set the ones that you do not want to zero. The step
is one load. As in v5, only the last `append()` counts, and the ID and the time
limit come from `config()`.

## Measure deletes

`delete` measures how fast a service deletes objects. The list of them is
complete before the first request. **Deleted objects cannot be restored, so
check what you select.**

```sh
spt run delete -b bench -e https://store.example -n 100000 -t 32 --verify
spt run delete -b bench -e https://store.example -d 1m --seed-objects 500000 -t 32 --cleanup
spt run delete -e https://store.example --items-file results/RUN/written.csv --validate-inventory
spt run delete -b bench -e https://store.example --delete-existing --prefix old/run-7/
```

The rules and files are those of the [v5 guide](../cli/docs/S3_DELETE.md).

- By default, the run creates its own objects and deletes only these. Their names
  start with `spt-delete-<run ID>/`, after `--prefix` if you give one. There are
  `--object-count` of them (2500), or `--seed-objects` with `--duration`. Each has
  1 KiB unless you set `--object-size`. A run with `--duration` fails if it has
  deleted all objects before its time is over.
- `--items-file` takes a manifest, which can name versions, or the `items.csv`
  of `write --save-items`, of which the latest versions are deleted. SPT checks,
  sorts and copies the list before the first request, so it can also be a pipe.
  Repeated rows count once. All objects have to be in `--bucket` or `S3_BUCKET`.
  Use `--bucket ''` if the list should decide. Objects in several buckets need
  `--delete-batch-size 1`.
- `--delete-existing` **deletes objects that SPT has not created**. It lists all
  objects that start with `--prefix` now. To select a whole bucket, use both
  `--prefix=''` and `--allow-empty-prefix`. If the listing is not complete,
  nothing is deleted.
- With `--items-file` and `--delete-existing`, `--object-count` keeps only the
  first objects in the order of their names.
- A request deletes up to `--delete-batch-size` objects (100) of one bucket. SPT
  uses DeleteObject for a single object and DeleteObjects for more.
  `metrics.total.csv` and the live view count requests, and a request in which an
  object failed is a failed one.
- A service accepts a delete of an object that does not exist. So an accepted
  delete does not prove anything about the object. `--verify` looks for all objects
  again after the measurement, and the run fails if an accepted one is still there
  after `--verification-timeout` (30s). `--validate-inventory` does the same before
  the first delete, and turns on `--verify` too. Objects that could not be deleted
  are looked for until that time is over.
- The step stops and fails when more than `--max-failed-objects` (100000) objects
  have failed, or more than `--max-failure-percent`. A positive percentage applies
  after `--failure-budget-grace` (30s), and at the end. A step that the budget has
  stopped has failed, even if its last requests succeed and the percentage is lower
  then. Within that budget, failed objects do not change the exit code. An answer
  that does not name exactly the requested objects, or is about another version of
  one, stops the step whatever the budget is.
- `--cleanup` deletes what is left of the run's own objects, for example after a
  time limit. Its errors are warnings and do not change the exit code, even if a
  worker is lost. Only if you stop it does the run exit with 1. A cancelled run has
  no cleanup, and neither has one whose delete left no list of its own.
- With [workers](#run-a-distributed-step), each one gets its share of the list and
  forms its own requests. The controller applies the budget to their sum.
  `--interfaces` and [`--use-rdma`](#run-s3-over-rdma) apply to all phases, but
  deletes always use HTTP, and [listings and checks](#bind-a-local-s3-workload)
  the kernel route.

The directory of the delete step has these files. With workers, the files of each
one are beside them as `*.node-NNN.csv`.

| File | Content |
| --- | --- |
| `verify-input.csv` | The selected objects |
| `delete.metrics.total.csv` | All counts of requests, objects and batches |
| `delete.requests.csv` | One row per request with its outcome and times |
| `delete.objects.csv` | One row per object with its request, outcome and error |
| `delete.verification.csv` | What was found of each object before and after |
| `items.csv` | The objects that may be left, for `--items-file` |
| `delete.complete.json` | The digests of these files. Without it they are not evidence |

The exit code is 0 for a complete run, or one within its failure budget, 1 for any
other and 2 for a wrong argument.

In a script, this is a `DeleteLoad` with `load.op.delete.standalone=true`, the
settings `load.op.delete` and `load.op.failureBudget`, and a manifest as in
[object integrity](#verify-object-integrity). Any other DELETE step deletes one
object per request, without this evidence. Such a step and every other one that
reads `item.input.file` also takes a manifest. Then only a DELETE names the versions.

These points differ from v5:

- A step that is over its budget, or got a wrong answer, sends no further request
  and ends. v5.17.4 never ends such a step if it goes over its budget without a
  time limit.
- v5 waits at most 100 ms for the first counters of each worker, so a slow worker
  ends the run before its first request.
- An empty `--items-file` is an error. v5 then creates and deletes own objects.
- `--items-file` works on every platform.
- The time of the step ends with its last request, and not with the verification.
  `operation.lifecycle.csv` exists for these steps too.
- Workers verify their own objects as soon as their deletes are over.
- With workers, the controller adds up what they had done at the same moments, ten
  times a second. It tells these from the time that their answers take, so it can
  miss a percentage that is over its limit for less than about 50 ms plus half the
  time of a worker's fastest answer. The percentage at the end always counts.

## Measure listings

```sh
./target/debug/spt run list -b bucket --prefix logs/2025/ -t 8
```

`list` measures how fast a service lists objects, and changes nothing. It asks for
pages of 1000 names until it has all of them below `--prefix` or in the bucket.
`--object-count` or `--duration` can end it earlier. In a script, `ListLoad` needs
`item.type=path`, the bucket in `item.input.path` and the prefix in `item.naming.prefix`,
which can name the bucket, too, if it starts with a slash, as in `/bucket/logs/`.

- As in v5, each name is a successful operation, so the rates are names per second.
  The latencies are those of the pages. `custody.json` counts the requests, and
  `listed_objects` and `listed_delete_markers` of the names.
- With several lanes, SPT divides the names. It asks which of the characters `/-_.`
  forms the most groups, and lists each group on its own if there are as many as
  lanes. Otherwise it lists the names that begin with each digit and letter.
  `messages.log` says which way it was.
- **Lanes can miss names**, as in v5: those that are in none of the groups, those
  after the first 1000 groups, and those that begin with another character. Only `-t 1`
  lists everything for certain.
- Each lane waits for a page of any group. The pages of a group follow each other, so
  more lanes than groups do not help.
- `--object-count N` stops at the page with which N names are there, and after N pages
  at the latest.
- A page that fails ends the listing of its group and counts as one failure. The
  other groups go on, and their names count.
- With [workers](#run-a-distributed-step), each one lists everything, as in v5, and the
  counts are sums. A limit is shared among them.
- There can only be one bucket, and `--cleanup` is refused.

These settings are for scripts and `--engine-override`:

| Setting below `load.op.list` | Effect |
| --- | --- |
| `max_keys` | Names per page, up to 1000. 0 or less means 1000. |
| `include_versions=true` | List all versions and delete markers. Each is a name. |
| `delimiter` | Ask the service to leave out the names with this text after the prefix. The groups that it returns instead do not count. |
| `sharding.mode` | `none` uses one lane, `static` divides the names even for one lane, and `auto` only for several. |
| `sharding.delimiters` | The characters to look for instead of `/-_.`. |
| `sharding.charset`, `sharding.radix` | The first characters to list if there are not enough groups, and how many of them. |
| `sharding.summary=true` | Add the number of groups to `messages.log`. |

While the step runs, `list_shards` in the JSON metrics describes the pages and names of
each group, but not for a step with workers, which each have groups of their own. A
warning in `messages.log` names a group that had no page for 30 seconds.

These points differ from v5:

- An answer that is no listing is a failure, and so is a page that leads back to an
  earlier one. v5 counts the first as a success without names.
- v5 sends more requests after it has reached `--object-count`.
- Engine overrides of these settings work for `spt run list`. Its script replaces
  them in v5.
- `load.op.list.sharding.split` has no effect. It has none in v5 either, although v5
  describes it.
- `item.input.file` and `item.output.file` are refused, as v5 does not use them.

## Say what happens after failures and at the end

Loads in scripts and on the engine command have v5's settings for this. They
apply to each load of a pipeline or a weighted step on its own.

### Try operations again

```sh
spt engine --storage-driver-type=s3 --load-op-type=read --item-input-file=items.csv \
  --load-op-retry=true --load-op-retryLimit=5
```

With `load.op.retry`, an operation that has failed is tried again, up to
`load.op.retryLimit` times (10 if nothing else is set). This needs a failure that can pass:

- a lost or refused connection, or a request that took too long
- an answer with a status of 500 or more, except 507 (no space left), or with 413 or 414
- an RDMA transfer that the service declined or that took too long
- with files, everything but a file that is missing, closed to SPT, full or no file

All attempts of an operation use the same object in the same version, and an UPDATE sends the
same ranges with the same data. Each waits for a random time first, up to 0.2 seconds before the second
attempt and up to one second later on, and for its turn if the load has a rate limit. The metrics
count an operation once, when it succeeds or has failed for the last time, and its
latency and duration are those of the last attempt (the duration of a
[ranged read](#read-a-part-of-each-object) begins with the first one). `messages.log` says how many
attempts failed that another one followed, and why the first did. `errors.log` only has the
operations that failed in the end. An operation that still waits when the step stops, or when the
load has no object left that it could repeat, has failed. An attempt that seems to have failed can
have had its effect, so a bucket with versions can get several versions of an object.

These settings are refused for mixed steps and for standalone deletes, as in v5, and for LIST,
S3 tables and objects that SPT sends [in parts](#store-and-read-objects-in-parts). Requests
for parts are repeated up to three times anyway. With `SPT_S3_DRIVER=aws`, the SDK makes up
to three attempts for each of those that SPT counts.

### Stop after too many failures

- `load.op.limit.fail.count` ends a load once more operations than that have failed.
- `load.op.limit.fail.rate=true` ends it once more operations fail than succeed. Like
  v5, SPT compares the rates of the last seconds, not the sums.

`messages.log` says which of them ended the load, and `custody.json` has `FailureLimit` as
its `stop`. The run does not fail if the load had any success. With workers each one looks at its own
operations. A mixed step is judged by all of its operations, where v5 only looks at its
first type. Standalone deletes have a [failure budget](#measure-deletes) instead.

### Leave the last operations

At its end a load waits for the operations under way, `load.op.wait.limit` seconds at most.
With `load.op.wait.finish=false` it does not. Those that a time or size limit cuts off
are `unresolved` in `custody.json`, do not count in the metrics, and are no failure of the
step. A load that ends because it has no more objects, or has reached its count, still waits for all.
Metadata mode and standalone deletes refuse this setting, because they have to know what became
of each object. The storage can still carry out what was left. So a list of the step, such as
`put-remaining.csv` of a mixed step, can lack objects that were created, and `messages.log` warns
about that after a mixed step.

### Change the order or the list

- `load.op.shuffle` mixes the objects within each `load.batch.size` of them, for any
  load that has a list or makes new names. `spt run read --shuffle` does this for reads.
  A mixed step has an order of its own, and `messages.log` says that this changes nothing there.
- `load.op.randomItems=true` lets each READ take any object of the list, whatever the others have
  taken. `spt run read --random-objects` does this. An object can come several times or never, and
  one that has failed stays among them, so its failures add up until `load.op.limit.fail.count` or another
  limit ends the load. With workers each one takes objects from its own share, and needs at
  least one. The list in `item.output.file` has a row for every successful operation. The setting is refused with
  `load.op.recycle.mode`, `load.op.shuffle`, metadata mode and a manifest that names versions
  (unless `storage.object.versioning=true`), and for the loads of a pipeline of several. In a mixed step
  it changes nothing, as its reads always do this.
- A load that repeats its objects lists each of them once in `item.output.file`. With
  `load.op.output.duplicates=true` it has a row for every successful operation. Loads that change data
  and metadata mode refuse this, as nobody could use such a list afterwards, and so does a load
  of a pipeline that hands on the objects it repeats.

These points differ from v5:

- In a step with a time limit, v5 never tries a failed CREATE again, and nearly all of its failures
  are missing in the metrics.
- A load keeps its place among `storage.driver.limit.concurrency` while it waits for the
  next attempt.
- `operation.lifecycle.csv` counts operations, not attempts, and there is one line about all
  failed attempts instead of one for each.
- `output.metrics.threshold` is refused. In v5 its files have the operations since the
  start of the step, not those since the threshold was reached. `metrics.steady.total.csv`
  has the metrics of the steady part of a step.
- `storage.driver.limit.concurrency=0`, which means no limit in v5, is refused. Set the number of
  operations that the storage should get at a time.

## Write down every request

`output.metrics.trace.persist=true` lets a step write a row for each of its requests to
`op.trace.csv` in its directory, for every kind of load:

```sh
spt run read -b bench -e http://store.example:9000 -n 1000 \
  --engine-override output.metrics.trace.persist=true
```

The file is for looking into the requests of short runs. It grows by about 100 bytes for each
of them, and all lanes of a step write to the same one, which costs throughput. As in v5, it has no line with
the names of its columns:

| Column | Meaning |
| ------ | ------- |
| Endpoint | Host and port that the request went to. Empty for operations without requests of their own, files, and `s3-aws`, whose SDK chooses it |
| Path | `/bucket/key`, up to its first comma. With `storage.object.versioning=true`, the version follows after a `~`. For a page of a listing, its prefix |
| Operation | `CREATE`, `READ`, `UPDATE`, `STAT`, `DELETE`, `LIST` or `NOOP` |
| Status | `SUCC`, or a kind of failure |
| Start | Microseconds since 1970 |
| Duration | Microseconds until the end of the answer |
| Latency | Microseconds from the end of the request until the answer began |
| Data latency | Microseconds from the end of the request until the data of a READ began |
| Size | Bytes of the object that were sent, copied or received. A failed write counts all of them if it was sent, but not with `s3-aws`, and a failed read none |

| Status | After |
| ------ | ----- |
| `FAIL_IO` | A connection or an answer that broke off, or nothing at all before the time limit. Also everything that fails with `s3-tables` |
| `FAIL_TIMEOUT` | HTTP 504 |
| `RESP_FAIL_AUTH` | HTTP 401 and 403 |
| `RESP_FAIL_NOT_FOUND` | HTTP 404, or an answer without the upload ID or the ETag that it needs |
| `RESP_FAIL_SPACE` | HTTP 507 |
| `RESP_FAIL_SVC` | Other HTTP statuses from 500, 413 and 414, or an error document that says to try again |
| `RESP_FAIL_CLIENT` | Other HTTP statuses, or an answer about something else than the request |
| `RESP_FAIL_CORRUPT` | Data that is not that of the object |
| `FAIL_UNKNOWN` | A request that an [expression](#headers-and-arguments-that-change) made impossible |

A failed request without a start was never sent. With `s3-aws`, 413 and 414 are `RESP_FAIL_CLIENT` and 504 is
`RESP_FAIL_SVC`, as in v5.

- Each attempt of an operation has a row, and so have the start, the parts and the end of an
  [upload](#store-and-read-objects-in-parts). A READ in parts has a row for each of them, and one without an endpoint for the object.
- Requests that prepare a step, look for its objects or check them have none. Operations that the end of the step cut off
  have none either. As in v5, neither has a step that only makes objects for others, `PreconditionLoad` in scripts.
- The rows are in no strict order. Sort them by their start if you need one.
- A step that could not write all of its rows, for example because the disk is full, fails and says so.
- With [workers](#run-a-distributed-step), `op.trace.csv` has the rows of all, one worker after the other, and `op.trace.node-NNN.csv` those of one. The same goes for `timing.metrics.log`.
  Each file of a worker can have 64 GiB, and all of them have 30 minutes to get to the controller after the step.
- With `s3-aws`, a request has one row, however often the SDK has tried it. As in v5, its latency lasts
  until all headers of the answer are there, and one without a connection has the time that the SDK spent on trying.
- With `s3-tables`, a row is one operation without a path, such as a file with its commit.
- [Standalone DELETE](#measure-deletes) steps refuse the setting, as in v5. Their `delete.requests.csv` has each request.
- No item list can have one of these names in the directory of a step, whether the step writes the file or not. New files of the
  `fs` driver cannot go below the directory of the results, whether `item.output.path` or the prefix of their names leads there. Do not
  use item lists, expressions or links among the files of the driver that lead there either.

With `output.metrics.timing.persist=true`, `timing.metrics.log` in the step directory has a line for each
operation that succeeded: its latency and its duration in microseconds, with a space between them. Unlike with the trace,
so has a step that only makes objects for others. Standalone DELETE steps ignore the setting and say so.

Differences from v5:

- v5 writes two rows for each object that it reads in parts. One of them has only the time until its parts were known.
- The row for the abort of an upload says what came of the abort. v5 repeats the failure before it there, and leaves the
  row out if the target did not complete the upload.
- The size of a failed READ is 0. v5 counts the bytes of the error document.
- v5 writes the times of `output.metrics.timing.persist` to `/tmp/spt/timingMetrics_ID` on each host.

## Run several loads in one step

In a script, `PipelineLoad` and `WeightedLoad` run up to 64 loads at the same
time. Each `append()` adds a load. Its settings lie over those of `config()`,
and it has an operation, limits and a concurrency of its own. The time limit
is that of `config()` and ends all of them.

```js
PipelineLoad.config({item: {output: {path: "/bench"}}})
    .append({load: {op: {type: "create", limit: {count: 10000}}}})
    .append({load: {op: {type: "read"}}})
    .append({load: {op: {type: "delete"}}})
    .run();

WeightedLoad.config({item: {output: {path: "/bench"}}, load: {step: {limit: {time: "5m"}}}})
    .append({load: {op: {type: "create", weight: 20}}})
    .append({load: {op: {type: "read", weight: 80, recycle: {mode: true}}}, item: {input: {file: "items.csv"}}})
    .run();
```

In a **pipeline**, each load works on the objects that the one before it has
finished successfully.

- Only the first load can create objects or read an item list. Only the last
  one writes `item.output.file`.
- `item.output.delay` of a load holds back each of its objects for that time.
  It has no effect on a load that hands nothing on, and `messages.log` says so.
  At most `item.output.queue.limit` objects wait for the next load. Then the
  load waits too.
- A load with `load.op.recycle.mode` takes its objects again when it has had all
  of them, but none on which an operation failed. It hands them on only when it
  reaches a limit of its own, so a step that stops earlier does not work on
  them any more.
- A load that reaches a limit of its own also stops the loads before it. Those
  after it still work on what it has finished. So a load without a limit can
  come before one with `load.op.limit.count`.
- The loads have the ID of the step, whatever their own settings say.

In a **weighted** step, `load.op.weight` is the share of the operations that a
load can start.

- If the weights add up to less than 100, they are scaled, and `messages.log`
  says to what. A load with a weight of zero or less never runs.
- A load that has done its work leaves, and the others share the operations.
  One that reaches `load.op.limit.fail.count` ends the step. With workers, each
  one has its share of that limit, and ends only its own part of the step.
- `storage.driver.limit.queue.input` is how far a load can be behind its share
  before the others wait for it.
- A load with an ID of its own in `load.step.id` has its metrics and settings
  in the directory with that ID. The ID of the last load names the step.
- New objects have a random part in their names, so no load replaces those of
  another one.

The metrics files and `result.xml` have a row for each load, in their order,
and so has the REST output. `operation.lifecycle.csv` has the sums and
`custody.json` also the numbers of each load. With
[workers](#run-a-distributed-step), each one runs all loads with its share of
the objects, and hands them on by itself. So all loads need the same workers.
If a later load repeats its objects without a time limit, the list of the first
one needs an object for each worker.
`--interfaces` and [`--use-rdma`](#run-s3-over-rdma) settings apply to each
load. The loads that move payloads over RDMA get equal parts of the memory for
buffers. `storage.integrity.mode=metadata` is unavailable in these steps.

`spt run mock -n 1000 --cleanup` is a pipeline that creates and deletes objects.

These points differ from v5:

- When a step stops, no load starts another operation while the others finish
  theirs.
- A load of a pipeline that reaches its own limit stops those before it, and a
  weighted load that reaches its failure limit ends the step. In v5 the others
  go on.
- A weighted load that can repeat its objects but has none left ends.
- Each row shows the concurrency of its own load.
- `messages.log` says how many objects each load of a pipeline got.
- A step with a load ID whose directory already exists is refused, and so is an
  `item.output.file` with the place and the name of a result file of any step.

## Run steps at the same time

In a script, `start()` begins a step and goes on. The step then runs until it has
done its work, reaches a limit or is stopped:

```js
const { SECONDS } = java.util.concurrent.TimeUnit;

const writer = CreateLoad.config({load: {op: {limit: {count: 100000}}}}).start();
const reader = ReadLoad.config({item: {input: {file: "items.csv"}}, load: {op: {recycle: {mode: true}}}}).start();
if (!writer.await(300, SECONDS)) print("the writer was too slow");
reader.stop();
```

- `start()` returns once the first operations can begin, or fails with the reason
  why they cannot.
- `await()` waits for the end of the step. `await(n, unit)` does so for that time at
  most, then stops the step, and says whether it ended by itself. Both fail if the step
  has failed.
- `stop()` and `close()` stop the step and wait until the operations under way are done,
  for `load.op.wait.limit` seconds at most. That is no failure of the step.
- `run()` is `start()` and `await()` in one.
- A step without a count, size or time limit that creates new objects, or repeats those
  of a list, runs until `stop()`, Ctrl-C or `--auto-terminate-seconds` ends it, or until
  an operation has failed on each object of the list.
- `load.step.limit.time` counts from the start of the step and ends it whether or
  not the script waits for it.
- When the script ends, SPT stops the steps that still run and warns about each.
  If the script or a step that it waits for fails, the others stop too, and the run fails.
  `--auto-terminate-seconds` stops all of them too, and then the
  [usual rules](#read-the-results-of-a-run) decide whether the run has failed.
- Every step object runs once. Use `config()` again for another one.

Each step has its own directory, limits, metrics and connections. The budget for RDMA
buffers counts for each step, but SPT refuses one that finds no memory left beside the
buffers of the others. Up to 64 steps of a script can run at the same time, and four
in a request to `spt node`. They use different processors as long as there are
enough. The metrics of the REST API have rows for all steps that run.
With [workers](#run-a-distributed-step), a step that starts while others run gets worker processes
of its own on the same hosts. They take some seconds to start, and each host without this
executable on its `PATH` gets it once more. So steps that should begin together with workers
are better loads of a [weighted step](#run-several-loads-in-one-step).

These points differ from v5:

- The time limit of a step also counts without an `await()`.
- A step that fails ends the script at its `await()`, `stop()` or `close()`, and
  the run fails at the end of the script even without them.
- A step that is still running when the script ends stops with a warning.
- A step object that was closed refuses to start again. v5 ignored that.

## Choose an endpoint for each request

By default, each lane keeps one connection to one of the `--endpoints`. To spread
the requests of a test over storage nodes, or to use a service that balances its
load by DNS, let SPT choose an address for every request:

```sh
spt run write -b bench -t 16 -d 5m -e http://192.0.2.1:9020,http://192.0.2.2:9020 \
  --endpoint-selection round-robin --endpoint-hostname s3.example.com
spt run write -b bench -t 16 -d 5m -e https://s3.example.com:9021 \
  --endpoint-selection per-request-dns --dns-server 192.0.2.53
```

- `round-robin` takes the IPv4 addresses of `--endpoints` one after the other, and
  reuses idle connections to them. An address that cannot be reached is not
  skipped: its requests fail. `--endpoint-hostname` sets the name for `Host`, the
  signature and TLS.
- `per-request-dns` looks the name up before each request, connects to the first
  IPv4 address of the answer, and uses this connection once. Without
  `--dns-server`, SPT asks the name servers of `/etc/resolv.conf` on each worker.
  `--dns-timeout` (5s) limits one lookup.
- `--endpoint-connect-timeout` (30s) limits each connection attempt of both modes.
- The modes apply to HTTP requests of `write`, `read`, `mixed`, `delete`, `list`,
  `write-verify` and `read-verify`, and to scripts that set
  `storage.net.endpoint`. They cannot be combined with `--interfaces`,
  `--use-rdma` or `--slice-endpoints`.

Every load on every worker takes its own turns, beginning with the first address.
Its `messages.log` has a summary of addresses, connections and lookups at the
end. Latency and duration exclude the lookup and the connection setup. Only a
ranged read that has to send another request includes them, like its pause, in its
duration, which begins with the first request. These modes place load and cost throughput, so do not compare their results with those of
the default mode. The rules are those of the
[v5 guide](../cli/docs/ENDPOINT_SELECTION.md), except for these points:

- Checks of the bucket and of a delete's objects and listings go through the same
  selection, but the summary counts only the requests of the load.
- A complete answer with an error status leaves its connection usable.
- Without a selection, a lane stays with its endpoint and moves on to the next one
  only if it cannot connect. `messages.log` warns then.
- TLS certificates are verified.
- `mock` refuses these options.

## Use several buckets

A run can spread the objects that it creates over up to 1000 buckets:

```sh
spt run write -b bench --bucket-count 12 -t 64 -d 5m -e http://192.0.2.1:9020
spt run mixed --buckets bench-eu,bench-us -t 64 -d 5m -e http://192.0.2.1:9020
```

- `--bucket-count` names the buckets after `--bucket`, here `bench-0` to `bench-11`.
  `--buckets`, `--buckets-file` and `S3_BUCKETS` name each of them.
- This works for `write`, `write-verify`, `mixed` and for a `read` or `delete` that
  creates its own objects. Such a `delete` needs `--delete-batch-size 1`. Scripts use
  `storage.targetBucket.count` or `storage.targetBucket.names`.
- The name of a new object decides which bucket it goes to. Later phases find each
  object in the bucket that its list names.
- Before a step sends its first object request, it looks at every bucket that it
  needs. The phase that creates the objects also creates missing buckets, unless you
  set `--provision-target-bucket=false`.
- A step with several buckets writes `metrics.bucket.total.csv` and
  `metrics.bucket.steady.total.csv` with the numbers of each bucket for each operation.
  The row `catch-all` has the objects in all other buckets. `--bucket-metrics=false`
  turns this off.

The rules and files are those of the [v5 guide](../cli/docs/TARGET_BUCKETS.md), except
for these points:

- A step looks at the buckets of existing objects first, so it creates none if one of
  those is missing. Each load of a weighted step, and each worker, looks only at the
  buckets that it uses. In a distributed run, the entry node creates the buckets before
  the other workers look at theirs, so a bucket that only another worker misses does not
  prevent that.
- An engine override cannot replace the whole map `storage.targetBucket`.
- `item.output.path` can have a `%{...}` expression after the name of the base
  bucket, but none [that changes](#names-that-change). Only steps that create objects evaluate it. All loads of a step that share
  the path then have a row for each of its buckets.
- A bucket that only `item.naming.prefix` names has to exist. v5 does not look for it.
- The windows of all buckets end with that of the step.
- The bucket metrics of a step can take up to 40% of the memory of the host or of the
  container. There is no Java heap.
- If a worker is lost, the run has no bucket files, as it has no totals.

## Use checksums, tags and versions

```sh
spt run write -b bench --checksum crc32c -n 100000 -o 1MiB -e http://192.0.2.1:9020
```

`--checksum` or `SPT_CHECKSUM` sends a checksum with every object, of the kind `crc32`,
`crc32c`, `sha1`, `sha256` or `crc64-nvme`, so that the service can check what it got.
Computing it takes CPU time on the client. The engine also knows `md5`. Settings of the
engine do the rest. Put them into a script, or behind `--engine-override`:

| Setting | Effect |
|---|---|
| `storage.net.http.headers.NAME` | Send this header with every request. Its value can [change](#headers-and-arguments-that-change). |
| `storage.net.http.uri.args.NAME` | Add `NAME=VALUE` to the requests for whole objects, and to those that look at or create a bucket. Both need percent-encoding where a URL does. As in v5, requests with a query of their own do not have it: for versions, tags, lists and the deletion of many objects. Arguments that only SPT itself sends are refused, as a request with one is about something else than the object: `versionId`, `tagging`, `partNumber`, `uploadId`, `uploads`, `delete`, `versioning` and `versions`. |
| `storage.net.http.read.metadata.only=true` | READ sends HEAD requests, and moves no data. |
| `storage.auth.file` | Lines with a path, a user and a secret, separated by commas. The user of the longest path that has the object signs its requests. Nobody signs those of other objects. |
| `storage.object.versioning=true` | Turn on the versioning of each bucket that the step uses. Operations name the versions that their lists have. Every load of a pipeline needs the same value. |
| `storage.object.tagging.enabled=true` | UPDATE replaces the tags of objects with `storage.object.tagging.tags`, READ requests their tags, and DELETE removes them. The objects stay as they are. |

Scripts replace tags with `UpdateLoad`, and send HEAD requests with `StatLoad`:

```javascript
UpdateLoad.config({
    "item": {"input": {"file": "objects.csv"}},
    "storage": {"object": {"tagging": {"enabled": true, "tags": {"team": "storage"}}}}
}).run();
```

With versioning, the list of a CREATE step names each object as `/bucket/key~VERSION`.
Later steps with versioning use exactly this version, or that of a manifest. Without
versioning, `~VERSION` is a part of the key, and only DELETE, copies, integrity verification and
steps with tags use the versions of a manifest. So do others with the `s3-aws` driver. If an object got no version and its name
has a `~`, the list calls its version `null`, as S3 does. New objects only get the names
of a list. `errors.log` has a warning
for each bucket whose versioning SPT has turned on, or could not turn on.
If it was on already, `messages.log` says so. SPT never turns on what somebody has
suspended, and never turns it off again.

### Headers and arguments that change

Names and values of headers and arguments can have the
[expressions of v5](../engine/core/spt-base/src/main/java/com/dell/spt/base/config/el/README.md),
so that each request gets its own:

| Expression | Evaluated |
|---|---|
| `%{...}` | Once, when SPT reads the setting. In a name, once for each load |
| `${...}` | For each request |
| `#{...}` | When a request needs it, but at most once per millisecond |

`%{...}` directly behind one of the others is its first value, and `this.last()` is the
value before. This step numbers its requests in the header `X-Request`, and sends the
time in `X-Sent`:

```javascript
Load.config({
    "load": {"op": {"limit": {"count": 1000}}},
    "storage": {"net": {"http": {"headers": {
        "X-Request": "${this.last() + 1}%{0}",
        "X-Sent": "#{date:formatNowIso8601()}%{date:formatNowIso8601()}"
    }}}}
}).run();
```

All requests of a load on one host share the values, also those that look at the bucket.
Two headers with the same text share them as well. Each worker evaluates texts with
`${...}` or `#{...}` and the names for itself, and so does each load of a pipeline or a
weighted step, as in v5. The steps of a scenario share the value of a `%{...}` in an option
of the command line. Those in the script have their own. Differences from v5:

- Each `${...}` value goes to exactly one request. In v5, two requests at the same time can
  get the same one.
- An expression needs a value when the step starts. Otherwise the step is refused, while v5
  sends an empty text. Write a first value behind an expression with `this.last()`.
- SPT refuses an expression whose text, or first value, is another one. v5 evaluates some of them again.
  A later value that looks like an expression is only a text.
- If a later evaluation fails, `${...}` is empty, as in v5, and `#{...}` keeps its value.
- A request fails, and is not sent, if an expression gives it a header or argument that
  SPT sets itself, that is there already, or that HTTP does not permit. `errors.log` names
  the reason.
- Comparisons and `?:` are not supported, and `env:get` only knows the
  [names of the settings](crates/spt-config/README.md#expression-environment). In a text
  with `${...}` or `#{...}`, and in the name of a header or argument, each worker gets the
  value from its own environment, as in v5. Set the variable there as well.

### Rules and differences from v5

- SPT refuses headers that it sets itself. Values of tags are fixed.
- Only requests that write an object have its checksum.
- Tagging needs steps of their own with `storage.driver.type=s3`. It does not go with
  CREATE, mixed steps, ranged reads or integrity verification. Without
  tagging, UPDATE [changes the data](#update-objects-and-verify-their-data).
- With versions in a manifest, or in a list of a step with versioning, UPDATE, READ and
  DELETE are about the tags of those versions. v5 takes the version in a list for a part
  of the key, and with a manifest its DELETE removes the version itself.
- A step with tags can write a list of such objects only with versioning, because the
  list would leave their versions out.
- SPT turns on versioning only after it has found all buckets of the step, with workers
  too. If the step then ends early, `errors.log` still says what was changed.
- Ranged reads use the version of a list too. In v5 it is a part of the key there.
- `spt run delete --items-file` needs a manifest to delete certain versions. As in v5, it
  takes `~VERSION` in any other list for a part of the key.
- A version cannot have `~`, `/` or `,`, because lists could not name it. An operation
  fails if the service answers with such a version, with several ones, or with another one
  than that in the request.
- Objects that the first load of a pipeline creates never have the versions of the list
  that gave them their names. If it creates an object again, later loads use the last
  version.
- Version 2 signs the query arguments that name a part of an object or a bucket, as S3
  asks for. v5 signs only the path.
- SPT refuses own headers named `x-amz-meta-spt-integrity-*`.
- Creating an object again adds a version to it. v5 takes its first version for a part
  of the key and creates another object.
- `storage.auth.file` signs reads too. It cannot be combined with workers or with several
  buckets.
- S3 does not use `storage.auth.token`, `storage.namespace` and `storage.object.fsAccess`.
  A step says so and goes on. Send a session token as the header `x-amz-security-token`.

## Store and read objects in parts

```sh
spt run write -b bench -e https://store.example -n 1000 -o 1GiB -t 64 --part-size 64MiB
spt run read -b bench -e https://store.example --seed-objects 100 -d 5m -o 1GiB -t 64 --part-size 64MiB
```

With `--part-size` or `SPT_PART_SIZE`, `write`, `write-verify` and the seeds of `read`
store each larger object with a multipart upload, and the read phase of a `read` with
seeds requests such an object in ranges of that size. The lanes of `--threads` send the
parts, also several of one object at the same time. They finish the objects that they
have started before they start others. Two options set limits:

| Option | Limit |
|---|---|
| `--mpu-concurrent-objects N` | Objects that are under way at the same time. |
| `--mpu-concurrent-parts N` | Parts of one object that are under way at the same time. |

`read-verify` refuses these options, and other runs say that they ignore them. In a
script or on the engine command, the settings are `item.data.ranges.threshold` and
`storage.driver.limit.multipart.objects` and `parts`. They also apply to mixed steps, to
the loads of a pipeline or a weighted step, and to a `read` with `--items-file`.

- As in v5, an object counts as one operation when it is complete, and the bytes of a
  part when it has arrived, even if the object fails later. The distributions of
  durations and latencies have a value for each part and one for each object. For an
  upload, this is the time of the request that completes it. For a read, it is the time
  from the first request to the last answer, with the latency of the first good answer.
- The rate limit counts objects. A limit on the count or the bytes is checked before an
  object starts.
- A failed request for a part is sent again, up to three times for each part. If that
  does not help, the object has failed. SPT aborts its upload as soon as its other parts
  have an answer. `errors.log` has the number of such repetitions.
- The answer to a completion can have the status 200 and an error. Then the object has
  failed. So has one whose completion got no answer, although the service may have put it
  together.
- A read fails if the object does not have the size that the list says, or if two of its
  ranges are of different versions.
- Checksums, [integrity metadata](#verify-object-integrity), headers, tags, versions,
  bucket sets, endpoint selection, `--interfaces` and [workers](#run-a-distributed-step)
  work as with whole objects. Each part has its own checksum, which for `md5` is only the
  header `Content-MD5`. The integrity metadata are about the whole object. [RDMA](#run-s3-over-rdma) moves the parts of uploads that
  reach its threshold. Ranges come over HTTP.
- Integrity verification always reads whole objects. So do steps with
  `storage.integrity.mode=metadata`.
- Ranged reads (`--range-size`) cannot be combined with a part size.
- S3 itself asks for parts of at least 5 MiB, except for the last, and for 10,000 parts
  at most. SPT does not check this, as services differ.

When a step stops, an upload whose parts have all been sent is completed and counts. SPT
aborts the others. They count as `unresolved`, and not as failures. In the same way, a
read whose ranges have all been requested finishes, and others are unresolved.
`custody.json` has these fields for a load with a part size:

| Field | Meaning |
|---|---|
| `requests` | Requests that `succeeded` or `failed`, and the `payloads` among the first ones. |
| `cut` | Unresolved objects that the stop has cut off. Missing if there are none. |
| `reconciled` | Whether the outcome of all other objects is known. Only with `cut`. |

`parts.upload.csv` in the step directory has the columns of v5. It has an `INIT` row for
each upload whose ID is known, the `PART`s with their `COMPLETE`, and `ABORT`. The last
two are there even if they failed, unless SPT could not send them or the step ended before
the answer. A step with integrity metadata also writes `multipart.lifecycle.csv`, with the fate of each upload.
With workers, both files have the rows of all of them, and each worker has its own, such
as `parts.upload.node-001.csv`.

An upload can stay open on the service and take up space there, if its abort fails, if
the drain ends first, or if the answer that started it was lost. `errors.log` has a
warning with the object, and the ID if it is known, for each of the first 100 of them,
and then their number. That of a worker is in its own log, such as `errors.node-001.log`.
In `multipart.lifecycle.csv` they are `failed_orphaned` or `stop_orphaned`. An upload
that the service does not know when SPT aborts it (404) is not open. A lifecycle rule of
the bucket can delete uploads that stay open.

These points differ from v5:

- v5 leaves uploads open at a stop, and counts a read that it cuts off as it does a whole
  one.
- v5 cannot read versioned objects in parts. SPT requests the version in the list if
  versioning is on, and otherwise all ranges of an object have to be of the same version.
- The object limit also applies to reads, and a failed range stops the others of its
  object.
- Every abort has a row, also that after a failed completion.
- v5 logs a warning for each part that it sends again.
- With `md5`, v5 names this algorithm when it starts an upload, although its parts have
  only `Content-MD5`.

## Create, read and delete files

With `storage.driver.type=fs`, the objects of a step are files. There is no command for
that, as in v5. Use a script or the engine's options:

```sh
spt engine --storage-driver-type=fs --load-op-type=create --item-output-path=/mnt/bench \
  --item-data-size=1MB --load-op-limit-count=10000 --storage-driver-limit-concurrency=64 \
  --item-output-file=/tmp/files.csv
spt engine --storage-driver-type=fs --load-op-type=read --item-input-file=/tmp/files.csv \
  --storage-driver-limit-concurrency=64
```

- CREATE writes files below `item.output.path`, and directories that are missing. It
  replaces a file that is there. DELETE removes files, but no directories.
- READ, UPDATE and DELETE need `item.input.file`, or a directory in [`item.input.path`](#objects-that-are-there). CREATE with that copies its files. UPDATE and comparing reads work [as with
  objects](#update-objects-and-verify-their-data). An UPDATE makes no file that is missing. A file that is shorter than its list says is read
  to its end without an error, and `item.output.file` gets its real size.
- A relative path is below the working directory of the process. Use absolute paths with
  [workers](#run-a-distributed-step). Each works on the file system that it sees, and the
  controller lists directories there. A directory in `item.input.path` has to be absolute.
- A step without a time limit waits for a call that does not return, as on a network mount
  whose server is away. Ctrl-C ends it, and so does `load.step.limit.time`.
- Pipelines, weighted and mixed steps work, without STAT. The first load of a pipeline
  names the files, so it needs `fs` as well if a later one has that, other than a NOOP.
- SPT refuses LIST, tags, versions, parts, checksums, metadata-only reads and
  `storage.integrity.mode=metadata`, as well as a choice of NICs or endpoints. With workers
  it also refuses `storage.auth.file`. Other settings of `storage.net`, `storage.auth` and
  the like have no effect on files.
- The duration of a CREATE ends when the file is closed. Nothing is synced, so the system can
  still have the data in memory. A READ can find it there, too.
- Files have the same names and contents as in v5 with the same settings.

These points differ from v5:

- Each operation in flight has a thread of its own, so `storage.driver.limit.concurrency` is
  what the file system sees. v5 has at most one thread per processor.
- A new file that cannot be closed, as on a network file system without room, is a failure
  and counts in the duration. v5 only warns.
- `errors.log` names the first file with a problem and the reason.
- A step without a list or a directory to list for READ or DELETE, or without a directory for CREATE, is refused. v5
  never ends a READ of a name without a directory, and looks for a relative `item.input.path`
  below the root of the file system.
- A name in `storage.targetBucket.names` is refused. In v5, it replaces the first part of the
  directory of new files. So is `storage.checksum.enabled=true`, which v5 ignores.
- A call that does not return keeps the step for 10 seconds after its end. `messages.log` has
  a warning then.

## Send requests with the AWS SDK

The `s3-aws` driver has the official AWS SDK for Rust send the requests about objects, to
show what an application with that SDK gets. `--s3-driver aws` or `SPT_S3_DRIVER=aws`
selects it for `spt run`, and `storage.driver.type=s3-aws` in scripts and for the engine:

```sh
spt run write -e http://192.0.2.10:9000 -b bench -t 32 -o 64MB -d 60s --s3-driver aws
```

All workloads work with it, with the same files and with workers. Checks of buckets use SPT's
own client, like the other S3 drivers.

| Setting | Meaning | Default |
|---|---|---|
| `storage.crt.minimumPartSizeBytes` | A larger new object is a multipart upload with parts of this size, eight at once | 16 MiB |
| `storage.crt.connectionTimeoutMs` | Limit for a connection | 5000 |
| `storage.crt.socketTimeoutMs` | How long an attempt may move no data, 0 for any time | 30000 |
| `storage.crt.requestTimeoutMs` | Limit for a request with all its attempts and its data, 0 for none | 300000 |
| `storage.crt.stopTimeoutMs` | Time for requests in flight after the step stops, 0 for that of the step | 5000 |

- The SDK sends a request up to three times if the service is busy or has no answer. That is
  one operation with one duration. `messages.log` has the number of repeated requests.
- Every new object has a checksum, CRC32 unless `--checksum` names another one. The SDK also
  checks the content of a READ if the answer has the checksum of the whole object. Objects
  stored in parts often have only one for the checksums of their parts, which the SDK ignores.
- The latency and the time to the first byte end when the SDK has the headers of the answer.
  For an object that the SDK stores in parts, that is the answer to the last request.
- `storage.object.tagging` gives its tags to new objects.
- As in v5, READ and STAT use the versions of a manifest with this driver, also without
  versioning. Reads in parts and mixed steps do not.
- `--part-size` works too. Then the parts are requests of the step, as with the other
  drivers, and `parts.upload.csv` has them.
- `messages.log` also counts stalled, late and unanswered requests, and uploads that may
  still be open at the service.
- SPT refuses a choice of NICs or endpoints, ranged, verified and metadata-only reads, and updates of a
  part of an object or of its tags. A warning names settings without effect, such as headers, query arguments,
  `storage.auth.file` and the other `storage.crt` settings. Requests always have signatures of
  version 4, whatever `storage.auth.version` is.

These points differ from v5, which uses the AWS SDK for Java with its native client:

- A READ is one request. v5 asks for the size of each object first, and reads large ones in
  parts.
- The SDK sends a request three times at most. That of v5 makes up to six attempts.
- Lanes use all endpoints in turn. v5 only uses the first one.
- `storage.object.versioning` works as with the other S3 drivers. v5 ignores it here.
- Uploads have the tags too, and so has an upload of `--part-size`. v5 writes no
  `parts.upload.csv` with this driver.
- Without `storage.auth.uid` or `storage.auth.secret`, the step is refused. So is an unknown
  checksum, which v5 ignores with a warning.
- The end of a step aborts the uploads that the stop has cut off.

## Measure tables in S3 Tables

`spt run tables` measures a service that keeps Apache Iceberg tables, such as Amazon S3
Tables. It needs no bucket for objects. `--test-vector` says what it measures:

| Vector | Steps | Result |
|---|---|---|
| `tps` (default) | `provision`, `write` | How many files a second the writers can append to one table |
| `compaction` | `provision`, `write`, `compaction` | How long the service takes to merge many small files |
| `catalog` | `provision`, `seed`, `catalog` | How fast it answers questions about many tables |

```sh
export S3_ENDPOINTS=https://s3tables.us-east-1.amazonaws.com
spt run tables --table-bucket bench --table-name events --concurrent-writers 10 -d 5m
spt run tables --table-bucket bench --table-name small --test-vector compaction --total-ingest 1GB
spt run tables --table-bucket bench --test-vector catalog --namespace-count 100 --tables-per-ns 100
```

- The `provision` step creates the table bucket, the namespace and the table if they do not
  exist. `--no-provision` leaves it out.
- Each writer stores a Parquet file of `--target-file-size` (64MB), and then commits it to the
  table. That is one operation. If another writer was faster, only the commit is done again,
  with a new manifest list and new metadata. `tables.metrics.log` counts that as
  `snapshot_commit_retries`. A commit without an answer is not repeated. SPT looks up to four
  times whether the table has it. If not, the operation fails, and `messages.log` says how
  many failed operations can have a file in the table nevertheless. With workers that is in
  their own logs, `messages.node-NNN.log`.
- `--commit-freq-ms` (500) is the time from one start of a writer to its next one. Use 0 to
  measure how many commits the table can take. The time that SPT needs for the data of a
  file and the pause are not part of the operation. Each writer has its next file in memory.
- An operation fails if its commit still has a conflict after 64 repetitions, as in v5. Many
  writers without a pause can get there.
- The duration of an operation ends with the answer to its last request, and the latency and
  the time to the first byte are those of that request only.
- A `compaction` run appends files of `--ingest-file-size` (100KB) until the table got
  `--total-ingest` (1GB). Then it asks the service to merge them into files of
  `--target-file-size`, and reads the number of files until it is as low as that size allows
  in several readings in a row. Only the service decides when it starts. Without success
  within `--compaction-timeout` (4h) the step fails.
- A `catalog` run asks with `--read-concurrency` (10) requests at a time for one of the
  tables, or for the list of a namespace, both equally often.

Runs with the same `--table-name` append to the same table. SPT only writes to tables with its
own four columns and without partitions, also if another program has made them or has changed
their files. It stores no file before it has checked that, and none while it cannot find the
table. If another table gets the same name during a step, the writers stop appending and their
operations fail. SPT knows a table by the location of its files and its UUID, which a table
without metadata gets from its first commit. Each worker finds out for itself which table it
is, and a writer cannot tell who made the metadata if the first commit got no answer. The
`compaction` step works with any table, and changes the target size of its compactions for good.

SPT removes no files: tables stay, and so do the files of commits that failed. Of the snapshots
that it has made, a table lists the last 100, and those that a branch or tag needs. It lists all
of them if it has settings about that, which are `history.expire.*` or those of its main branch.

Scripts and `spt engine` use `storage.driver.type=s3-tables`, and `storage.s3tables.opMode` says
what an operation does: `provision`, `tableWrite`, `tableCompactionPoll`, `catalogSeed` or
`tableCatalog`. `load.op.type` has to be `create` or `noop` and only names the operations in the
metrics. `spt run tables` uses `create` for the last two and for `tableWrite`, and `noop` for the
others.
`catalogSeed` begins with table number `item.naming.seed` if `item.naming.type` is `serial`.
`tableWrite` makes files of `targetFileSizeBytes`. As in v5, `ingestFileSizeBytes` has no effect.
Each step is a `Load` of its own, and workers share its work.

**With Amazon S3 Tables**

- Requests about tables go to `s3tables.REGION.amazonaws.com`, and those for files to S3. You
  can use either address as the endpoint, and SPT finds the other one. For another service
  with two addresses, `--engine-override storage.s3tables.controlPlaneEndpoint=URL` is that
  for the tables.
- Names of namespaces and tables can only have lowercase letters, digits and underscores.
- A compaction can only make files of 64MB to 512MB there.
- SPT has not been tested with Amazon S3 Tables yet. Its tests use a small service of their
  own, and PyIceberg reads the tables. Requests for files have the bucket in their path
  (`/BUCKET/KEY`), and AWS does not say whether table buckets accept that.

These points differ from v5:

- Files are appended. In v5 each commit puts a table with only its own file in the place of
  the one before, and its metadata is not valid for other programs. SPT does not write to
  tables of v5.
- As many operations as configured are under way at the same time, `--commit-freq-ms` and
  `controlPlaneEndpoint` have an effect, and the results have the size of the files.
- A compaction that does not end in time is a failure.
- Amazon S3 Tables accepts the names of generated tables, `ns_0.tbl_0` instead of `ns-0.tbl-0`,
  and the default `--table-name`, `spt_bench` instead of `spt-bench`. The setting
  `storage.s3tables.tableName` still has the default of v5.
- Several workers make each table of a catalog once.
- `tables.metrics.log` has one line for each step. With workers the lines of each are in
  `tables.metrics.node-NNN.log`, and that of the step has the sum of their retries, the first
  start and the last end of a compaction, and the highest numbers of files. The end is 0 if the
  compaction was not over for one of them.
- The `compaction` run has its small files made with `--ingest-file-size`, which v5 ignores.
- A table bucket that does not exist is an error, and `--total-ingest` can be 2GB or more.

## Run a distributed step

Verify the same trusted Linux hosts before issuing a workload.

```sh
./target/debug/spt verify --test-hosts entry.example,worker.example
./target/debug/spt run mock --test-hosts entry.example,worker.example -n 101 --headless
```

For `write`, `read`, `mixed`, `write-verify`, `read-verify`, `delete`, `list`, `tables`,
`mock` and trusted linear JavaScript scenarios, `--test-hosts` and `HOSTS` follow the
[verification rules](#verify-native-worker-sessions).
**Check your working directory and profiles before a run. Each admitted
worker receives the resolved step settings, including S3 credentials.**
Use `--test-hosts localhost` to override remote defaults. A single local
run stays in process unless you request a system slice. Otherwise the
controller starts separate workers. You can use `--ssh-config`,
`--worker-stage-dir` and `--cgroup-slice` as with verification.

By default all hosts must join. A positive `--min-hosts` allows initial
failures. The first admitted host in input order is the Entry Node.
After admission the set stays fixed. A lost participant fails the run
even if enough other workers remain. Concurrency applies to each worker.
The controller splits counts, rates and size limits, distributes input rows
in round-robin order and joins successful item lists in worker order. A step
that verifies integrity sorts them instead. A load that uses each object of a
list once gets a count that is split like the list, and the later loads of a
pipeline get one that goes with the counts of the loads before them. In v5 they
can leave out some objects although their count is high enough, for example one
of 6 objects for a count of 7 with 3 workers. The shares are fixed before a step
starts. So this can still happen to a later load of a pipeline if a load before
it does less than its count says, because of a failure or a size limit, and to a
standalone DELETE of several objects at once, whose count is that of its
requests. Without a count, a load gets to all its objects. Each worker stops at its own
share of a [size limit](#size-limits). One worker without byte progress
fails the step. A counted recycling read needs at least one input row per
participant. Omit the naming seed
for independent random names. Explicit RANDOM expressions are evaluated
once per participant for each distributed step. Duplicate RANDOM seeds
for generated creates fail before workload admission.

For S3, the Entry Node checks the buckets and can create them when
provisioning is enabled. Other active workers then check access to those
that they use. All checks must pass before the first object request.
Inventory transfer and bucket checks precede the aggregate start time.
Install any private CA in each worker's trust store. The controller
does not forward `SSL_CERT_FILE` or `SSL_CERT_DIR` to worker processes.

Scripts, profiles, inventory paths and result directories stay on the
controller. Select workers outside the script. Terminal metrics combine
the workers' histogram samples. An idle slice contributes zero and has
no steady window. After a loss, use the remaining per-node files and
item rows for recovery. A partial list can omit objects. The controller
withholds complete summaries when a receipt is missing or inconsistent.
See [step collection](crates/spt-cluster/README.md#collecting-a-distributed-step).

Live progress combines the latest samples from responding workers.
Totals can change as workers join the sample or drop out. Only the
verified step results establish final counts.

With periodic output enabled, a distributed step publishes `metrics.csv`
after the controller checks all receipts. Each row combines the latest
samples from all participants at the configured interval. Partial
observations leave gaps. A step with no complete observation gets one
verified final row. Preconditioning steps omit this file.

## Monitor and control

`spt node` listens on loopback port 9999. It accepts inline mock workloads and
restricts script helpers, resource settings, host file access and outbound
storage access. The standalone `engine` command starts a read-only listener
when given `--api-port`. Set `--api-bind` to change the address. Use a fresh
random `SPT_API_TOKEN` in the environment for authenticated access. Every
non-loopback bind requires one. Use a protected connection such as an SSH
tunnel. See the [REST API](crates/spt-api/README.md) for authentication,
cancellation and artifact access.

To enable a fleet on either command, specify the workers at startup.

```sh
./target/debug/spt node --test-hosts localhost,alice@worker.example
./target/debug/spt engine --test-hosts localhost --load-op-limit-count=50 --log-dir results
```

Only an explicit, nonempty `--test-hosts` selects workers for these two
commands. They ignore `HOSTS` for this purpose. Even a single listed
local worker runs in its own process. You can combine the host list with
`--min-hosts`, `--worker-stage-dir`, `--ssh-config` and `--cgroup-slice`.
With a host list, the slice applies to the workers. Otherwise it applies
to the standalone process. Each submitted run opens fresh sessions.
REST callers cannot pick hosts, pass scripts by filename or run S3
workloads. Use a trusted CLI for storage access.

On a distributed run, `GET /metrics/json` shows the Entry Node's own
measurements. When only peers have reported, the entry endpoint returns
one idle sample with an empty run ID. `spt status` and `GET /metrics` also
show the entry only. Use `GET /metrics/fleet/json` or its alias
`GET /metrics/cluster/json` for the combined sample. A missing contributor
sets `partial` and prevents a terminal claim. Before the first fleet
sample both fleet endpoints return HTTP 404.

### Verify native worker sessions

```sh
./target/debug/spt verify --test-hosts localhost
./target/debug/spt verify --test-hosts alice@entry.example,alice@worker.example
./target/debug/spt verify --test-hosts worker.example --worker-stage-dir "/var/tmp/worker files"
```

Use a trusted working directory and host list. With an omitted or empty
`--test-hosts`, verify reads `HOSTS` from the process, then the current
directory's `.env`, then the home profile, defaulting to `127.0.0.1`.
`localhost` (case insensitive, with an optional trailing dot), `127.0.0.1`
and `::1` run a separate local process under the
current account, even with a user prefix. Other destinations use SSH.
A remote-only list starts no local worker. Duplicate host names and
equivalent IP literals count as argument errors. Distinct SSH aliases
are separate destinations and may refer to the same physical host.

Workers require Linux x86-64 or arm64. Use a controller with complete
build information. Development builds and lists with a local worker
require a matching Linux controller. For remote-only verification a
release controller chooses the first reachable supported platform in
host order. Every worker must match that platform and executable.

A matching Linux controller stages its running executable. A macOS,
Windows or other supported release controller targeting a different
platform downloads the Linux archive for its exact release over HTTPS.
This requires the native Linux assets and `SHA256SUMS` on GitHub. The
preview has no published native assets yet. Windows controllers require
Rust 1.100 or later to build. The controller caches verified archives in
`spt/workers` under the user's cache root (`XDG_CACHE_HOME` or `~/.cache`
on Linux, `~/Library/Caches` on macOS, `LOCALAPPDATA` on Windows).
A cache hit still requires a fresh checksum list. Cache write failures
do not prevent verification.

Configure trusted host keys, batch login, SFTP
and forwarding to the worker's loopback address. For custom ports use
SSH aliases or pass an absolute path to a trusted file with `--ssh-config`.
The second SSH login, TLS handshake and authenticated session opening
must finish within five seconds of the worker binding its listener. If
a connection fails after staging, check forwarding permissions and login
latency. The launcher checks a preinstalled executable by SHA-256 and uploads
a private copy if necessary. See [worker staging](crates/spt-orchestrator/README.md)
for remote requirements and directory selection. Use
[`--cgroup-slice`](#isolate-an-engine-or-node-in-a-linux-system-slice)
to place the workers while keeping the controller in its original cgroup.

A pass requires the running digest, authenticated build identity, a heartbeat,
acknowledged cancellation and clean process exit. Up to four checks run at
once. Results appear in host order. The default and `--min-hosts 0` require
all destinations to pass. A positive minimum allows partial success and
still reports failed hosts. Exit 0 means the minimum passed, 1 means failure
or interruption, and 2 means invalid arguments.

This probe runs no storage requests. It uses private ephemeral ports and
does not check REST ports, Docker or RMI. Use `spt status` to inspect
existing REST nodes. Each worker reports its interfaces, IPv4 prefixes,
link state, speed, MTU and available RDMA device information. An unknown
capability is unverified. With a NIC Set, `--use-rdma` or `SPT_RDMA=true`
also requests device and memory checks. See [pool sizing](#estimate-rdma-pool-demand).

To preview IPv4 paths, provide endpoint URLs and an interface selection.
The first command checks the local loopback path. The second assigns
one endpoint to each worker.

```sh
spt verify --interfaces 127.0.0.1 -e http://127.0.0.1:9000
spt verify --test-hosts client1,client2 --interfaces auto --host-interfaces client2=eth2 \
  --slice-endpoints -e http://192.0.2.100:9000,http://192.0.2.101:9000 -t 8
```

Use `--interfaces auto` or a comma-separated list of names, source IPv4
addresses or RDMA device names. Repeat `--host-interfaces HOST=LIST` to
replace the list on individual hosts. Use `HOST=none` for inventory only.
Their defaults are `SPT_INTERFACES` and `SPT_HOST_INTERFACES` (separate
hosts with semicolons or line breaks). An explicit empty `--interfaces ""`
clears the common profile selection. `--endpoints` defaults to `S3_ENDPOINTS` or
`S3_ENDPOINT`. Only the host and port are sent for each endpoint.

Without slicing, all selected hosts plan all distinct endpoints. With
slicing, the greatest common divisor of the host and endpoint counts
determines the number of equal groups. Hosts and endpoints keep their
input order. An unavailable host still occupies its original position.
Each worker has four seconds for inspection, including DNS, and a 1 MiB
report limit. An unavailable inventory produces a warning for a listing.
A requested plan must succeed for the host to count toward the minimum. The preview
divides `--threads` (`THREADS`, default 1) among selected NICs in order, assigning
any remainder to the first NICs. Zero or fewer permits than NICs selects
a shared limit. Planning checks configuration and routes. It cannot
establish that a storage service is reachable.

### Inspect Linux network paths

Run `spt nic-plan` on the Linux host that will issue storage requests.
The first command lists its interfaces. The next two show how the
planner would pair them with the endpoints assigned to that host.

```sh
spt nic-plan --pretty
spt nic-plan --interfaces auto --endpoint 192.0.2.100:9000 --pretty
spt nic-plan --interfaces eth2,eth10 --endpoint 192.0.2.100:9000 --endpoint 192.0.2.101:9000
```

Use `auto` for on-link discovery or list interface names, local IPv4
addresses or RDMA device names in preference order. For an explicit
list the planner also considers IPv4 gateway routes. Each endpoint
hostname is resolved during planning. The command makes no storage
requests, changes no network settings and reads no SPT profiles.

Exit 0 means the JSON report was written. When you request a plan,
check `plan.ok`, `plan.failures` and `plan.warnings` before using its
paths. Exit 2 indicates invalid arguments and 1 a command failure.
The report contains host and network details. Review it before sharing.

`--rdma` checks device attachment, port state and RoCE v2 GIDs.
Local inspection leaves DC support and active MTU unknown. Worker
verification with `--use-rdma` also probes the selected devices. Worker
verification and S3 workloads use the same IPv4
[selection rules](crates/spt-nic/README.md).

### Bind a local S3 workload

On a Linux x86-64 or arm64 build, use `--interfaces` with `spt run write`
or `spt run read`. For example, with credentials and a test bucket configured,
preview the paths, then run a small write.

```sh
spt verify --interfaces eth2,eth3 -e http://192.0.2.100:9000 -t 8
spt run write --interfaces eth2,eth3 -e http://192.0.2.100:9000 -t 8 -n 100
```

Use `auto`, names or IPv4 addresses. An explicit empty list clears
`SPT_INTERFACES`. For a standalone engine or trusted script use
`storage.net.interfaces`. A NIC Set can serve multiple endpoints. Each
step resolves the endpoints and probes device and source binding before
bucket setup. Bucket administration, the requests by which `list` divides the
names, and the checks of `delete` before and after its measurement use the first
endpoint on the kernel route. The connections for objects and for the pages of a
listing bind the selected interface and source, including on reconnect. The original endpoint name still identifies the host for TLS
and signing. A failed connection never falls back to an unbound socket.

The concurrency limit is split in selection order. When fewer permits
than interfaces are available, permits rotate among interfaces. Explicit
driver threads apply per NIC up to the available lanes, with a process
limit of 256 I/O threads. Connection failures start a per-path back-off
of 100 ms that doubles up to five seconds. Lanes can use another eligible
path within their permit share. Waiting for a path reserves no item and
adds no time to operation duration. When every path is failing, lanes
continue making connections so the failure limit still works. Each
refused attempt counts once. Requests are never retried.

Inspect `nic.paths.csv` in the step directory for schema 2 path and NIC
rows, followed by a `none` row and an `end` record. The four outcomes
sum to the number of attempts. An interruption precedes the dispatch
claim. An unresolved attempt was claimed and lacked a result at drain.
Check the end record and `custody.json` before using results. Bucket
control requests are excluded. Ordinary runs produce no path file.

### Bind distributed S3 workers

Use the same interface list for all workers or override individual hosts.
The example uses two workers, each with its own endpoint. Set credentials
and a test bucket before running it.

```sh
spt run write --test-hosts client1,client2 --interfaces auto \
  --host-interfaces client2=eth2 --slice-endpoints -n 100 -t 8 \
  -e http://192.0.2.100:9000,http://192.0.2.101:9000
```

Repeat `--host-interfaces HOST=LIST` for each exception. Use `HOST=none`
for the kernel route.
The flag replaces `SPT_HOST_INTERFACES`, whose entries may be separated by
semicolons or newlines. Every override must name a requested host.
With a flexible minimum, overrides follow admitted host identities,
including a replacement entry. Endpoint groups use admitted order.
The number of groups is the greatest common divisor of host and endpoint
counts. Verification uses requested order because admission comes later.

If any worker has a NIC Set, `load.step.preparation.timeout` (default
`10m`) covers item distribution, preparation, device and source binding
and bucket checks. Even a worker with no items probes its paths. The
controller releases the step only after every participant votes ready.
A timeout or rejection closes the sessions without starting object
requests. Cleanup and exit confirmation can take additional time.
Bucket provisioning may already have occurred. Local S3 binding uses
the same preparation setting. Use a positive number of seconds or a
duration such as `2m`.

The controller verifies each bound worker's path totals against its
custody and byte counts before publishing `nic.paths.node-NNN.csv`.
The ordinal follows admitted order, starting at zero. If the file ends
with `complete=false` and `missing_contexts=0`, context zero is missing.
The zeros in that record cannot establish how much work the worker did.
Workers on the default route produce no path file. Real multi-NIC hosts
and Linux arm64 hardware still need qualification.

### Run S3 over RDMA

The default Linux glibc build can move object payloads over RoCE v2 with
an mlx5 adapter and an S3 service that supports the token protocol. The
automated tests use a substitute verbs library. No RDMA adapter has
qualified this path yet, so treat its results as experimental.

```sh
spt run write --use-rdma --interfaces eth2,eth3 -t 64 -o 4MiB -n 10000 \
  -b bench -e http://192.0.2.100:9000,http://192.0.2.101:9000
```

`--use-rdma` equals `--s3-driver rdma`. Each engine or worker needs the
rdma-core libraries, access to `/dev/infiniband` and enough locked memory.
Check them first with [`spt verify --use-rdma`](#estimate-rdma-pool-demand).
Requests travel over the bound HTTP connections. Objects of at least
`--rdma-threshold` (1 MiB) and at most 1 GiB move over RDMA. All others,
and every DELETE, use HTTP.

Before the first request, the engine opens every selected device and
registers one buffer per permit in the pool of its NIC. A device that
cannot be used stops the step. Without `--interfaces`, the engine uses one
interface, chosen by `--rdma-device`, `--rdma-local-ip` or the route to the
first endpoint. If you give both options and the host has the address, it must
be on that device, with or without a fallback. An address that the host does
not have counts as a missing device. So does a device that the host does not
have, if the interface with the address has no RDMA device either. Only
without `--interfaces` does
`--rdma-fallback` allow a step to continue over HTTP, on the host's route,
when it has no usable device.
Denied access to a device, a short budget or locked-memory limit and a
buffer that cannot be registered in advance always stop the step. The
fallback also accepts a GET that the server answers over HTTP. A declined
PUT always fails.

Buffers are registered while the step runs, not in advance, in these cases:

- With `--rdma-buffer-pool=false`.
- After an [integrity](#verify-object-integrity) read that was declined or
  corrupt.
- When the object sizes need buffers of different sizes.
- When there are fewer permits than NICs.
- To replace a buffer after a timeout or an error.

If such a registration fails, only that operation is affected. It uses HTTP
with `--rdma-fallback` and fails without it.

`spt run` warns when an engine override disables RDMA and when a step
finishes without any payload over RDMA.

Buffers take at most half of the worker's memory, or `--rdma-pool-budget`.
If that cannot hold them, the step is refused. With
`--rdma-pool-shortfall=warn` it runs with fewer buffers, and operations
wait for a free one in the order in which they asked. As with the time to
connect, that wait counts towards the operation's duration but not its
latency.
Set `storage.rdma.hugePages` to `2MiB` or `1GiB` to use huge pages that
you have provisioned.

`nic.paths.csv` counts successful payloads by transport and shows each
NIC's device and pool. `messages.log` has the totals by outcome. If
registered memory cannot be released, the step fails and that process
refuses further RDMA work.

`--rdma-timeout-ms` limits one RDMA request. A connection without any
traffic still ends after `storage.net.timeoutMilliSec`, 30 seconds by
default. After a timeout or an error, the server may still use its token.
The engine then deregisters the buffer and frees its memory, but keeps its
address range reserved until the process ends, so that a late access
cannot reach other data. A process with a limited address space can run
out of it after many such errors. The error then says that addresses stay
reserved.

### Estimate RDMA pool demand

On Linux, `spt nic-plan --capacity` reports physical RAM, the smallest
visible cgroup memory limit and the proposed pool budget. Run the
command in the same cgroup as the intended engine. The default is half
the smaller of RAM and the cgroup limit. A limit of `-1` means unlimited.
The command fails if it cannot read a required limit.

Use `--rdma-pool-budget SIZE` to try a positive override. This leaves
4 GiB for other uses, or half of effective memory on a host below 8 GiB.
The budget is a ceiling. Other processes may still consume that memory.

Use `spt verify --capacity` to inspect the selected workers. Add a NIC
Set, endpoints and workload sizes to estimate the memory needed on each
worker. This loopback example requires no RDMA device or storage service.

```sh
spt verify --capacity --interfaces lo -e http://127.0.0.1:9000 -t 4 \
  --workload read --object-size 4MiB --rdma-pool-budget 32MiB
```

Use `--workload write` (the default), `read`, `mixed` or `delete`. For
existing objects, supply `--items-file` for reads and deletes or
`--read-items-file` for mixed workloads. The controller scans the file
once with a five-second budget. Workers receive no file paths or rows.
A missing or malformed input leaves demand unknown. Check warnings
before relying on an estimate. Without sizes or files, verification
reports capacity only. A run with `--rdma-buffer-pool=false` needs the
same memory, but pre-warms none of it. The estimate also reads
`RDMA_THRESHOLD_BYTES` and `RDMA_BUFFER_POOL`, like the run.
Use `--rdma-threshold=0` to include transfers below 1 MiB. A range
such as `0-4MiB` or `1MiB-4MiB,2` is sized from its bounds.
With an interface policy, workers without a NIC Set report their
default capacity and skip the pool override. Without a policy,
`--rdma-pool-budget` checks the override on every worker.

Add `--use-rdma` to check RDMA attachment, the selected Linux uverbs
devices, versioned runtime libraries and the worker's soft locked-memory
limit. This option implies
`--capacity`. The worker briefly opens the matching character devices
for read and write, checks the selected address and creates a temporary
DC target on mlx5 port 1. It reports the active MTU on success. Denied
access, a failed target probe or insufficient locked memory for the
estimated buffers fails verification. `--rdma-pool-shortfall=warn`
changes only the pool shortfall verdict. The default is `fail`.
Neither setting raises a budget or changes host limits. A pass cannot
establish that memory registration or an RDMA transfer will succeed.

To check a workload locally, pass a base64 JSON request with the planned
interfaces and endpoints. This example uses the
[shared multipart fixture](../test-fixtures/pool-demand/multipart-seed-request.json)
from the Rust workspace directory. The loopback plan needs no storage service.

```sh
request=$(base64 -w0 ../test-fixtures/pool-demand/multipart-seed-request.json)
spt nic-plan --interfaces lo --endpoint 127.0.0.1:9000 --capacity \
  --pool-request "$request" --pretty
```

Check `plan.ok` first. Only a successful plan includes `poolDemand`.
For this fixture, the seed step needs 96 buffers of 64 MiB, or 6 GiB.
Inspect `poolDemand.steps[].unknown` even if `poolShortfalls` is empty.
The shortfalls list is present when both capacity and demand are available.
This inspection does not reserve memory, register buffers or test RDMA hardware.
See the [calculation rules](crates/spt-nic/README.md#pool-demand).

### Check node status

```sh
./target/debug/spt status
./target/debug/spt status --test-hosts entry.example,worker.example --api-port 9999
./target/debug/spt status --test-hosts localhost --api-port 19099 --use-api-token
```

`status` reads readiness, health, run state and the first metrics row in host
order. It uses `--test-hosts`, then `HOSTS` from the process, current directory
`.env` or home `.env`, then `127.0.0.1`. An empty `--test-hosts=` selects
that default. Host entries accept DNS names, IPv4 or IPv6 addresses and an
optional `user@` prefix used only in the display. The last host list and port
win if repeated. An empty `--api-port=` uses the default port of 9999.

The command makes direct HTTP requests without redirects, proxies or SSH.
Only use `--use-api-token` with a trusted local node or an existing protected
tunnel to a remote node. This option reads `SPT_API_TOKEN` from the process
environment only and requires every destination to be a literal loopback
address or `localhost`. Without the option no token is sent.

Each request has three seconds and a 1 MiB response limit. All hosts share
a five-second deadline. A readiness probe failure gives exit 1 after all
hosts are reported. HTTP 503 reports a starting or stopping node and counts
as a successful probe. A missing run (HTTP 404) appears as idle. Other
health, run or metrics failures produce warnings. Text fields longer than
1,024 characters end with an ellipsis. Invalid arguments exit 2 before any
probe.

## Isolate an engine or node in a Linux system slice

By default the native process stays in its caller's cgroup. Use
`--cgroup-slice` on `engine` or `node` to account for the process separately
from the controller. Start the controller outside the requested slice.

```sh
./target/debug/spt engine --cgroup-slice engines.slice --storage-driver-type=dummy-mock --load-op-limit-count=100
./target/debug/spt node --cgroup-slice engines.slice --api-port 9999
```

This option requires Linux with unified cgroup v2, procfs, `/usr/bin/systemd-run`
and permission to create a transient scope in the system manager.
SPT rejects hybrid v1/v2 membership before requesting a scope because
resource controllers can be split across hierarchies. It never invokes
sudo or falls back to a user scope. Synchronous
`systemd-run --scope` preserves the process ID, standard streams and exit
status. SPT checks its actual slice before opening a listener or starting
work. Placement failure exits 1. Use a configured slice for repeatable
accounting. Systemd may create a missing slice and leave it active after
the transient scope exits. SPT never stops a parent slice.

Use a system slice name ending in `.slice`, up to 255 bytes. Each
hyphen-separated component must start with an ASCII letter or digit and
may also contain underscores and dots. For example, `bench-io.slice`
belongs under `bench.slice`. Use the unit name even when systemd escapes
it in the cgroup path, as in `io.slice` and `/_io.slice`.
Malformed or duplicate options exit 2.
With `run`, `verify`, or a host list on `engine` or `node`, the controller
stays outside the requested slice. Each worker enters the slice on its own host. This includes a
local worker launched for a placed run.

For monitoring, follow the PID or the scope. SPT starts the same
executable through an open file descriptor, so the kernel process name
(`comm`) can be the descriptor number.

With scope creation permission, run the optional [placement test](crates/spt-bin/tests/scope.rs)
from the Rust workspace with `cargo test --locked -p spt-bin --test scope -- --ignored`.
It starts a short mock step and a loopback node in separate transient
scopes and checks that the test process stays outside their slice.

## Check compatibility

From the repository root after a debug build, run the following commands.
The Java differential and S3 tests use local Docker. The node check uses
Python 3.10 or newer and reports anonymous memory on Linux.

```sh
python3 rust/tests/differential/run.py --native rust/target/debug/spt
python3 rust/tests/differential/sizes.py rust/target/debug/spt
rust/tests/local-s3.sh
python3 rust/tests/faults.py rust/target/debug/spt
python3 rust/tests/faults.py rust/target/debug/spt --bound
cargo test --locked --manifest-path rust/Cargo.toml -p spt-bin --test byte_limits -- --include-ignored
python3 rust/tests/differential/s3.py rust/target/debug/spt
python3 rust/tests/differential/cancel.py rust/target/debug/spt
python3 rust/tests/differential/stages.py rust/target/debug/spt
python3 rust/tests/differential/language.py rust/target/debug/spt
python3 rust/tests/differential/ranges.py rust/target/debug/spt
python3 rust/tests/differential/multipart.py rust/target/debug/spt
python3 rust/tests/differential/copies.py rust/target/debug/spt
python3 rust/tests/differential/settings.py rust/target/debug/spt
python3 rust/tests/differential/traces.py rust/target/debug/spt
python3 rust/tests/differential/picks.py rust/target/debug/spt
python3 rust/tests/differential/aws.py rust/target/debug/spt
python3 rust/tests/settings.py rust/target/debug/spt
python3 rust/tests/traces.py rust/target/debug/spt
python3 rust/tests/examples.py rust/target/debug/spt
python3 rust/tests/node.py rust/target/debug/spt --seconds 300
```

`examples.py` runs each JavaScript example of this repository in a short form, or checks
the reason for which SPT refuses it. A new example needs an entry there.

For a three-worker recovery check, use Linux with pidfds, Python 3.10
or newer, and the OpenSSH client and server installed. Run the script
as a separate process. It acts as a Linux child subreaper to collect
detached workers and starts a private loopback listener with disposable
keys. It interrupts an upload, cancels work, disconnects an SSH forwarder,
pauses a forwarder until a worker request times out, stops the local
worker and kills its own controller. The pause leaves the launch pipe
open. The script checks surviving receipts, process exit, cleanup and
the next run after each fault.

```sh
cargo build --manifest-path rust/Cargo.toml --release --locked -p spt-bin
python3 rust/tests/cluster_recovery.py rust/target/release/spt
```

See [native dependencies](../docs/spec/NATIVE_DEPS.md) and the
[Java reference cases](tests/differential/README.md) for prerequisites.

## Update SPT

```sh
spt update --check
spt update
spt update --yes --output ./spt-new
```

`spt update` finds the latest release for this platform on GitHub, asks, downloads it,
compares it with the `SHA256SUMS` of the release, and puts it in the place
of the running executable, with the same permissions, and the same owner if SPT may
set it. Nothing changes if any of that fails, or if somebody else has replaced the
executable in the meantime. `--check` only looks, and exits with 10 if there is a newer
release. `--pre` takes prereleases too.

- Workers need no update of their own, as each run brings its executable with it.
- A development build does not replace itself, and Windows does not replace a
  running program. Both can use `--output FILE`, but not for the running executable.
- `--timeout` (30s) is the limit for the list of releases and another one
  for the download.
- If GitHub has had too many requests from your address, SPT asks again with the
  token of `SPT_GITHUB_TOKEN` or `GITHUB_TOKEN`. It uses that of `--token` at once. Only the
  API of GitHub gets the token.
- Downloads follow `HTTPS_PROXY` and `NO_PROXY`, and trust the certificates of the
  system or of `SSL_CERT_FILE`. Unlike in v5, these variables do not come from `.env`.
- Unlike in v5, wrong options exit with 2, and `SPT_IMAGE` plays no part.

## Engine Build Identity

The native JSON record uses schema 2. It keeps the schema 1 fields and requires
`target` (the Cargo target triple) and `features` (sorted, unique compiled
capabilities). The product is `spt-engine`. The bake-off tool's `--version` and
`GET /version` keep schema 1 with additive fields for the Go client. The Go client
ignores those fields and treats a schema 2 response as unsupported.

The native comparison checks version, full revision, development and dirty
flags across both schemas. It checks target and features only between native
records. A Java record can therefore prove a mismatch even if it omits both
fields. Only complete schema 2 records can establish consistency. Build time
is recorded separately from the comparison.

Callers must also check `EngineBuildInfo::status()` for each decoded record.
A malformed response or an invalid supported record stops collection. An
incomplete record can still supply evidence of a mismatch. The comparison
itself does not authorize a distributed run.

The workspace version and target come from Cargo. A Git checkout supplies the full
revision and commit timestamp. `git archive` substitutes both into
[archive.txt](crates/spt-build-info/archive.txt). A source copy without either
source of provenance reports `unknown` for missing values. Without Git, dirty
state is `null`. Build-time inputs are never read again at runtime.

- `SOURCE_DATE_EPOCH` sets the UTC build time in Unix seconds. A blank value
  falls back to the commit time.
- `SPT_BUILD_REVISION` supplies a full 40- or 64-digit hexadecimal revision.
  The build normalizes it to lowercase. In a development build this override
  can differ from the checkout, whose dirty state is still reported.
- `SPT_BUILD_RELEASE=true` requires a clean Git checkout, a matching revision
  and a known timestamp. A Cargo release profile alone still produces a
  development record. Archives cannot prove a clean checkout.

## Step validation and diagnostics

The CLI validates every generated phase before starting the first one.
It opens each input inventory when the corresponding phase begins, so a
read can use the seed phase’s output. The engine reads and compiles a named
script before opening its metrics listener. JavaScript supplies steps at
runtime. Each step is checked before creating its files or contacting S3,
and a later error does not undo an earlier step. Direct argument errors exit
2. Empty, missing or malformed inventories and script execution errors exit
1. Explicit driver thread counts above 256 are rejected before concurrency
can cap the worker count.

The CLI’s `--object-size` and the engine’s `--item-data-size` and
`--load-step-limit-size` accept contiguous fixed sizes such as `4k`, `4KiB`,
`.5K` or `1.5MB`. The CLI trims surrounding whitespace. Internal spaces
such as `4 KiB` are invalid. Units are powers of 1024. Native parsing
truncates fractional bytes and preserves exact integers up to the signed
64-bit limit. Unlike Java, it rejects overflow instead of saturating, and
rejects positive values below one byte to avoid disabling a limit. A
literal zero remains valid. Ranges of object sizes are outside the preview.

### Size limits

`load.step.limit.size` counts payload bytes from successful operations,
including actual GET response sizes. The manager checks the counters on its
10 ms sweep. Work admitted between samples or while the manager is delayed,
and requests already in flight, can carry the total past the limit. Use
`load.op.limit.count` for a strict operation cap. A finite input, a count
or a deadline can end the step first. Bodyless steps require one of those
other bounds.

With only a byte limit, the engine checks for repeated empty or failed
operations. After the first observation, it waits for at least 30 seconds
and more additional completions than the configured concurrency. If the
next sweep still shows no byte progress, it fails the step and records
`NoByteProgress`. A slow request alone cannot trigger
the guard, but failures or empty responses on another lane can. For slow
transfers or widely spaced attempts, add a count or time limit to disable
this guard. At a size stop, outstanding requests have `load.op.wait.limit`
seconds (default 30) to finish. Any unresolved request fails the step.
Allow enough drain time for the largest transfer. Schema 5 progress still
describes count or time, as in Java. Inspect the transferred bytes and
the stop reason in the results for size-limited runs.

Snapshots mask credential keys recursively, including HTTP headers and
query arguments. Matching uses the [listed names](crates/spt-core/src/redaction.rs)
without regard to case. Custom headers or parameters under other names
can be visible in output. API responses also hide scenario values. Local JavaScript
diagnostics, what `echo` writes to a file and what programs write to the output of SPT
mask verbatim credential values from the starting configuration and of the variables with
keys for S3, AWS and the API of SPT. Files that other commands copy or programs write are
not masked, also if the script has redirected their output. Trusted scripts can still transform values or
supply literals of their own. Script output may be dropped if stderr stalls. Keep the
result files for an authoritative record.
Storage failures retain the first HTTP status or transport category without
including the request path or server message.

## Runtime and benchmark tools

The private `spt-bin` library target owns step preparation, the driver and
artifact finalization. Its executable owns signals, listeners and terminal
output. `spt-engine` owns scheduling and custody through `Workload` and
`Connection`. The runner closes results before publishing a terminal row.
The API and display consume schema 5 rows produced by `StepMetrics`.

Build the Linux test target with `cargo build --locked -p spt-bakeoff-stub`.
Its binary name and options are unchanged. It answers reads, also of ranges, writes, uploads
in parts, batch deletes and listings from memory, and
[workloads.py](tests/differential/workloads.py) uses it. The legacy transport experiment
remains in `spt-bakeoff`, which enables the optional `spt-metrics/bakeoff`
router for its schema 1 collector probe. Neither package is required to
build the native CLI. Check out the original revision to reproduce past
experiments with their original build commands and lockfile.

## Make the files of a release

A release has a compressed executable for each platform, with the names of v5
(`spt-<version>-<platform>.gz`, or `.zip` for Windows), and their digests in `SHA256SUMS`.
`spt update` and a controller whose workers have another platform read them.

```sh
export SPT_BUILD_RELEASE=true  # of a clean checkout
scripts/build-linux.sh target/package
scripts/package.py pack x86_64-unknown-linux-gnu target/package/release/spt dist
scripts/package.py sums dist   # once the archives of all platforms are there
docker build --tag spt --file Dockerfile dist
```

An executable for Linux needs at least the glibc of the system that it was linked on. So
[build-linux.sh](scripts/build-linux.sh) links it in a container with glibc 2.28, and the
result runs on RHEL 8, Debian 10, Ubuntu 20.04 and later systems. It loads the libraries
of RDMA only if a run uses them. Those for macOS need version 11, and the one for Windows
needs no other package. [package.py](scripts/package.py) checks all of that, and that all
archives are release builds of the commit that is checked out.
The jobs `spt (…)` and `Files of a release` of the
[workflow](../.github/workflows/rust.yml) do the same for each commit and keep the files
as artifacts. They publish nothing.

The image is only for those who need one, such as jobs in Kubernetes. It is the
executable of the archive on Debian 12, with the certificates, the SSH client and
rdma-core.

```sh
docker run --rm --network host --volume "$PWD:/spt" spt run mock --duration 10s
docker run --rm --network host --device /dev/infiniband --cap-add IPC_LOCK \
    --ulimit memlock=-1 --volume "$PWD:/spt" spt verify --use-rdma --interfaces auto \
    --endpoints http://192.0.2.100:9000
```

## Checks

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
```

To test the compatibility endpoint on Linux with Go installed and a Git checkout,
run the following from this directory. It starts a temporary loopback listener
and runs the existing Go collector against the Rust version response.

```sh
cargo test --locked -p spt-bakeoff --test version -- --include-ignored
```

Run [tests/archive.sh](tests/archive.sh) from a clean checkout with dependencies
cached to verify that an offline archive retains the commit and timestamp even
when it reuses the checkout's Cargo build directory. The script also checks
release validation, dirty sources and linked checkouts with inherited Git settings.
