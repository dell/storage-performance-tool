# Single-node engine differential tests

From the repository root, run both engines with Python 3.9+ and PyYAML installed.
The Java check needs the local Linux Docker socket at `/var/run/docker.sock`
and the published amd64 image `ghcr.io/dell/storage-performance-tool:v5.17.4`
already present at the digest in [run.py](run.py).

```sh
cargo build --manifest-path rust/Cargo.toml --locked -p spt-bin
python3 rust/tests/differential/run.py --native rust/target/debug/spt
```

For a reference check or a quick native iteration, run one side separately.

```sh
python3 rust/tests/differential/run.py --reference-only
python3 rust/tests/differential/run.py --native-only rust/target/debug/spt
```

The combined command first verifies the pinned Java release against
[the golden reference](java-5.17.4.json), then invokes the supplied binary as
`spt engine --log-dir PATH` with the same case arguments. The only substitutions
are local paths. Each case gets a fresh working directory. Java runs with
`--pull=never`, no external network and no published ports. The runner copies
the synthetic scenarios into a uniquely named container and removes it after
each case. Native runs with a temporary home and a minimal environment.
The runner discards raw logs and reports only the failing check.

## Fixed size arguments

With Go installed and the v5.17.5 image pinned in [sizes.py](sizes.py)
cached locally, run `python3 rust/tests/differential/sizes.py rust/target/debug/spt`.
The test uses a temporary Go overlay to call the shipped command’s
`validateEngineFormatFlags`. It checks native flag acceptance and measured
bytes for fixed sizes, including fractional units. It also tests engine
flags directly against Java. The preview rejects ranges, overflow and
positive sizes that truncate to zero, even if the Go flag check accepts them.

## Reads of random objects

[picks.py](picks.py) compares them with v5.18.0-alpha.2, the first version that
has them. Its image has to be there too, with the digest that the script names.

## What the reference covers

- Seven serial writes exercise `%{int64:xor(6,3)}` as the naming seed. The
  expected rows include decimal names and hexadecimal offsets. A separate
  three-operation read checks the flags-only path.
- [The scenario](fixtures/handoff.js) seeds five 4 KiB items with
  `PreconditionLoad` and reads the resulting `items.csv` with `ReadLoad`.
  The configured read size is 1 KiB. The expected transfer is 20 KiB because
  the item rows determine actual size. The XML records configured size.
- Invalid numeric, boolean and unknown options must exit 2. A malformed
  scenario must exit 1. Each failure needs a matching diagnostic and must
  leave no workload results.
- Each step must write its configuration, build identity, event loop and
  lifecycle records, and log files. The tests check selected effective settings,
  CSV headers and row widths, terminal counts, bytes, XML fields and units.
  Seed metrics must be suppressed. Timings, rates and run IDs vary. A short Java
  step can finish before a periodic sample. The suite validates periodic rows
  when present and requires periodic output from at least one native case.

The golden values come from actual Java step files and process results.
They exclude per-run startup logs, raw configuration and machine identifiers.
Java v5.17.4 writes a single `terminal=false` row with zero counters in both
lifecycle files for these `dummy-mock` cases. The native checks require
`terminal=true` and full reconciliation in both files. The build identity
schema is 1 for Java and 2 for native. The suite covers standalone mock
behavior only. It does not qualify S3, cancellation or performance.

## Signed S3 and worker cancellation

From the repository root, build the binary and run both additional checks.
Use Python 3.10 or later, PyYAML, the Go toolchain selected by the CLI module,
curl with AWS SigV4 support and a local Docker daemon. The S3 check uses
`chrislusf/seaweedfs:4.47`. Both use the Java image pinned in [run.py](run.py).

```sh
python3 -B rust/tests/differential/s3.py rust/target/debug/spt
python3 -B rust/tests/differential/cancel.py rust/target/debug/spt
```

The [S3 check](s3.py) uses a Go test overlay to generate write and read
scenarios. It supplies temporary credentials and resolves the inventory
relative to each engine's home. Both engines use the same script, write 17
objects and issue 43 reads. The test compares success and failure counts,
byte totals, sorted inventory rows and independent GET payload hashes.
It removes the first engine's objects before starting the second engine.
The container network and published loopback port are temporary.

The [cancellation check](cancel.py) starts one worker at a time on loopback.
It posts the same multipart JavaScript workload, waits for completed
operations, checks refusal of a mismatched ETag, cancels the active run
and submits a fresh 12-operation step. It checks the native terminal records
after both steps. The printed stop times include polling delay and are for
diagnosis only.

## Whole-object integrity

This needs the Go toolchain of the CLI module, the local Docker daemon and the
Java image pinned in [run.py](run.py). It takes about a minute.

```sh
python3 -B rust/tests/differential/verification.py rust/target/debug/spt
```

For each case of [verification.py](verification.py), v5's own Go code
generates the scenario and stages the manifest. The Java engine and the native
one run that scenario against the storage server of
[integrity.py](../integrity.py), which damages the same replies for both. Then
v5's own finalizer judges both sets of files. The test compares

- manifests byte for byte, and completion records, failure rows and hashing
  rows without times, nodes and request IDs
- operation counts, requests by method and the objects that are left
- the verdict of the finalizer, also with the one in the `index.json` of a
  native `spt run` of the same workload, and the exit code of that run.

The cases cover clean, deferred, refused, broken and damaged transfers,
missing and wrong metadata, stored manifests, versions, cleanup and selection
by listing.

Some differences are intended. The first three have cases of their own.

- The native engine fails a read of another version than the requested one,
  and of an object with another size than in its manifest. v5 accepts both.
- v5 does not escape a percent sign in a key and asks for another object.
- A step without any successful operation fails the native engine. In v5 only
  the CLI notices.
- A listing that fails leaves an empty, uncommitted `verify-input.csv` in v5.
- The whitespace of completion records differs.

The containers use an internal network with a name of their own, which the
test removes. They can reach only this host.

## Mixed steps

```sh
python3 -B rust/tests/differential/mixed.py rust/target/debug/spt
```

This needs the same as the integrity test above. Each case of
[mixed.py](mixed.py) runs one script with both engines against the storage
server of [mixed.py](../mixed.py), which notes every request. For three cases
v5's own Go code generates the script, and one runs on two nodes. The test compares

- how many requests of each kind there were, which of the given objects were
  read and deleted, and what is left
- the files of each step, their columns and the rows for each operation
- the messages about the mix, and the reason why a step is refused.

Chance decides which objects are read. Where the queue of objects to delete
can run empty, it also decides the numbers. The test then checks that they
fit together. Differences on purpose:

- A native DELETE step writes `operation.lifecycle.csv`, as other steps do.
- `overall_completion_percent` is the progress of the whole step. In v5 it is
  that of one operation, which ends far below 100 with a count limit.
- For an items file without objects v5 has a general message, the native one
  names the operations that need them.

## Ranges of objects

```sh
python3 -B rust/tests/differential/ranges.py rust/target/debug/spt
```

Each case of [ranges.py](ranges.py) runs one script with both engines against
the storage server of [ranges.py](../ranges.py), which gives both the same
wrong answers. The test compares the requested ranges, the files and rows as in
the tests above, and all columns of `range.read.csv`. The cases cover random and
fixed ranges, objects that are too small, every kind of wrong reply, retries,
repeated lists, a pipeline, two workers and refused settings.

These differences are intended: `worker_id` is a number, a step without any
success fails, and `selected` does not count objects that v5 has queued to read
them again.

## Pipelines, weighted steps and deletes

```sh
python3 -B rust/tests/differential/stages.py rust/target/debug/spt
python3 -B rust/tests/differential/deletes.py rust/target/debug/spt
```

[stages.py](stages.py) compares the files, rows and requests of steps with several
loads and of steps that take a manifest. [deletes.py](deletes.py) compares
standalone deletes with all their evidence files, for scripts of its own and for
those that v5's Go code generates. The [guide](../../README.md) lists the intended
differences of both.

## Endpoint selection

```sh
python3 -B rust/tests/differential/endpoints.py rust/target/debug/spt
```

The endpoints of [endpoints.py](endpoints.py) are ports of one server, which
verifies the signature of each request. The test compares the order of the
endpoints, `Host` headers, connections, lookups, and the lines that each load
writes at its start and its end. It also answers lookups with errors, leaves one
endpoint without a server, and checks the reasons for refused settings.

- The bucket check of v5 takes the first turn of each load and is in its summary.
- v5 closes every connection on which an operation failed.

## Several buckets

```sh
python3 -B rust/tests/differential/buckets.py rust/target/debug/spt
```

Both engines of [buckets.py](buckets.py) name new objects with the same seed. The test
compares the bucket of every object, which buckets each engine looks at and creates,
what it says about them, the counts of each bucket, and the reasons for refused
settings. The order and the number of the looks differ on purpose: v5 follows the order
of first use, and the native engine looks first at the buckets that it does not create.

If the shared path of a pipeline is an expression, v5 knows the buckets of the loads that
create objects only. Its other loads have one row for all buckets, so no case compares
them.

## Checksums, tags and versions

```sh
python3 -B rust/tests/differential/options.py rust/target/debug/spt
```

[options.py](options.py) compares the headers, queries and bodies of all requests, the
names in the lists of objects, and what each engine says about the versioning of a
bucket. The server calculates each signature and checksum itself. The intended
differences are in the [guide](../../README.md#use-checksums-tags-and-versions). Steps
with [expressions](../../README.md#headers-and-arguments-that-change) run with one lane,
as v5 can give a value to two requests at once. Which of two headers with the same text gets
the first value is up to a hash map in v5. Tags are
sent in the order of their names, requests without content say so with
`Content-Length: 0`, and the one that turns on versioning has a digest.

## Objects in parts

```sh
python3 -B rust/tests/differential/multipart.py rust/target/debug/spt
```

[multipart.py](multipart.py) compares the requests for parts with their headers, the
objects that the server puts together, and the rows about uploads, also after failures.
Names and times are left out. The intended differences are in the
[guide](../../README.md#store-and-read-objects-in-parts). No case stops a step early,
because v5 then leaves uploads open.

## Found objects, copies and names that change

```sh
python3 -B rust/tests/differential/copies.py rust/target/debug/spt
```

[copies.py](copies.py) compares which objects each engine finds in a bucket, the sources and places of
copies, the item lists, the warnings, and the objects that are left. Names with values of chance are
compared without those. The intended differences are in the
[guide](../../README.md#find-objects-copy-them-and-name-them). `files.py` does the same for directories.

## Rows about each request

```sh
python3 -B rust/tests/differential/traces.py rust/target/debug/spt
```

[traces.py](traces.py) compares `op.trace.csv`: a row for each request with its object, operation, status
and size, and which of its times are there, for all kinds of loads, drivers and failures. Its first lines say which
rows of v5 are different on purpose.

## Listings

```sh
python3 -B rust/tests/differential/lists.py rust/target/debug/spt
```

[lists.py](lists.py) compares the queries of all requests, the counts, and what each
engine says about the groups into which it divides the names. v5 looks at a count limit
from time to time and asks for more pages in the meantime, so only one case has such a
limit. The [guide](../../README.md#measure-listings) lists the other differences.

## Files

```sh
python3 -B rust/tests/differential/files.py rust/target/debug/spt
```

[files.py](files.py) has both engines create, read and delete files with the same script, and
compares the names and contents of what is left, the lists and the counts. The
[guide](../../README.md#create-read-and-delete-files) lists the differences.

## The AWS SDK

```sh
python3 -B rust/tests/differential/aws.py rust/target/debug/spt
```

[aws.py](aws.py) runs steps with `storage.driver.type=s3-aws` in both engines. Two SDKs never
send the same headers, so it compares the objects, versions and tags that are asked for, the
kinds of checksums, the parts of uploads, and the results. The
[guide](../../README.md#send-requests-with-the-aws-sdk) lists the differences. v5 reads the
size of an object with HEAD and then asks for ranges, which count as one read here.

## Tables

```sh
python3 -B rust/tests/differential/tables.py rust/target/debug/spt
```

[tables.py](tables.py) has both engines create and fill tables with the same script in a small
service of this host, and compares what they ask of it, the columns of the tables and the
counts. The [guide](../../README.md#measure-tables-in-s3-tables) lists the differences. The
table of v5 has one file whatever was written, which the comparison expects.
[iceberg.py](../iceberg.py) has PyIceberg read the tables of the native binary.

## Scripts

```sh
python3 -B rust/tests/differential/language.py rust/target/debug/spt
```

[language.py](language.py) runs the same scripts with both engines. Their steps run at the same
time, one after the other, until the script or its end stops them, or beside a program. A script
checks what each call returns. Both have to leave the same files with the same rows, apart from
numbers that only time decides. The [guide](../../README.md#run-steps-at-the-same-time) lists
the differences.

## Workloads for comparisons of speed

```sh
cargo build --manifest-path rust/Cargo.toml --locked --release -p spt-bakeoff-stub
python3 -B rust/tests/differential/workloads.py rust/target/debug/spt rust/target/release/spt-bakeoff-stub
```

[workloads.py](workloads.py) defines steps for comparisons of the speed of both engines, such as
mixed steps, pipelines, ranges, uploads in parts, deletes and listings. Here they run for some
seconds each against a target in memory. The results have to show the kinds, shares, rate, bytes
and threads that the workload names, without failures, and the target has to have counted the
requests that these operations need, by their methods and addresses. Nothing here measures speed.
