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
