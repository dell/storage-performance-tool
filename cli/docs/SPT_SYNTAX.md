# spt CLI Syntax Reference

This document covers the CLI syntax for `spt`, a Go-based tool for benchmarking S3-compatible storage using the SPT engine.

The command structure follows the `docker` CLI pattern (`command subcommand [options]`) for familiarity and clear separation of concerns.

## Main Commands

- `spt run <workload>`: Execute a benchmark test.
- `spt replay`: Replay archived SPT or legacy Mongoose workload artifacts against a current S3 target.
- `spt verify`: Validate nodes for distributed testing infrastructure readiness.
- `spt status`: Inspect live readiness and metrics snapshots for running nodes.
- `spt update`: Check for and install newer SPT CLI releases.
- `spt results`: *(Stub — not yet implemented)* Manage past benchmark results.
- `spt version`: Print build metadata (version, commit, build date).

---

## Global Flags

These flags are available on all commands:

| Flag | Default | Description |
|------|---------|-------------|
| `--debug` | `false` | Run in debug mode (alias for `--log-level debug`) |
| `--log-level` | `info` | Log level: `debug`, `info`, `warn`, `error` |
| `--log-file` | `spt.log` | Log file path |
| `--log-append` | `false` | Append to existing log file instead of overwriting |

---

## Environment and .env

On startup, spt loads environment variables from `$HOME/.env` and then from `./.env` if present using the `godotenv` library. Existing OS environment variables are not overridden, and the local `./.env` takes precedence over `$HOME/.env` for variables not already present in the OS environment.

You can use these variables to avoid repeating sensitive or commonly used parameters:

- **S3 connection:** `S3_ENDPOINTS` (CSV) or `S3_ENDPOINT` (single), `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKETS` (CSV, as `--buckets`) or `S3_BUCKET` (single)
- **Authentication:** `S3_AUTH_VERSION` (set to `2` only for legacy targets; default `4`)
- **Hosts:** `HOSTS` (comma-separated list of `[user@]host`)
- **NICs:** `SPT_INTERFACES` (each engine's NIC set, as `--interfaces`), `SPT_HOST_INTERFACES` (a host's own value, as `--host-interfaces`, with `;` between hosts)
- **Workload:** `THREADS` (parallel client threads)
- **Docker:** `SPT_SKIP_IMAGE_PULL` (skip pulling the engine image when it is present locally; a missing non-dev image is still pulled, as `--skip-image-pull`)
- **Engine tuning:** `SPT_SERVICE_THREADS` (virtual-thread carrier parallelism)
- **Multipart upload:** `SPT_PART_SIZE` (part size, e.g. `64MB`)
- **Checksum:** `SPT_CHECKSUM` (algorithm: `crc32`, `crc32c`, `sha1`, `sha256`, `crc64-nvme`)
- **Integrity qualification:** `SPT_DEFER_VERIFICATION` (true/false), `SPT_INTEGRITY_MAX_CONSOLE_FAILURES`, `SPT_INTEGRITY_RUNTIME_IDENTITY_TIER` (`image` or `payload`)
- **Data shaping:** `SPT_OBJECT_DATA_COMPRESSIBILITY` (0-100, default 0), `SPT_OBJECT_DATA_DEDUPABLE` (true/false, default true), `SPT_OBJECT_DATA_DEDUPE_RATIO` (N or N:1, 0 is off), `SPT_OBJECT_DATA_DEDUPE_UNIT` (default 128KiB), `SPT_OBJECT_DATA_DEDUPE_SALT` (decimal or 0x hex)
- **Storage driver:** `SPT_S3_DRIVER` (driver backend: `default`, `aws`, `rdma`)
- **RDMA:** `SPT_RDMA`, `RDMA_LOCAL_IP`, `RDMA_DEVICE`, `RDMA_LOG_LEVEL`, `RDMA_THRESHOLD_BYTES`, `RDMA_TIMEOUT_MS`, `RDMA_FALLBACK_ENABLED`, `RDMA_ALLOW_MISSING_BYTES_HEADER`, `RDMA_BUFFER_POOL`, `RDMA_COPY_THREADS`

Variable expansion: use `$VAR` or `${VAR}`. Command substitutions like `$(pwd)` are not supported; use `$PWD` instead.

**Precedence:** CLI flags > OS environment > `./.env` > `$HOME/.env` > built-in defaults. For endpoints specifically: `--endpoints` > `S3_ENDPOINTS` > `S3_ENDPOINT`. For target buckets: `--buckets` or `--buckets-file` ignores both variables; `--bucket` or `--bucket-count` ignores `S3_BUCKETS`, and `S3_BUCKET` still supplies a missing `--bucket`; with no bucket flag, `S3_BUCKETS` wins over `S3_BUCKET`, and spt prints a line saying so when both are set. `spt replay` reads only `S3_BUCKET`.

---

## Exit Codes

| Exit code | Meaning |
|-----------|---------|
| `0` | Success |
| `1` | A run, verification, status, replay or file failure, or a value only the engine checks |
| `2` | Argument error: an unknown command or flag, a missing or bad flag value, or a conflicting combination of flags. Nothing ran |
| `10` | `update --check`: a newer release is available |
| `20` | Integrity corruption found by verification |

An environment variable or `.env` entry that stands in for a flag exits `2` like the flag. A bad bucket name from `--buckets` or `S3_BUCKETS` exits `2`; a `--buckets-file` that cannot be read or holds bad names exits `1`. One exception: `spt completion` with a shell it doesn't know prints its help and exits `0`.

## Core Command: `spt run`

The `run` command executes a benchmark. Its structure is `spt run <type> [options]`, where `<type>` is a mandatory argument specifying the workload.

### Workload Types

| Type | Status | Description |
|------|--------|-------------|
| `write` | Implemented | Create objects to measure ingest performance |
| `list` | Implemented | Enumerate existing objects and report listing throughput |
| `read` | Implemented | Read pre-existing objects to measure read performance |
| `write-verify` | Implemented | Write objects with persisted SHA-256 metadata, then verify every successful write now or defer readback |
| `read-verify` | Implemented | Independently verify v1 metadata objects selected by LIST or `--items-file` |
| `mock` | Implemented | Exercise the CLI with in-memory drivers (no S3 required) |
| `tables` | Implemented | Benchmark S3 Tables (Iceberg) operations — see [S3_TABLES.md](S3_TABLES.md) |
| `mixed` | Implemented | Run a weighted mix of GET, PUT, DELETE, and STAT operations concurrently |
| `delete` | Implemented | Measure single-object or batched object deletion against a frozen inventory — see [S3_DELETE.md](S3_DELETE.md) |

### Options (Flags)

Flags are grouped by function for clarity.

#### 1. Target Connection Options

Required for S3 workloads, optional/ignored for `mock`.

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--endpoints` | `-e` | *(required)* | One or more S3 endpoint URLs (comma-separated or repeatable) |
| `--region` | | *(engine selection)* | AWS region for S3 requests (env `S3_REGION`); passed to engine YAML `storage.region`. Empty or omitted uses the region of a standard AWS endpoint, else `us-east-1`. See [Target Buckets](TARGET_BUCKETS.md#region) |
| `--bucket-metrics` | | `true` | Record per-bucket counts and timings for a step with more than one target bucket, in `metrics.bucket.total.csv` and `metrics.bucket.steady.total.csv`. `false` records and writes none of them. See [TARGET_BUCKETS.md](TARGET_BUCKETS.md#bucket-metrics). |
| `--provision-target-bucket` | | `true` | Create a missing target bucket before the phase that writes the run's objects. `false` still checks that every target bucket exists and is accessible. Never clears or deletes a bucket. See [Target Buckets](TARGET_BUCKETS.md) |
| `--access-key` | `-a` | *(required)* | S3 access key credential |
| `--secret-key` | `-s` | *(required)* | S3 secret key credential |
| `--bucket` | `-b` | *(required unless a list names the buckets)* | Target bucket to use for the test. In explicit-manifest DELETE mode it is an optional safety assertion checked against every source row, recommended for a saved items file; omit it to permit multiple buckets |
| `--bucket-count` | | `1` | Spread the run's new objects over `N` buckets `<bucket>-0` ... `<bucket>-<N-1>` (1 to 1000). Existing objects keep the bucket their items file records. For `write`, `write-verify`, seeded `read`, seeded `delete` (with `--delete-batch-size=1`) and `mixed`. See [Target Buckets](TARGET_BUCKETS.md#bucket-sets) |
| `--buckets` | | from `S3_BUCKETS` | Spread the run's new objects over these buckets, comma-separated or repeated (1 to 1000), used as written and in this order. Missing ones are created unless `--provision-target-bucket=false`. Excludes `--bucket`, `--bucket-count` (even `1`) and `--buckets-file`. One name is the same as `--bucket NAME`; two or more allow the workloads of `--bucket-count`. See [Bucket lists](TARGET_BUCKETS.md#bucket-lists) |
| `--buckets-file` | | | Read the `--buckets` names from a regular file, one per line; blank lines and lines starting with `#` are ignored. Same rules and exclusions as `--buckets` |
| `--prefix` | | `""` | Literal generated-key prefix for `write` and `write-verify`; owned namespace root for seeded DELETE; listing constraint for `list` and LIST-based `read-verify`; rejected for `read`, `mixed`, `mock`, and `tables` |
| `--auth-version` | | `4` | S3 signature version (`2` or `4`) |
| `--slice-endpoints` | | `false` | Partition endpoints across nodes in distributed runs |
| `--endpoint-selection` | | `default` | Connect destination per S3 request attempt: `default`, `round-robin` over the `--endpoints` IPv4 addresses, or `per-request-dns` for the single `--endpoints` hostname. Netty S3 driver only. See [Endpoint Selection](ENDPOINT_SELECTION.md) |
| `--endpoint-hostname` | | *(none)* | Round robin: hostname used for HTTP Host, request signing and TLS SNI |
| `--dns-server` | | *(host DNS configuration)* | Per-request DNS: `IPv4[:port]` DNS server queried without fallback |
| `--dns-timeout` | | `5s` | Per-request DNS: total deadline of one lookup |
| `--endpoint-connect-timeout` | | `30s` | Round robin and per-request DNS: TCP connect deadline |

For `write`, the key is `<prefix><shard-directory>/<object-id>` when sharding is enabled,
or `<prefix><object-id>` with `--prefix-shards 0`. The prefix is literal: use `quickstart/`
for `quickstart/s0000000/<id>`, or `quickstart-` for `quickstart-s0000000/<id>`.
No separator is inserted automatically. Saved item lists retain complete object identities;
`read --items-file` and write cleanup use those identities without prepending the prefix again.
`write --save-items --cleanup` keeps the created-item manifest in the results even after the
objects have been removed; those entries therefore no longer refer to readable objects.

#### 2. Workload Definition Options

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--threads` | `-t` | `1` | Concurrent in-flight operations (connections) per engine; does not change Netty event-loop threads (override with `--engine-override storage.driver.threads=N`; see [Event Loops](EVENT_LOOPS.md#when-to-set-it)) |
| `--object-size` | `-o` | `""` | Size of each generated object (e.g., `1MiB`, `256KiB`, `4GiB`; legacy `MB`, `KB`, and `GB` remain accepted as 1024-based aliases). Seeded DELETE resolves an omitted value explicitly to `1KiB`; ignored for `list` and manifest DELETE. `read --items-file` takes each object's size from the file: with this flag omitted, the summary shows the measured average, such as `64.00 KiB avg`, or `—` for a partial READ (`--range-size`) or a READ with no successes, and with it, the summary shows the given value |
| `--part-size` | | `""` | Enable multipart upload with the given part size (e.g., `5MiB`, `64MiB`, `256MiB`; legacy `MB` remains accepted as a 1024-based alias). Applies to `write`, the CREATE phase of `write-verify`, and both phases of a seeded `read`, whose read phase splits each larger object into parallel range GETs ([notes](#multipart-upload-write)) |
| `--mpu-concurrent-objects` | | `0` | Max multipart uploads in flight, or split reads being started (`0` = derived from `--threads`). Requires `--part-size` |
| `--mpu-concurrent-parts` | | `0` | Max concurrent parts or ranges in flight per multipart upload or split read (`0` = derived from `--threads`). Requires `--part-size` |
| `--object-count` | `-n` | `0` | Fixed number of objects to process. Seeded DELETE creates and selects exactly this many global identities (`0` resolves to 2,500 in finite default mode). With `read-verify --versions=all`, caps canonical version identities rather than distinct keys. In manifest or existing-prefix DELETE, it caps the globally sorted, de-duplicated object selection rather than DELETE requests (`0` means all discovered identities) |
| `--duration` | `-d` | `""` | Fixed time duration (e.g., `5m`, `1h`). Standalone DELETE requires enough finite live inventory to remain schedulable for the full interval |
| `--prefix-shards` | | `-1` | Prefix directories for generated write, write-verify, mixed, and seeded-read object keys. `-1` derives the count from aggregate configured concurrency, `0` disables sharding, and a positive value selects an exact count |
| `--range-size` | | `""` | Opt-in single-range READ length, e.g. `64KiB`; positive, Netty S3 only |
| `--range-offset` | | `""` | Fixed byte offset, including `0`; omitted selects a random offset from inventory size. Requires `--range-size` |
| `--range-align` | | `""` | Alignment in bytes or binary units; omitted, `0`, and `1` mean byte alignment. Fixed offsets must be divisible by effective alignment. Requires `--range-size`; positive `--part-size` conflicts |
| `--seed-objects` | | `2500` | Objects to pre-create for `read` benchmarks and duration-based standalone DELETE |
| `--checksum` | | `""` | Enable S3 checksum validation with the specified algorithm: `crc32`, `crc32c`, `sha1`, `sha256`, `crc64-nvme`. Omit to disable checksums. When set with `--part-size`, checksums are applied per part. (env: `SPT_CHECKSUM`) |
| `--object-data-compressibility` | | `0` | Target compressibility percentage for generated object data (0-100). Each 4KB chunk is split into random and zero-filled portions. 0 = fully random, 100 = fully compressible. (env: `SPT_OBJECT_DATA_COMPRESSIBILITY`) |
| `--object-data-dedupable` | | `true` | Whether generated data remains dedupe-friendly. Set `false` to stamp every 4KB with a 16-byte object-id + offset header that practically eliminates inline deduplication. Incompatible with file-based data input. (env: `SPT_OBJECT_DATA_DEDUPABLE`) |
| `--object-data-dedupe-ratio` | | `0` | Target dedupe ratio R, as `N` or `N:1` from 1 to 10000; `0` is off and cancels an env ratio. Generated data has dedupe ratio R at block sizes that divide the unit (see [Target dedupe ratio](#target-dedupe-ratio)). Not with an explicit `--object-data-dedupable`. (env: `SPT_OBJECT_DATA_DEDUPE_RATIO`) |
| `--object-data-dedupe-unit` | | `128KiB` | Dedupe block unit U: a power of two from 4KiB, such as `128KiB` or `4MiB`. Needs an active ratio. (env: `SPT_OBJECT_DATA_DEDUPE_UNIT`) |
| `--object-data-dedupe-salt` | | drawn at random | Run salt, as an unsigned 64-bit decimal or `0x`/`0X` hex. Needs an active ratio. Give the same salt, with the same object names and sizes, to reproduce the bytes. A salt of 0 is refused; omit the flag to draw one. (env: `SPT_OBJECT_DATA_DEDUPE_SALT`) |
| `--save-items` | | `false` | Save `items.csv` listing created objects (`write` only) |
| `--items-file` | | `""` | Path to an item manifest for `read`, a canonical manifest for `read-verify`, or, for explicit-manifest DELETE, a canonical manifest or the `items.csv` an S3 `write --save-items` saved (current-key deletes; see [S3 DELETE](S3_DELETE.md#saved-s3-items-file)). Omit it for owned seeded DELETE; mutually exclusive with `--delete-existing` |
| `--delete-batch-size` | | `100` | Standalone DELETE canonical identities per logical request (`1` through `1000`); multi-bucket manifests require `1` |
| `--delete-existing` | | `false` | Destructive DELETE opt-in: discover and freeze current keys under the exact `--bucket` and explicitly supplied `--prefix` before timing |
| `--allow-empty-prefix` | | `false` | Second destructive opt-in required with `--delete-existing --prefix=''` to select an entire bucket; a prompt cannot replace it |
| `--max-failed-objects` | | `100000` | Standalone DELETE operational failed-object budget. Permits exactly this many failed targets and trips only when the global count is greater; zero is strict. Mutually exclusive with `--max-failure-percent` |
| `--max-failure-percent` | | *(unset)* | Alternative cumulative operational failed-object percentage, inclusive from 0 through 100. Zero is enforced immediately; positive values are evaluated after the grace period and at completion |
| `--failure-budget-grace` | | `30s` | Measured-phase delay before evaluating a positive `--max-failure-percent`; whole seconds only, and an explicit value is accepted only with a positive percentage budget |
| `--validate-inventory` | | `false` | Standalone DELETE only. Require every selected current-key or exact-version identity to be present before timing; also enables post-verification unless `--verify=false` is explicit |
| `--verify` | | `false` | Standalone DELETE only. Verify the full frozen inventory after DELETE drain; by itself it does not enable pre-validation |
| `--verification-timeout` | | `30s` | Independent positive whole-millisecond settle timeout for each enabled DELETE validation or verification phase |
| `--allow-empty-selection` | | `false` | `read-verify` only. Allow a clean empty discovery/input selection to succeed |
| `--defer-verification` | | `false` | `write-verify` only. Stop after durable, nonempty CREATE evidence and preserve `written.csv` for later `read-verify`; incompatible with `--cleanup` (env: `SPT_DEFER_VERIFICATION`) |
| `--versions` | | `current` | `read-verify` bucket/prefix discovery only. `current` uses ordinary object listing; `all` uses `ListObjectVersions`, preserves exact version IDs, and excludes delete markers. Omit with `--items-file` |
| `--integrity-max-console-failures` | | `20` | Verification only. Maximum corruption samples printed to the console (`0` suppresses samples; env: `SPT_INTEGRITY_MAX_CONSOLE_FAILURES`) |
| `--shuffle` | | `false` | `read` only. Shuffle items within each fetched read batch before issuing reads |
| `--shuffle-batch-size` | | `0` | `read` only. Batch size override used with `--shuffle` (`0` = bounded default `512000`, max `1000000`) |
| `--random-objects` | | `false` | `read` only. Pick each read's object uniformly at random, with replacement, from the engine's share of the item list instead of reading it in order. Can't be combined with `--shuffle`. See [Read Objects at Random](#read-objects-at-random) |

*Typically specify either `--object-count` or `--duration`, not both.*

`write-verify` accepts a finite object count or duration for its CREATE phase,
then verifies every successful write once by default. With
`--defer-verification`, it ends after committing the successful-write manifest;
use that run's `written.csv` as a later `read-verify --items-file`. Deferred mode
does not permit `--cleanup`. `read-verify` is always finite and never deletes
objects: `--object-count` caps its deterministic discovery selection and
`--items-file` bypasses discovery. Verification workloads do not support
`--attach-existing`; both require automatic result collection. See
[S3_INTEGRITY.md](S3_INTEGRITY.md) for metadata, artifacts, resumability, empty
selection behavior, and exit codes `0`, `1`, `2`, and `20`.

For fixed/random partial READ examples, supported combinations, count/retry
semantics, and `range.read.csv`, see [Partial-object READs](PARTIAL_READS.md).
Range policy applies only to the READ phase; seed and cleanup operate on whole
objects. Use the public range flags rather than global range-policy overrides.

#### Count and duration DELETE contract

The public `delete` command has three finite-inventory source modes. With no external
source-selection flag, seeded mode is selected. It writes
only beneath `spt-delete-<run-id>/`, or `<prefix-root>/spt-delete-<run-id>/` when
`--prefix` is supplied. The prefix is therefore a seed namespace root and never an
existing-data selection opt-in. With neither count nor duration, seeded mode creates
and selects exactly 2,500 objects. `--object-count=N` creates and selects exactly N
global identities. A duration run instead uses `--seed-objects=N`, also defaulting to
2,500; there is no automatic calibration. An omitted size resolves explicitly to 1 KiB.
When the requested count is smaller than the configured load-step node count,
the seed phase activates only enough slices to give every participant a positive
share; the shares still sum to exactly N. The timed DELETE phase may use all
configured nodes because its finite manifest slicing represents empty shares safely.

The seed CREATE step writes a canonical `written.csv` from successful PUT results.
Each nonempty version returned by PUT is frozen for exact-version DELETE; a missing
returned version records current-key semantics. The timed DELETE step requires the
CREATE step's matching completion evidence and reads only that frozen manifest—it
never regenerates names. A seed operation failure, unavailable terminal failure
count, or frozen record count different from the requested count fails the seed step
before DELETE configuration or I/O begins. Seed and DELETE remain distinct steps, so
seed elapsed time, PUT latency, and PUT throughput do not enter DELETE measurements.

An inventory below `threads * delete-batch-size` is valid but cannot fill one complete
concurrency wave. The CLI emits one bounded warning and reports
`floor(objects / (threads * batch-size))` as the maximum number of full request waves.
SPT does not increase the inventory automatically. `--cleanup` remains false by default and is
accepted only for this SPT-owned seeded source. Explicit-manifest and existing-prefix modes reject
it before orchestration side effects.

When requested, cleanup is a distinct best-effort phase after post-verification, or directly after
the timed DELETE drain when verification is disabled. It also runs after an operational
failure-budget stop. Before cleanup begins, the measured DELETE step commits its canonical residual
`items.csv`: failed, unattempted, unresolved, still-present, or verification-inconclusive identities
as applicable. The cleanup step consumes exactly those current-key or exact-version identities by
the legacy single-object DELETE path; deleting an identity already absent is idempotent. Seed PUT
metrics, measured DELETE request/object metrics, and cleanup metrics/errors remain separate.
Cleanup duration is appended only to cleanup and total-wall reporting, never to DELETE request
latency, duration, or rate denominators. A partial or failed cleanup is reported once by the
scenario finalizer but cannot alter the measured benchmark verdict or exit code. Cleanup never
rewrites `written.csv` or the pre-cleanup residual, leaving the original seed inventory, measured
recovery inventory, and cleanup outcome independently inspectable in stored results.

Explicit-manifest mode is selected by `--items-file`.

Explicit-manifest DELETE consumes a frozen CSV with the
exact header `bucket,key,size,version_id`. Normal CSV quoting is required, so keys containing commas
remain one field; `size` is a non-negative integer and `version_id` may be empty or name an exact
version. Before orchestration, the CLI rejects malformed rows, an empty selection, identical
identities with conflicting sizes, and any row that violates an optional `--bucket` assertion.
Identical canonical identities with the same size collapse to one record.

A file without that header is read as the `items.csv` an S3 `write --save-items` saved: each row
`/<bucket>/<key>,<hex offset>,<size>,<layer>/<mask>` becomes the current-key row
`<bucket>,<key>,<size>,`, and the rest of this section applies unchanged. It deletes current keys
only, so a versioned bucket keeps its data versions and gets delete markers. A row that can't be
mapped safely to one object, such as a name without a leading `/`, a `~` anywhere in the key, a `%`
or `+` anywhere in the name or a comma in the key, refuses the whole file with its line number. Pass
`--bucket` (the first path segment of the saved names) as a check, and
`--validate-inventory` to check that the rows name real objects; `--verify` does not catch wrong
keys. See [S3 DELETE](S3_DELETE.md#saved-s3-items-file).

The private staged manifest is sorted by canonical identity, then `--object-count` selects the
global prefix (`0` means all). The CLI records source, unique, and selected counts plus the staged
SHA-256 completion evidence, and reports that canonical order may differ from another tool's input
order. A multi-bucket input must use `--delete-batch-size=1`, and each engine then takes one object per
bucket in turn, so all the buckets are deleted from at once; same-bucket input may use batching or
single-object requests. Duration mode consumes this frozen inventory without recycling and is invalid
if the inventory exhausts before the requested deadline. Explicit-manifest mode rejects `--prefix`
and `--cleanup`. A failed
validation or staging attempt stops before container/remote orchestration, and the private staging
directory is removed.

Existing-prefix mode is selected only by `--delete-existing` and is mutually exclusive with
`--items-file`. Its command shape is deliberately explicit:

```bash
spt run delete --endpoints https://s3.example.com \
  --access-key "$S3_ACCESS_KEY" --secret-key "$S3_SECRET_KEY" \
  --bucket exact-bucket --prefix exact/root/ --delete-existing --object-count 1000
```

`--bucket` and an explicitly supplied `--prefix` are mandatory. The prefix must be nonempty by
default. Intentional whole-bucket deletion requires all three destructive scope tokens:
`--delete-existing --prefix='' --allow-empty-prefix`; SPT never replaces either opt-in with an
interactive confirmation. A destructive prefix beginning with `/` is rejected because the S3
drivers remove that separator before LIST. A prefix without `--delete-existing` remains only the
seeded namespace root described above and does not activate discovery.

The first engine step performs completeness-preserving current-version LIST, freezes canonical
current-key identities, then applies `--object-count` globally (`0` selects all). It commits
source/unique/selected counts, a SHA-256 selection hash, and LIST-step provenance before the second
step can start. Empty discovery and any delimiter shard or response identity outside the immutable
requested prefix are fatal; incomplete node artifacts are removed, and `--allow-empty-selection`
cannot permit DELETE I/O. Distributed discovery proves one immutable engine identity across every
worker before startup. LIST
has separate setup metrics and its duration is excluded from DELETE request latency, duration, and
throughput. Duration mode consumes this frozen current-key inventory without recycling and is invalid
if it exhausts before the requested deadline. Existing-prefix mode rejects
`--versions=all`, delete-marker selection, and `--cleanup`. Keep the exact namespace
quiescent for the entire run: a concurrent writer can replace a frozen current-key identity before
the timed DELETE reaches it.

Inventory validation and absence verification are optional and operate on the complete frozen
selection, never a sample. Their flag truth table is:

| `--validate-inventory` | `--verify` | Pre-validation | Post-verification |
|---|---|---|---|
| omitted | omitted | off | off |
| omitted | true | off | on |
| true | omitted | on | on |
| true | false | on | off |
| true | true | on | on |

Each enabled phase makes one complete pass. Its independent `--verification-timeout` starts with
that pass; after the pass, unresolved probes are retried, and post-verification also retries
still-present identities until the phase deadline. A complete pass is never truncated merely to
meet the settle deadline, so a slow full inventory can make wall time exceed the configured timeout.
Strict pre-validation requires every selected identity to be present and stops before timed DELETE
admission on absent or unresolved input. When that happens with post-verification configured, the
post phase remains enabled but is reported as skipped: `pre_validation_complete=true`,
`post_verification_complete=false`, and `post_verification_skipped=true`. Its phase duration is
`null`, no post classifications are fabricated, and the residual inventory remains conservative.
For distributed runs, one slice's strict failure propagates this skipped-post state to every slice,
including slices whose local pre-validation passed, before shutdown or artifact finalization.

A manifest row without `version_id` uses a HEAD of the current object: older historical versions may
remain. A row with `version_id` HEADs that exact version: other versions may remain. Post-verification
joins every observation to its timed outcome. Accepted-and-absent is verified success;
accepted-and-present is a correctness failure; accepted-and-unresolved is both correctness and
inconclusive. Failed-and-present remains an operational failure and residual without a second
correctness failure. Failed-and-absent remains operationally failed but is removed from the residual.
Failed-and-unresolved remains operationally failed and uncertain. Unattempted identities retain their
own absent, present, or unresolved classifications and are never relabeled as correctness failures.
An operationally unresolved dispatched target likewise remains distinct from unattempted and is
cross-classified as absent, present, or probe-unresolved.
Operational failure-budget room cannot excuse validation, correctness, or inconclusive failures.

With post-verification, the pre-cleanup residual `items.csv` contains exactly selected identities
observed present or unresolved; identities observed absent are excluded regardless of their API
outcome. Without it, the residual remains conservative (failed, unresolved, and unattempted). Output
uses *accepted* for successful logical DELETE API outcomes. Only post-verification establishes
post-run absence, and without successful pre-validation even absence does not prove that this run
removed an object which existed beforehand.

Stored DELETE artifact sets use completion version 2 when verification evidence is available. The
additive `delete.verification.csv` v1 companion has one canonical `target_id`/`target_index` row for
every frozen selection identity and joins the operational outcome, pre/post observation, correctness,
inconclusive, and residual classifications. The existing DELETE totals, request trace, and target
reconciliation files remain schema v1. Stored artifact-set version 1 remains readable for runs made
before verification evidence existed, but it cannot substantiate enabled verification.

Count and duration are mutually exclusive. A duration run must retain enough live identities to
schedule logical DELETE requests until the deadline; early exhaustion invalidates the result and
seeded mode instructs the operator to increase `--seed-objects`. Stable auto-termination, recycle,
and engine retries remain incompatible, and no public DELETE request-rate control is exposed.
At the deadline the controller closes generator and driver admission across every local or
distributed input slice before permitting recovery on any slice. Generator-buffered and
driver-queued targets become unattempted. Actually dispatched requests drain for at most
`load.op.wait.limit` (30 seconds by default); their terminal outcomes and latency remain measured.
Dispatched targets without terminal results after the bound are unresolved and invalidate the run.
Slices drain through a bounded coordinator against one step-wide remaining-time budget, so the
bound is not multiplied by input count. It retains at most one lifecycle call per frozen input,
offers every input each phase, and does not duplicate blocked calls on cleanup retry. Each worker
compares source-monotonic exhaustion with its own scheduled deadline and retains only the semantic
verdict; the controller requires a reached-deadline verdict from every slice after admission closes.
Delayed, missing, or failed evidence cannot validate a run, and monotonic timestamps are never
compared across hosts. Before scheduling begins, every slice is initialized with admission held;
the controller prepares the same requested interval everywhere, then releases all ready slices in a
separate concurrent phase. Long worker
drains are started once and polled through short control-plane calls, so the 30-second drain remains
safe with the shipped 10-second RMI response timeout. Exhaustion at the deadline is valid.
Scheduled time and drain time are logged separately. `--threads` bounds concurrent logical DELETE
requests, not object targets within each request.

The controller enforces one global operational failed-object policy across all workers. The fixed
default is 100,000 failed DELETE targets—an object-unit default distinct from the deprecated legacy
failed-operation controls. The fixed boundary is inclusive. Percentage mode divides operational
failures by cumulative accepted-plus-operationally-failed target outcomes; zero is immediate,
positive values wait for grace during the run, and every value is reevaluated at completion.
Workers only publish counters, and missing terminal counters fail closed.

When a budget is exceeded, the same coordinated stop closes admission, recovers undispatched work,
and drains dispatched requests. Drain reconciliation can increase the final failed count beyond the
trigger, so output never describes the threshold as a hard cap. Only timed-phase operational target
failures consume budget. Setup, discovery, manifest, verification, protocol/correctness, and
unresolved failures retain separate fatal classifications. Cleanup failures are reported separately
and never change the standalone DELETE benchmark verdict or exit code. Output prominently reports
the selected policy and threshold, failed-object count, and observed percentage. Completed-cleanly and
completed-within-budget outcomes exit 0; failed or inconclusive outcomes exit nonzero. A 100%
budget still cannot validate zero fully successful requests or zero accepted objects.

### Standalone DELETE metric units and schema

The generic operation count/rate remains one logical DELETE API request. A full-success request is
one success; a partial or failed reconciliation is one failure. Additive JSON metrics schema v4
reports separate request (`attempted`, full-success, partial, failed, unresolved, requests/s) and
object (`selected`, attempted, accepted, failed, unattempted, unresolved, objects/s) units. Batch
detail uses the explicit `logical_api_requests` unit and includes configured size, observed
request/object totals, mean objects/request, full and
partial counts, and full-batch percentage. Version counts distinguish current-key and exact-version
targets; the deferred all-version/delete-marker mode is not exposed.

DELETE request/object rates divide cumulative attempted dispatches by the scheduled DELETE interval.
That interval starts at actual worker admission release, after setup and the controller barrier. A
count run ends it when the finite generator exhausts or admission closes; a duration run ends it at
the configured deadline (or an earlier admission close). Controller wait and the separately reported
drain interval do not enter either rate denominator.

Seed and discovery durations use monotonic clocks. Total wall time is one independently measured
monotonic interval from setup start through DELETE drain rather than a sum of named phases. It
therefore includes configuration, slicing, orchestration, inter-phase overhead, and the controller
admission barrier even though those intervals remain outside the request/object rate clock. The
boundary is epoch-aligned with a fixed per-runtime offset so distributed workers do not compare
private `System.nanoTime()` origins. Distributed participants must have synchronized system clocks
when their runtimes establish that offset. If clock skew makes the shared setup boundary appear to
be in a worker's future, that worker falls back to its local DELETE-step start instead of reporting a
negative interval. Skew in the other direction can conservatively enlarge total wall time. Neither
case changes the scheduled DELETE interval used by request/object rate denominators.

Per-node and aggregate views use the same fields and independent request/object completion.
Multi-bucket metrics contain selected, attempted, accepted, and failed counts for at most 100 named
buckets plus `__other__`; distributed slicing freezes one canonical retained-name set before any
slice is scattered, so the same bucket never splits between a named series and `__other__` across
workers. They never add bucket or per-object latency dimensions. Result identity is
`single` or `batch` plus configured batch size and `canonical` selection order, and unlike identities
cannot be combined. The top-level `delete_detail_expected=true` marker identifies standalone rows
whose detail is mandatory. Generic and cleanup DELETE rows with the marker false or absent remain
valid schema-v4 operation metrics without a `delete` block.

Fleet schema v4 leaves the existing `nodes_present` remote-address field unchanged and publishes
the current identity evidence separately as `contributors_present` (`local` plus fresh remote
contributors). The latter drives exact fleet timing comparison and duplicate/missing contributor
guards; headless output includes both representations. Local presentation normalizes the expected
set to exactly one `local` contributor. Once the engine reports terminal status, the CLI makes three
bounded attempts to capture and splice the controller-authoritative detailed DELETE result; a
persistent capture failure is returned as a run failure instead of completing with stale `running`
detail. A 404 without previously observed standalone DELETE detail remains the compatibility path
for engines that do not expose detailed metrics.

Request latency remains first request byte sent through first response byte received. Request
duration remains request formulation through the last response byte. Netty records the request
boundary from its first nonempty encoded (or TLS-encrypted) outbound buffer and the response boundary
from the first nonempty inbound transport buffer, before HTTP headers have been decoded. The AWS
adapter carries the operation through the SDK interceptor
into its HTTP client wrapper. A dedicated CRT connection-manager seam records native stream
`send-start` and `receive-start` timestamps for both header-only single DELETE and batched DELETE.
Publisher subscription, request-body delivery, signed-request handoff, and SDK-future completion are
not byte markers. Native `receive-start` marks response arrival, while the response-header callback
hands the response to the SDK and the response publisher's completion marks the last byte.
Transparent retries retain the first send
marker while replacing earlier response timing. A terminal failure without a completed response stream
therefore contributes neither stale latency nor fabricated duration. Authoritative
fleet timing therefore accepts only the available population, with
`0 <= latency samples <= duration samples <= terminal requests`; it never manufactures samples for
failed transport phases. Both retain p50, p90, p99, and p99.9. Object latency,
object size, data moved, bandwidth, and TTFB are N/A. Phase fields distinguish seed, discovery,
pre-validation, scheduled DELETE, drain, post-verification, cleanup, and total wall time; unavailable
phases remain unset rather than zero. Live JSON serializes an unmeasured phase as `null`; numeric
zero is reserved for an applicable interval actually measured as zero. Enabled validation and
verification report their measured phase durations. Schema v4's `verification` object reports the
flag state, phase completion/skipped state, timeout, pre-validation failures, aggregate
absent/present/unresolved observations,
accepted/failed/unattempted observation matrices, correctness and inconclusive failures, residual
count, causal notice, and removal-confirmed state. `accepted` is the required outcome term. When
verification is disabled, it describes a logical API result and does not confirm object removal.
Schema v4 removes or renames no schema v2/v3 field, so the existing TUI continues to
show logical request rate/count while safely ignoring additional detail.

The failure-policy observation is operationally failed objects divided by accepted plus
operationally failed objects. Protocol/correctness failures are reported as excluded failures and
do not enter that denominator. The controller owns `failure_policy.outcome`: live metrics use
`running`, and terminal metrics use `completed_cleanly`,
`completed_within_failure_budget`, or `failed`. Worker rows do not infer a fleet verdict; the
controller publishes its authoritative terminal outcome before results capture. The generic
`metrics.total.csv` layout remains unchanged and
request-based. Auto-results captures complete terminal schema-v4 DELETE detail into the existing
stored run-metadata model before engine shutdown, and the loader carries that model through aggregate
and rendered summaries. In the stored summary's `Performance by Phase` table, LIST success counts
are labeled as object identities and DELETE success counts are labeled as logical API requests;
other operation rows retain their established count presentation. Rate cells remain `objects/s` for
LIST and `ops/s` for DELETE. Auto-results also fetches the committed raw DELETE evidence set:
`delete.metrics.total.csv` v1, one-row-per-invocation `delete.requests.csv` v1,
per-target `delete.objects.csv` v1, selection-indexed `delete.verification.csv` v1, the pre-cleanup
residual `items.csv`, frozen `verify-input.csv` plus its provenance completion record, and the final
`delete.complete.json`. Current completion v2 records `verification_rows` and hashes that seven-file
evidence set. Completion v1 remains readable for pre-verification runs, hashes the original six
files, and cannot substantiate enabled inventory validation or post-verification.
The loader prefers DELETE totals v1 for request/object/batch detail while leaving ordinary and older
result sets compatible. It verifies every completion hash, selection source/unique/selected count,
producer identity, request link, target identity, and residual row before rendering recovery counts.
The request and batch unit is `logical_api_requests`; the object unit is `object_identities`.
Single/batch mode, configured batch size, and `canonical` selection order form the merge identity.
Missing or conflicting terminal evidence leaves the step incomplete; successfully fetched evidence
remains available for recovery and is never silently promoted to a complete result. The residual is
the conservative measured-phase inventory before optional cleanup, not the seed inventory, and is
safe to reuse as idempotent retry input. Capture accepts only the exact run cluster and expected
DELETE steps after their units, counters, timing populations, and terminal reconciliation validate.
A seeded run's cleanup step is not one of them. The engine drops a finished step's row about 20
seconds after the step ends, so the CLI also reads each DELETE step's final row while the run goes
on, under the same checks, and uses it when a long cleanup outlasts the row; a row still present at
the end is judged as it is then.
Distributed runs require the authoritative fleet view; only a declared single-node run may fall back
to its node view. Missing, duplicate, partial, stale, or malformed terminal rows fail the results
artifact and the DELETE command with the workload-failure exit code instead of silently storing
incomplete metrics; run metadata records the capture error and omits DELETE metrics.

### Standalone DELETE topology and recovery contract

Standalone DELETE uses three distinct command routes:

- No `--test-hosts`, or one local host, uses the local Docker/controller route. Only this route runs
  the controller's local API-port conflict check.
- One non-local host uses the remote orchestrator. It skips local Docker and controller-port
  preflight; that host runs the entry engine and owns the API used for submission and results.
- Two or more hosts use the distributed entry/worker route. The first ready host is the entry and
  every other ready host is an additional worker. The command never falls back to the local runner.

Seeded output, an explicit manifest, or guarded existing-prefix discovery is canonicalized and
frozen before the timed DELETE step. The entry scatters the frozen input with one persistent
round-robin position across input read boundaries, so each nonempty identity has exactly one owner.
Workers assemble batches locally. A worker may therefore emit a partial tail even when the global
selected count is divisible by the configured batch size; request and object totals are always
aggregated from terminal worker evidence and are never derived from the global count.

Guarded existing-prefix deletion performs immutable image inspection after hosts connect and before
the launcher or auto-results monitor starts. `--integrity-runtime-identity-tier=image` requires one
image ID across the execution participants; `payload` additionally requires the same canonical
`/opt/spt` hash. A mismatch stops before destructive discovery or DELETE submission. Release or
comparison evidence should also record the CLI identity, immutable image reference/ID, and payload
identity described by the repository's distributed image gate.

The controller is the only failure-policy authority. Every worker publishes terminal request and
object counters; the controller aggregates them, closes admission on deadline or budget breach, and
drains already-dispatched requests within the shared bound. Missing, duplicate, conflicting, or
non-reconciling contributors fail closed. Worker-local percentage decisions are not accepted, and a
budget-triggered drain may honestly finish above the configured threshold.

Aggregate and per-node schema-v4 metrics retain the stable contributor and request identities used
by `delete.requests.csv` and `delete.objects.csv`. The entry validates every node artifact and
publishes canonical totals, selection evidence, traces, reconciliation rows, and the pre-cleanup
residual exactly once. `delete.complete.json` is the commit record. If cancellation, entry/worker
failure, verification timeout, or cleanup failure prevents that commit, retain the fetched source
files and `items.csv` as recovery evidence, but do not present them as a complete benchmark. Cleanup
runs after evidence is frozen and cannot rewrite the measured verdict or residual inventory.

All-version discovery requires the target's list-version permission
(`s3:ListBucketVersions` in AWS IAM). Authorization failure is fatal and never
falls back to current-version discovery. SPT follows version pagination,
de-duplicates exact `(bucket,key,version_id)` identities, and excludes and
reports delete markers. For completeness, this version LIST phase uses one
serialized exact-prefix stream; `--threads` controls the later verification GETs,
not discovery LIST concurrency. Use a quiescent prefix because version pagination
is not a snapshot of concurrent mutations. Unversioned-bucket results are target-specific;
see [S3_INTEGRITY.md](S3_INTEGRITY.md).

**`--save-items` / `--items-file` workflow:** By default, `read` workloads seed their own objects via an internal write phase. When you need independent control over the write and read phases (different concurrency, duration, or to reuse a data set across multiple reads), use `--save-items` on a `write` run to persist the object list, then pass the resulting `items.csv` to a `read` run via `--items-file`. See [Write-Then-Read Workflow](#write-then-read-workflow) below for examples.

Read steps reuse successful items once the input runs out. To read each input row at most once, set `--engine-override load.op.recycle.mode=false`. This applies to seeded reads and `--items-file` reads. If the input runs out first, the read step can finish before the requested duration or count.

**`--shuffle` / `--shuffle-batch-size` behavior:** These flags apply only to `read` workloads and only affect the `ReadLoad` phase. `--shuffle` enables engine-side item shuffling within each fetched batch. `--shuffle-batch-size` requires `--shuffle`, uses the bounded default when omitted, and is capped to avoid large buffer growth in seed/scatter/cleanup paths.

**`--prefix-shards` behavior:** SPT normally places generated object keys into
fixed-width prefix directories so namespace work can be distributed across the
target. In automatic mode, the shard count is the configured threads per
worker multiplied by the number of configured workers. A local run with
`--threads 16` therefore uses 16 shards, while three `--test-hosts` at the same
thread count use 48. This is configured aggregate concurrency: `--min-hosts`
does not reduce the value if fewer hosts eventually connect. The generated
directories are named `s0000000/`,
`s0000001/`, and so on using base-36 shard identifiers; any configured naming
prefix appears before the shard directory.

Use `--prefix-shards N` to select an exact positive count or
`--prefix-shards 0` to retain legacy flat generated keys. The setting applies
to write and mixed workloads and to objects generated by a read workload's seed
phase. Standalone DELETE does not support a positive shard count, and automatic
mode resolves to no sharding for all three DELETE source modes. Seeded DELETE
does contain a generating CREATE phase, but its keys stay beneath the run-owned
`spt-delete-<run-id>/` namespace without CLI prefix sharding. Explicit-manifest
and existing-prefix DELETE consume frozen names and cannot rewrite them.
Automatic mode is also a no-op for non-generating list workloads. Do not combine
a positive or automatic CLI setting with an `item.naming.shards` engine override.

**`--bucket-count` behavior:** with `--bucket-count N` greater than 1, every new
object is written to one of `<bucket>-0` to `<bucket>-<N-1>`, chosen from its
object id, so all buckets receive writes concurrently. The base `--bucket` itself
is not one of them. Reads, deletes and cleanup use the bucket each object's items
file or manifest records, so a later run with a different count still finds the
earlier objects. With `--prefix-shards`, each bucket gets every shard directory.
Phase setup checks and creates the buckets of the set as described in
[Target Buckets](TARGET_BUCKETS.md#bucket-sets). The count is set only by this
flag; an `--engine-override` of `storage.targetBucket.count` is rejected.

**`--buckets` and `--buckets-file` behavior:** a list of two or more names
places new objects exactly as a count does, with member `i` the `i`-th name, and
allows the same workloads. The names are used as written: the AWS naming rules of
generated names do not apply, except that `--s3-driver aws` cannot create a name the
AWS SDK's bucket name check rejects. With `--provision-target-bucket=false` the listed
buckets must already exist. SPT never lists, reads or deletes an object it did
not write, except those an items file you supply names. The names are set only
by these flags or `S3_BUCKETS`; an `--engine-override` of
`storage.targetBucket.names` is rejected. See
[Bucket lists](TARGET_BUCKETS.md#bucket-lists).

```bash
# Automatic: three workers x 16 threads creates 48 prefix directories.
spt run write \
    --test-hosts worker1,worker2,worker3 \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 128KiB \
    --duration 5m

# Preserve flat generated object keys.
spt run write \
    --prefix-shards 0 \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 128KiB \
    --duration 5m
```

#### 3. Test Behavior Options

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--cleanup` | | `false` | Best-effort deletion of SPT-created objects after the test. Seeded DELETE retries its immutable measured residual in a separate phase; explicit-manifest and existing-prefix DELETE reject it. `write-verify` deletes only successfully verified objects; unsupported for `read-verify` and deferred verification |
| `--generate-only` | | `false` | Generate the scenario file without running it |
| `--auto-terminate-seconds` | | `0` | Stop the run N seconds into it (0 = unlimited). The deadline starts after the CLI has connected to the hosts and covers engine start-up, launch and the run; in headless mode a deadline reached before the workload is submitted ends the start with an error that names auto-terminate, and exits 1. With auto-results on (the default) the CLI stops the run at the deadline through the engine API, collects its results, then shuts the engines down if `--shutdown-on-complete` is set; with `--auto-results=false` it ends the run through shutdown and container stop. The CLI exits 0 if the run was healthy up to the deadline and the stop is confirmed. It exits 1 if a step failed or every request failed before the deadline, or if the run reported no terminal state after the stop, since its results may then be partial. A DELETE or verification workload stopped at the deadline exits 1, because it did not complete |
| `--keep-scenario` | | `false` | Keep the scenario file after test completion |
| `--force` | | `false` | Resolve port conflicts and permit known engine build mismatches. On a local run whose API port is held by an SPT engine, this stops the run detection saw active on that engine (through `HEAD /run`), even another user's, and shuts the engine down when that run or none is active, waiting for the port by polling for up to 60 seconds. A run ID that `/status` names while no run is active is shown only; a run active later with that ID is not stopped. Every HTTP request goes to the address that answered the first connection, and no redirect is followed. Right before the stop and before the shutdown it checks again: the active run must be the one shown, by ID and, when detection saw a start time, by that start time read again from `/status` (a `/status` that cannot be read then refuses), and a container shown must still be the one container publishing that address. A run that detection saw active with no start time, as on a worker engine, is matched by run ID alone, and is not shut down while still active when its `/status` could not be read at the stop. When the run or the container cannot be identified this way, or a request is redirected (any 3xx answer, to a write or to the check made right before it; at detection a redirected `/status` counts as unreadable), it ends with exit 1 and no Docker change. When no container publishes the address after the stop and the port can be bound, the stop has succeeded. When the port is still held after the graceful step (the stop request failed or got no answer, the active run could not be read when the stop began, the shutdown request failed, or the port stayed held after a completed stop and shutdown), and for any holder that is not an SPT engine, `--force` and the prompt's `f` answer, the same force choice, remove a container only through a Docker daemon reached through a lower-case `unix://` or local `npipe:` socket, only while the address that answered at detection still answers, and only the one container shown, which must publish the port on that address (or on that family's wildcard), and must be an SPT engine node container when an SPT engine answers. Right before Docker's stop, and again before the removal once the stop has returned or failed, they send `HEAD /run` to that address: no answer at all (not one byte, including an engine that does not answer within 5 seconds), a 204 answer or the run shown lets them go on, and before the removal no other container may publish the address. Another run, a later run with the ID, an error status, a redirect, part of an answer, or an answer that is not HTTP or not the engine's leaves the container running; for a service that answers HTTP but not as an SPT engine the message names the container to remove by hand. They remove no engine on host networking, and otherwise remove nothing. A run that starts after the last check and before the request it guards is not seen. Ctrl-C ends it with exit 1, reported as an interruption, and sends nothing more; a stop or removal already sent is not undone. Without `--force`, in headless mode or without a terminal on stdin (stdin from `/dev/null`, say), the run asks nothing, exits 1 and leaves whatever holds the port alone (a native Windows build is always headless, since it has no `/dev/tty`, so it never asks: use `--force`); invalid build information and collection failures remain non-forceable |
| `--api-port` | | `9999` | SPT engine API port that every engine in the run serves: a local or remote engine, or the entry and every worker of a distributed run. A whole number from 1 to 65535 |
| `--rmi-registry-port` | | `1099` | Engine RMI registry port that every engine in the run serves, on local, remote and distributed runs; the entry reaches each worker on it. Give each concurrent `spt run` on the same hosts its own value and its own `--api-port`, also when a run has a local worker (this host in `--test-hosts`, after the first): those are the only ports a local worker publishes |
| `--skip-image-pull` | | from `SPT_SKIP_IMAGE_PULL` or `false` | Skip the engine image pull when the image is present locally; a missing non-dev image is still pulled, and `spt_dev` images are never pulled |
| `--output-dir` | `-O` | `""` | Deprecated; has no effect and warns when used. Results always go under `--results-dir` |
| `--service-threads` | | `0` | Engine virtual-thread carrier parallelism (0 = JVM default `max(2, cpus/4)`) |

#### 4. Results Retrieval Options

| Flag | Default | Description |
|------|---------|-------------|
| `--auto-results` | `true` | Automatically retrieve results artifacts at end of run |
| `--results-dir` | `./results` | Directory to write retrieved results artifacts |
| `--label` | `""` | Label for output directory naming and step ID prefix (default: `mt`); step artifacts use the same prefix |
| `--auto-results-debug` | `false` | Enable verbose debug logs for results retrieval |
| `--shutdown-on-complete` | `true` | Request `/shutdown` on all hosts after fetching results; with `--attach-existing`, on the entry node only, so the attached workers keep running |
| `--shutdown-linger` | `5` | Seconds to wait for `/status` linger after `/shutdown` |

#### 5. Multi-Host / Distributed Options

| Flag | Default | Description |
|------|---------|-------------|
| `--test-hosts` | from `HOSTS` or `127.0.0.1` | Comma-separated Docker hosts: `[user@]host[,...]` |
| `--min-hosts` | `0` (all) | Minimum hosts that must connect (0 = all must succeed) |
| `--attach-existing` | `false` | Attach to pre-started worker nodes; spt still launches the entry node. The workers must already serve the run's `--api-port` and `--rmi-registry-port`. Unsupported for verification workloads |
| `--integrity-runtime-identity-tier` | `image` | Distributed verification and guarded existing-prefix DELETE only. `image` proves one immutable image ID across participants; `payload` additionally proves identical canonical `/opt/spt` content (env: `SPT_INTEGRITY_RUNTIME_IDENTITY_TIER`) |
| `--network-mode` | `host` | Docker network mode: `host` (required for RMI) or `bridge` |
| `--interfaces` | from `SPT_INTERFACES` or none | Spread each engine's S3 connections over a NIC set: `auto`, or a comma-separated list of interface names, IPv4 addresses or RDMA devices, resolved on each host. Default Netty S3 driver or `s3-rdma`, host networking and `--endpoint-selection default` only; rejected with `--s3-driver aws`, `tables`, `mock`, an `--rdma-device` other than `auto`, `--rdma-local-ip`, and an `--engine-override` of `storage.net.interfaces` or `storage.net.nodeInterfaces`. See [Network Interfaces](NETWORK_INTERFACES.md) |
| `--host-interfaces` | from `SPT_HOST_INTERFACES` or none | Replace `--interfaces` on one host: `<host>=<value>`, with `<value>` `auto`, a comma-separated list, or `none` to turn NICs off there. Repeat for more hosts. See [Host overrides](NETWORK_INTERFACES.md#host-overrides). With either flag, `--duration` and the rates count from the moment every engine is prepared; see [Start of a step](NETWORK_INTERFACES.md#start-of-a-step). |
| `--rmi-port-start` | `40000` | No effect; kept for compatibility and recorded in `spt_run_params.json`. The engine serves RMI on the registry port |
| `--rmi-port-count` | `10` | No effect; kept for compatibility and recorded in `spt_run_params.json` |

#### 6. Storage Driver Selection

| Flag | Default | Description |
|------|---------|-------------|
| `--s3-driver` | `default` | S3 storage driver backend (see below) |

Available driver values:

| Value | Engine driver | Description |
|-------|---------------|-------------|
| `default` | `s3` (Netty) | The standard REST/Netty-based S3 driver. Default for all workloads |
| `netty` | `s3` (Netty) | Alias for `default` |
| `aws` | `s3-aws` | AWS SDK v2 asynchronous client (CRT). Useful for compatibility testing or environments where the Netty driver is not suitable. Its client adds requests SPT does not count, such as a HEAD before each whole-object GET and copy (see [Requests the Client Adds](../../engine/extensions/storage-drivers/implementations/s3-aws/README.md#requests-the-client-adds)) |
| `rdma` | `s3-rdma` | RDMA-accelerated S3 driver. Equivalent to `--use-rdma` |

**Flag interaction with `--use-rdma`:**

- `--use-rdma` remains the primary way to enable RDMA and is equivalent to `--s3-driver rdma`.
- If both `--s3-driver` and `--use-rdma` are specified, they must agree — `--s3-driver rdma --use-rdma` is fine, but `--s3-driver aws --use-rdma` is an error.
- When `--s3-driver rdma` is used, the RDMA acceleration flags (below) apply normally.

#### 7. RDMA Acceleration Options

See [S3_RDMA.md](S3_RDMA.md) for detailed documentation, architecture, and troubleshooting.

| Flag | Default | Description |
|------|---------|-------------|
| `--use-rdma` | `false` | Use the S3-RDMA driver. Standalone DELETE requests use HTTP, but driver startup still requires RDMA access unless `--rdma-fallback` is enabled |
| `--rdma-local-ip` | `""` | Local RDMA interface IP address. When unset and `--rdma-device` is `auto`, each worker uses the local address it routes toward the first S3 endpoint; leave it unset for multi-host runs. Rejected with `--interfaces` |
| `--rdma-threshold` | `1MB` | Minimum object size for RDMA transfer (e.g., `0`, `256KB`, `4MB`) |
| `--rdma-fallback` | `false` | Use HTTP when RDMA initialization or per-operation buffer preparation fails, and count GET bodies returned by a server that declines RDMA. When disabled, those operations fail |
| `--rdma-device` | `auto` | RDMA device name or `auto` for auto-detection. A named device disables automatic local address selection. A named device is rejected with `--interfaces` |
| `--rdma-log-level` | `WARN` | RDMA native library log level |
| `--rdma-timeout-ms` | `30000` | RDMA operation timeout in milliseconds |
| `--rdma-allow-missing-bytes-header` | `false` | Legacy servers only: accept an RDMA GET success without `x-amz-rdma-bytes-transferred` and count the requested size. By default such a response fails as corrupt |
| `--rdma-buffer-pool` | `true` | Reuse registered RDMA buffers across operations. `false` allocates and registers a buffer for every operation (the previous behavior) |
| `--rdma-pool-shortfall` | `fail` | With a NIC set, what a short RDMA pool does: `fail` stops the run before any object operation, `warn` runs on with per-operation buffers. Also from `RDMA_POOL_SHORTFALL`. See [S3-RDMA with a NIC set](S3_RDMA.md#nic-sets) |
| `--rdma-copy-threads` | `1` | Threads that copy one PUT payload into its RDMA buffer, per NIC with a NIC set. `1` copies on the driver's dispatcher thread alone. A higher value splits each payload of 2 MiB or more across that many threads; each worker then keeps that many threads less one for the copy |

#### 8. S3 Tables Options

These flags apply only to the `tables` workload type. See [S3_TABLES.md](S3_TABLES.md) for detailed documentation.

| Flag | Default | Description |
|------|---------|-------------|
| `--test-vector` | `tps` | Test vector: `tps`, `compaction`, or `catalog` |
| `--table-bucket` | `spt-tables` | S3 Table bucket name |
| `--namespace` | `default` | Namespace within the table bucket |
| `--table-name` | `spt-bench` | Table name (auto-suffixed with timestamp if default) |
| `--concurrent-writers` | `10` | Concurrent Iceberg commit threads |
| `--commit-freq-ms` | `500` | Target ms between commits per writer |
| `--target-file-size` | `64MB` | Target Parquet file size |
| `--ingest-file-size` | `100KB` | Small Parquet file size for compaction seed |
| `--total-ingest` | `1GB` | Total data volume for compaction seed |
| `--namespace-count` | `100` | Namespaces to create for catalog test |
| `--tables-per-ns` | `100` | Tables per namespace for catalog test |
| `--read-concurrency` | `10` | Concurrent catalog readers |
| `--compaction-timeout` | `4h` | Max wait for compaction to complete |
| `--no-provision` | `false` | Skip table bucket/namespace/table creation |

#### 9. Mixed Workload Options

These flags apply only to the `mixed` workload type.

| Flag | Default | Description |
|------|---------|-------------|
| `--get-distrib` | `45` | Percentage of GET (read) operations |
| `--stat-distrib` | `30` | Percentage of STAT (HEAD) operations |
| `--put-distrib` | `15` | Percentage of PUT (write) operations |
| `--delete-distrib` | `10` | Percentage of DELETE operations |
| `--seed-objects` | `2500` | Objects to pre-create before the mixed benchmark |
| `--read-items-file` | `""` | Items file for the READ pool (skips seed phase) |
| `--delete-items-file` | `""` | Items file to pre-populate the DELETE queue; its rows are split across engines |

**Distribution rules:**

- All four percentages must sum to exactly **100**.
- At least **2** operation types must have a non-zero weight.
- `--delete-distrib` must be ≤ `--put-distrib` unless `--delete-items-file` is provided (without an external seed, PUTs must sustain the DELETE queue).
- `--duration` is required (mixed workloads are time-based only).
- `--seed-objects` must be > 0 unless `--read-items-file` is provided.
- `--cleanup` cannot be combined with `--read-items-file` or `--delete-items-file`.
- `--read-items-file` supplies only the mixed READ pool; prefix sharding still
  applies to object names generated for mixed PUT operations.
- With a `written.csv` manifest as `--read-items-file`, reads use each row's bucket and the object's current version. A key that starts or ends with `/` or contains `//` fails the run, because a request for some of these keys would reach a different object. The manifest has no data offset, so use an engine-format items file if you turn on `item.data.verify`.

**Note for distributed runs:** The DELETE queue is node-local. Each node only deletes objects that it created via PUT during the benchmark, plus its own share of any `--delete-items-file` rows. In a 3-node cluster, Node 1 will never delete objects written by Node 2 or 3. This means that once a node has used up its share of any `--delete-items-file` rows, its DELETE throughput is bounded by its PUT throughput. Cross-node deletion is not supported.

Set any operation weight to `0` to exclude it. For example, `--get-distrib 60 --put-distrib 40 --delete-distrib 0 --stat-distrib 0` runs a GET/PUT-only mix.

#### 10. TUI / Headless Options

By default, `spt run` launches an interactive TUI. Use `--headless` for CI or unattended runs.

Live metrics include throughput, latency, duration, and progress. TUI charts continue to update in normal mode; textual live-metric messages in headless output and the TUI messages window require `--verbose`. Time to First Byte (TTFB) is reported for READ and LIST samples when the engine records first response body bytes; headless text/JSON output omits the TTFB field when it is unavailable.

| Flag | Default | Description |
|------|---------|-------------|
| `--headless` | `false` | Force headless (non-interactive) mode |
| `--minimal` | `false` | Start TUI with only live stats panel visible |
| `--verbose` | `false` | Show detailed Docker API calls, debug information, and textual live metrics |
| `--trace-file` | `""` | Save all output to a trace file |
| `--trace-append` | `false` | Append to existing trace file instead of overwriting |

---

## Core Command: `spt replay`

The `replay` command imports archived SPT or legacy Mongoose workload artifacts
from a result-folder URL, remaps environment-specific settings to your current
target configuration, and generates an equivalent S3 replay workload.

```bash
spt replay --from <archive-folder-url> [options]
```

Use `--generate-only` first when inspecting an unfamiliar archive:

```bash
spt replay \
    --from 'https://archive.example.com/results/2031/result.2031-04-05.06:07:08/' \
    --generate-only \
    --output-dir ./replay-preview
```

Launch replay against a current target:

```bash
spt replay \
    --from 'https://archive.example.com/results/2031/result.2031-04-05.06:07:08/' \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket replay-bucket \
    --test-hosts worker1,worker2,worker3 \
    --headless \
    --auto-terminate-seconds 300
```

### Replay Source Options

| Flag | Default | Description |
|------|---------|-------------|
| `--from` | *(required)* | HTTP or HTTPS archive folder URL containing the launch script and scenario artifacts |
| `--generate-only` | `false` | Generate replay scenario/defaults/metadata without launching containers |
| `--output-dir`, `-O` | private temp directory for `--generate-only`; run results root for launch mode | Directory for generated replay artifacts |
| `--label` | `replay` | Prefix for generated replay step IDs and output directories |

The source URL must point to an archive folder, not an individual launch script
or scenario file. The folder should expose a directory listing or index page
that lets SPT discover the launch script and referenced scenario. Each fetched
artifact is limited to 16 MiB. See [REPLAY.md](REPLAY.md) for source archive
requirements.

From the launch script, replay reads its exports, the scenario path,
`--item-output-path`, `--storage-net-node-addrs` and `--storage-driver-addrs`.
It keeps no other engine flag there, and its preflight warns once, naming the
`--storage-*` and `--load-*` flags it drops without their values.

### Replay Target Options

| Flag | Short | Default | Description |
|------|-------|---------|-------------|
| `--endpoints` | `-e` | from `S3_ENDPOINTS` / `S3_ENDPOINT` | One or more current S3 endpoint URLs |
| `--access-key` | `-a` | from `S3_ACCESS_KEY` | Current target access key |
| `--secret-key` | `-s` | from `S3_SECRET_KEY` | Current target secret key |
| `--bucket` | `-b` | from `S3_BUCKET` or archived bucket | Current target bucket override |
| `--auth-version` | | `4` | S3 signature version (`2` or `4`) |
| `--s3-driver` | | from `SPT_S3_DRIVER` or `default` | S3 storage driver backend: `default`, `netty`, `aws`, or `rdma`. RDMA replay launch is not implemented yet; use `rdma` only with `--generate-only` |

Archived credentials are sanitized from processed configuration files and are
never reused. Provide credentials for the current target with flags or
environment variables.

### Replay Execution Options

| Flag | Default | Description |
|------|---------|-------------|
| `--headless` | `false` | Force headless (non-interactive) mode |
| `--minimal` | `false` | Start TUI with only live stats panel visible |
| `--auto-terminate-seconds` | `0` | Stop the replay N seconds into it (`0` = unlimited). The deadline starts after the CLI has connected to the hosts and covers engine start-up, launch and the run; in headless mode a deadline reached before the workload is submitted ends the start with an error that names auto-terminate, and exits 1. With auto-results on (the default) the CLI stops the run at the deadline through the engine API, collects its results, then shuts the engines down if `--shutdown-on-complete` is set; with `--auto-results=false` it ends the run through shutdown and container stop. The CLI exits 0 if the replay was healthy up to the deadline and the stop is confirmed. It exits 1 if a step failed before the deadline, or if the replay reported no terminal state after the stop, since its results may then be partial. The DELETE and verification exit rules of `spt run` (a DELETE or verification workload stopped at the deadline exits 1, because it did not complete) don't apply to a replay |
| `--force` | `false` | Resolve port conflicts and permit known engine build mismatches. On a local replay whose API port is held by an SPT engine, this stops the run detection saw active on that engine (through `HEAD /run`), even another user's, and shuts the engine down when that run or none is active, waiting for the port by polling for up to 60 seconds. A run ID that `/status` names while no run is active is shown only; a run active later with that ID is not stopped. Every HTTP request goes to the address that answered the first connection, and no redirect is followed. Right before the stop and before the shutdown it checks again: the active run must be the one shown, by ID and, when detection saw a start time, by that start time read again from `/status` (a `/status` that cannot be read then refuses), and a container shown must still be the one container publishing that address. A run that detection saw active with no start time, as on a worker engine, is matched by run ID alone, and is not shut down while still active when its `/status` could not be read at the stop. When the run or the container cannot be identified this way, or a request is redirected (any 3xx answer, to a write or to the check made right before it; at detection a redirected `/status` counts as unreadable), it ends with exit 1 and no Docker change. When no container publishes the address after the stop and the port can be bound, the stop has succeeded. When the port is still held after the graceful step (the stop request failed or got no answer, the active run could not be read when the stop began, the shutdown request failed, or the port stayed held after a completed stop and shutdown), and for any holder that is not an SPT engine, `--force` and the prompt's `f` answer, the same force choice, remove a container only through a Docker daemon reached through a lower-case `unix://` or local `npipe:` socket, only while the address that answered at detection still answers, and only the one container shown, which must publish the port on that address (or on that family's wildcard), and must be an SPT engine node container when an SPT engine answers. Right before Docker's stop, and again before the removal once the stop has returned or failed, they send `HEAD /run` to that address: no answer at all (not one byte, including an engine that does not answer within 5 seconds), a 204 answer or the run shown lets them go on, and before the removal no other container may publish the address. Another run, a later run with the ID, an error status, a redirect, part of an answer, or an answer that is not HTTP or not the engine's leaves the container running; for a service that answers HTTP but not as an SPT engine the message names the container to remove by hand. They remove no engine on host networking, and otherwise remove nothing. A run that starts after the last check and before the request it guards is not seen. Ctrl-C ends it with exit 1, reported as an interruption, and sends nothing more; a stop or removal already sent is not undone. Without `--force`, in headless mode or without a terminal on stdin (stdin from `/dev/null`, say), the replay asks nothing, exits 1 and leaves whatever holds the port alone (a native Windows build is always headless, since it has no `/dev/tty`, so it never asks: use `--force`); invalid build information and collection failures remain non-forceable |
| `--api-port` | `9999` | SPT engine API port that every engine in the replay serves, the entry and every worker. A whole number from 1 to 65535 |
| `--rmi-registry-port` | `1099` | Engine RMI registry port that every engine in the replay serves, a local or remote engine, or the entry and every worker; the entry reaches each worker on it. It must differ from `--api-port`. Give each concurrent replay or `spt run` on the same hosts its own value (and its own `--api-port`) |
| `--trace-file` | `""` | Save all output to a trace file |
| `--trace-append` | `false` | Append to an existing trace file |
| `--verbose` | `false` | Show detailed Docker API calls, debug information, and textual live metrics |
| `--skip-image-pull` | from `SPT_SKIP_IMAGE_PULL` or `false` | Skip the engine image pull when the image is present locally; a missing non-dev image is still pulled, and `spt_dev` images are never pulled |
| `--spt-image` | from `SPT_IMAGE` or release/dev default | Override the engine image ref |

A replay exits 1, as `spt run` does, when the engine ends its scenario FAILED, whichever step failed, and the error names that step and the engine's cause; this holds with `--auto-terminate-seconds` too. A replay that `--auto-terminate-seconds` stopped while healthy, with the stop confirmed, exits 0, and its missing steps don't count against it. A replay that ends on its own with fewer steps with results than its scenario runs also exits 1, for example when the scenario fails after its first step. The check needs results, so it doesn't run with `--auto-results=false`. A JavaScript `.run()` in a branch that isn't taken counts as a step, and so does a step with nothing to do that finishes without results, such as a DELETE whose items file doesn't exist. A loop around one `.run()` counts once but runs several steps, and a `.start()` doesn't count, so their extra steps can hide a step that never ran, and that replay exits 0.

### Replay Results Options

| Flag | Default | Description |
|------|---------|-------------|
| `--auto-results` | `true` | Automatically retrieve results artifacts at end of replay |
| `--results-dir` | `./results` | Directory to write retrieved replay results artifacts |
| `--auto-results-debug` | `false` | Enable verbose auto-results logs |
| `--shutdown-on-complete` | `true` | Request `/shutdown` after fetching results; with `--attach-existing`, on the entry node only, so the attached workers keep running |
| `--shutdown-linger` | `5` | Seconds to wait for `/status` linger after `/shutdown` |

### Replay Distributed Options

| Flag | Default | Description |
|------|---------|-------------|
| `--test-hosts` | from `HOSTS` or `127.0.0.1` | Comma-separated Docker hosts: `[user@]host[,...]` |
| `--min-hosts` | `0` (all) | Minimum replay hosts that must connect |
| `--attach-existing` | `false` | Attach to prestarted worker nodes; replay still launches the entry node. The workers must already serve the replay's `--api-port` and `--rmi-registry-port` |
| `--network-mode` | `host` | Docker network mode: `host` or `bridge` |
| `--interfaces` | from `SPT_INTERFACES` or none | Spread each engine's S3 connections over a NIC set, with the checks of `spt run --interfaces`. An archived NIC set is never reused; replay drops it with a warning. See [Network Interfaces](NETWORK_INTERFACES.md#replay) |
| `--host-interfaces` | from `SPT_HOST_INTERFACES` or none | Replace `--interfaces` on one host, with the checks of `spt run --host-interfaces`. The host must be in `--test-hosts`. |
| `--rmi-port-start` | `40000` | No effect; kept for compatibility. The engine serves RMI on the registry port |
| `--rmi-port-count` | `10` | No effect; kept for compatibility |

Run `spt verify --test-hosts ...` before distributed replay. Host networking is
recommended unless your environment supports the engine's inter-node RMI traffic
through another Docker network mode.

For supported transformations, safety rules, limitations, and troubleshooting,
see [REPLAY.md](REPLAY.md).

---

## Examples

### Write Workload

```bash
# Write 1024 objects at 1MB each with 8 threads, then clean up
spt run write \
    --endpoints http://s3a:9000,http://s3b:9000 \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 8 \
    --object-size 1MB \
    --object-count 1024 \
    --cleanup
```

```bash
# Duration-based write: write for 5 minutes, then clean up
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --cleanup
```

### Multipart Upload Write

Use `--part-size` to enable S3 multipart upload. Objects larger than the part size are automatically split into parts and uploaded in parallel using the engine's concurrency pool.

```bash
# Write 100 x 1GB objects using 64MB multipart parts
spt run write \
    --endpoints http://s3a:9000,http://s3b:9000 \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1GB \
    --part-size 64MB \
    --object-count 100
```

```bash
# Duration-based multipart write with cleanup
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1GB \
    --part-size 256MB \
    --duration 10m \
    --cleanup
```

**How it works:**

When `--part-size` is set, each object goes through a four-phase lifecycle:

1. **Initiate** -- `POST ?uploads` creates the multipart upload and returns an upload ID.
2. **Upload Parts** -- each part is uploaded in parallel via `PUT ?partNumber=N&uploadId=ID`.
3. **Complete** -- `POST ?uploadId=ID` finalizes the upload with the collected part ETags.
4. **Abort** (on failure) -- `DELETE ?uploadId=ID` cleans up the incomplete upload on the storage target.

**Fault tolerance:**

- Individual parts are retried up to **3 times** before the upload is considered failed. This means a transient network error on one part does not waste the successfully uploaded parts immediately.
- If all retries for a part are exhausted, the engine automatically sends an `AbortMultipartUpload` request to clean up the incomplete upload. This prevents orphaned parts from accumulating on the storage target.

**Concurrency Controls:**

- By default, the engine derives a window from `--threads`: each object gets up to `--threads` parts in flight, and enough objects are in flight together to fill `--threads`. For example, at 64 threads, objects of 32 parts are uploaded 2 at a time, and objects of 4 parts 16 at a time. For uploads, the first object's part count sets this window for the whole step.
- Use `--mpu-concurrent-objects N` to restrict how many uploads are in flight, or split reads are being started, at once.
- Use `--mpu-concurrent-parts N` to restrict how many parts or ranges of a *single* object are in flight at once (creating a sliding window of parts).
- These limits operate *within* the global `--threads` limit and are useful for preventing connection pool exhaustion or excessive memory pressure when testing with high concurrency.
- A split read (see the notes below) gets the same kind of window, with two differences. Each read's window is sized from its own range count, so in a read of mixed object sizes a large object doesn't limit the small ones after it. And the next object starts once the previous one has queued its last range and one more of its ranges has ended, not when its last range ends, so threads are not left idle while an object's last ranges finish.

**Checksums:**

When the engine's checksum feature is enabled (`storage-checksum-enabled=true` in defaults or scenario config), checksums are computed and sent for **each individual part upload**, not just the final object. Supported algorithms: `md5`, `crc32`, `crc32c`, `sha1`, `sha256`, `crc64-nvme`.

**Results artifacts:**

When multipart uploads are used, the engine writes a `parts.upload.csv` log, which `spt run` fetches as `<stepID>.multipart.csv` in the results directory for a single-engine step. A distributed step records it as `missing` in `index.json` until the engine collects every node's log; until then each engine's copy stays in its own log directory. The log is written by the `s3`, `s3-rdma` and `s3-tables` drivers; `s3-aws` writes no such log.

The header is `Phase,ItemPath,UploadId,PartNumber,StartTs,Duration[us],Latency[us],Bytes`, and the rows are:

- `INIT`: one per upload initiated with an upload ID.
- `PART`: one per part, written with the upload's `COMPLETE` row when all its parts are done.
- `COMPLETE`: one per completion answer, including a failed one.
- `ABORT`: one per abort answer.

Failed part attempts, and completions or aborts that were never sent, have no row. `PartNumber` is 1-based on `PART` rows and -1 on the others. `StartTs` is the request start in epoch milliseconds. `Duration[us]` and `Latency[us]` are microseconds. `Bytes` is the part size on `PART` rows and 0 on the others.

**Notes:**

- `--part-size` must be smaller than `--object-size` (multipart with a single part is pointless).
- No minimum part size is enforced by the CLI -- different S3-compatible storage systems have varying constraints, so the storage system reports errors for invalid sizes at runtime. Amazon S3 requires every part but the last to be at least 5 MiB and refuses the completion of an upload with a smaller part (`EntityTooSmall`); the `s3` and `s3-rdma` drivers log that code and its message in the step's `errors.log`.
- Multipart upload scheduling is handled by the engine. The CLI does not override `load.batch.size` when `--part-size` is set; direct JAR users also do not need `load-batch-size=1` for MPU correctness.
- Part uploads share the `--threads` concurrency pool with regular operations.
- If `--part-size` is omitted, objects are uploaded as single PUTs regardless of size.
- In a `read` workload, `--part-size` applies to the seed phase and to the read phase. The seed writes each object larger than the part size with a multipart upload. The read phase splits each such object into one range GET per part and sends them in parallel. This works with the default Netty driver, with `--s3-driver aws` and with `--s3-driver rdma`; on `rdma`, these range GETs go over HTTP (see [Threshold-Based Routing](S3_RDMA.md#threshold-based-routing)). Through 5.17.0, `--s3-driver aws` sent no request for such a read and failed it.
- A `read` with `--items-file` has no seed phase and does not pass `--part-size` to the read phase, so each object is read whole, not split by `--part-size`. An `--engine-override` of `item.data.ranges.threshold` is the exception: it applies to this read too.

### Read Workload

```bash
# Seed 5000 objects, then read them for 5 minutes
spt run read \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --seed-objects 5000 \
    --duration 5m \
    --cleanup

# Same read pattern, but widen randomness within each fetched batch
spt run read \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 10KB \
    --seed-objects 500000 \
    --duration 5m \
    --shuffle \
    --shuffle-batch-size 512000 \
    --cleanup
```

Notes:
- `--shuffle` only changes the read benchmark phase; it does not widen the seed or cleanup phases.
- The default shuffle window is `512000` when `--shuffle` is enabled without `--shuffle-batch-size`.
- `--shuffle-batch-size` is capped at `1000000` to keep engine buffer growth bounded.

### Read Objects at Random

By default a read goes through the item list in order and then replays it in the same order.
`--random-objects` makes each read pick its object uniformly at random from the list, so storage
caches and read-ahead don't see a repeating sequence. In a distributed run the list is dealt
evenly across the engines, and each engine picks only from its own share:

```bash
spt run read \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --items-file ./items.csv \
    --duration 5m \
    --random-objects
```

Notes:
- Picks are with replacement: an object can be read more than once, and in a short run some may
  not be read at all.
- **How far the engine works ahead.** The random pool never runs out, so the read step bounds
  how many reads each engine builds before the storage driver sends them: its driver input
  queue, `storage.driver.limit.queue.input`, is 16 × `--threads`, at least 1,024 and at most
  32,768. Each built read holds a copied object. With the engine default, the step would build
  reads until a 1,000,000-operation queue was full, costing memory and client CPU and ending a
  timed run seconds late. When the time is up, the reads built but not sent are marked
  unattempted (`unattempted` in the step's `operation.lifecycle.csv`): about the bound plus
  `load.batch.size` (32,768 by default), or plus twice `load.batch.size` on drivers that queue a
  batch of their own, such as `--s3-driver aws` and `--s3-driver rdma`. The bound doesn't apply
  in two cases:
  - an engine override of `storage.driver.limit.queue.input` (`--engine-override` or
    `SPT_ENGINE_OVERRIDES`): the step works ahead as far as your value allows;
  - a read that splits objects into one range GET per part: a seeded read with `--part-size`, or
    any read with a non-zero engine override of `item.data.ranges.threshold`. The driver queues
    an object's parts in a queue of the same size, so a small queue would stall such reads, and
    the step works ahead as far as the engine default allows.

  Throughput can still differ from an in-order read of the same storage; the difference has not
  been measured on qualified hardware.
- An object whose read failed stays in the pool and can be picked again, so the failure rate is
  the storage's own. Failures therefore keep adding up, and a read of a list with missing objects
  can stop early at the engine's failure limit, `load.op.limit.fail.count` (100,000 by default,
  split across the engines). In a distributed run the step stops early only once every engine has
  reached its share; one that reaches it first reads on until then. The summary doesn't name that
  stop. Raise the limit with `--engine-override load.op.limit.fail.count=<n>`, or take the
  missing objects out of the list.
- A missing object is logged at WARN only for the first 10 failed reads of each engine's step;
  the rest go to `errors.log` at DEBUG, and one closing line gives how many were not logged at
  WARN. The failure counts include them all. A read split into parts with `--part-size` uses one
  of the 10 for each failed part. This applies to the HTTP-based drivers (`s3`, `s3-rdma`,
  `s3-tables`, `swift` and `atmos`); other drivers, such as `s3-aws` and `fs`, still log each one.
  Byte-range reads log no line for a missing object, with or without `--random-objects`; the
  failure counts include them.
- **Memory.** Each engine holds its share of the item list in memory: about 180 bytes per object
  with 16-character names, 200 with 40 and 270 with 100 (measured with `items.csv`; a canonical
  manifest's rows also hold a bucket name), plus the reads built ahead. The engine
  image's default heap is 4 GiB (`-Xmx4g`): a 10-million-object list ran in it, and failed with
  `OutOfMemoryError` in 2 GiB. To raise it, set `SPT_JAVA_OPTS=-Xmx8g` (or more) in the
  environment of the SPT CLI.
- Every engine needs at least one object: with fewer objects in the list than engines, the read
  step fails before any engine starts reading. Add objects, or pass fewer `--test-hosts`.
- **CPU.** Picking a new object for every read costs more client CPU per operation than reading
  the list in order: recycle reuses each operation and its object, while a random read builds a
  new operation and copies the object. For most runs the storage, not the client, sets the rate.
  If you compare random and in-order runs near the client's limit, check client CPU in both.
- Works with seeded reads and with `--items-file` (an `items.csv` or a canonical manifest), for
  time or count limits, and with byte ranges.
- A canonical manifest is refused, before any engine starts reading, if a row has a `version_id`
  (a read would get the current version while `--cleanup` deletes the listed one), or a key that
  starts or ends with `/` or contains `//` (the request would address another key). Leave
  `version_id` empty to read current keys.
- `--cleanup` with `--items-file` deletes every object in the file, including any the random reads
  never picked.
- `--engine-override load.op.randomItems` (or `SPT_ENGINE_OVERRIDES`) is refused on every workload:
  an override reaches every step of the run. Use `--random-objects`. An override that turns on
  `load.op.shuffle` or `load.op.recycle.mode` is refused with `--random-objects`.
- Can't be combined with `--shuffle`, which only reorders objects within each fetched batch.
- Not needed for `mixed`: its reads already pick objects at random.
- Needs an engine image of the same version as the CLI or newer; an older image passed with
  `--spt-image` doesn't know the setting.

### Write-Then-Read Workflow

The `--save-items` and `--items-file` flags enable decoupled write-then-read workflows where write and read phases run as independent commands with separate concurrency, duration, and tuning.

```bash
# Step 1: Write objects and save the item list
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --save-items \
    --label w-1mb

# The items.csv artifact is saved to the results directory:
#   ./results/w-1mb-<timestamp>/w-1mb-*-create.items.csv

# Step 2: Read using the saved item list (no seed phase)
spt run read \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 64 \
    --object-size 1MB \
    --duration 5m \
    --items-file ./results/w-1mb-*/w-1mb-*.items.csv \
    --label r-1mb
```

This pattern is useful for:
- **Independent concurrency tuning** — different thread counts for writes vs. reads.
- **Naturally-sized data sets** — the write phase produces an item set determined by actual throughput rather than an upfront `--seed-objects` guess.
- **Separate write metrics** — write performance is measured and reported independently.
- **Re-running reads** — the same `items.csv` can feed multiple read passes with different settings (duration, RDMA, concurrency) without recreating objects.

### List Workload

```bash
spt run list \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket analytics-data \
    --prefix logs/2025/09/ \
    --threads 4 \
    --auto-terminate-seconds 120
```

Notes:
- If neither `--object-count` nor `--duration` is provided, the scenario runs until stopped. Use `--auto-terminate-seconds` for unattended runs.
- The list workload does not modify storage, so `--cleanup` and `--object-size` are unused.

### Mock Mode

Mock mode is useful for testing spt itself or for CI where an S3 endpoint may not be available:

```bash
# Simple mock test with duration
spt run mock --duration 30s

# Mock test with custom settings
spt run mock \
    --threads 8 \
    --object-size 512KB \
    --object-count 1000
```

### S3 Tables

See [S3_TABLES.md](S3_TABLES.md) for full documentation. Quick examples:

```bash
# TPS test: 10 concurrent Iceberg writers for 5 minutes
spt run tables \
    --endpoint https://s3tables.us-east-1.amazonaws.com \
    --access-key "$AWS_ACCESS_KEY_ID" \
    --secret-key "$AWS_SECRET_ACCESS_KEY" \
    --table-bucket my-bucket \
    --test-vector tps \
    --concurrent-writers 10 \
    --duration 5m

# Catalog test: 100 namespaces x 100 tables, 5m read phase
spt run tables \
    --endpoint https://s3tables.us-east-1.amazonaws.com \
    --access-key "$AWS_ACCESS_KEY_ID" \
    --secret-key "$AWS_SECRET_ACCESS_KEY" \
    --table-bucket my-bucket \
    --test-vector catalog \
    --namespace-count 100 \
    --tables-per-ns 100 \
    --duration 5m
```

### RDMA-Accelerated Write

```bash
spt run write \
    --endpoints https://ecs.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 4MB \
    --duration 5m \
    --use-rdma \
    --rdma-threshold 1MB
```

### AWS SDK Driver

```bash
# Write using the AWS SDK driver instead of the default Netty driver
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --s3-driver aws \
    --cleanup
```

### Checksum Validation

Enable per-object (or per-part, when using multipart upload) checksum validation with `--checksum`:

```bash
# Write with CRC32C checksums
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --checksum crc32c \
    --cleanup
```

```bash
# Multipart upload with per-part SHA-256 checksums
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1GB \
    --part-size 64MB \
    --object-count 50 \
    --checksum sha256
```

Supported algorithms: `crc32`, `crc32c`, `sha1`, `sha256`, `crc64-nvme`. The flag works with the default Netty driver, the AWS SDK driver (`--s3-driver aws`), and the RDMA driver (`--s3-driver rdma` / `--use-rdma`).

### Data Compressibility & Deduplication

Use `--object-data-compressibility` and `--object-data-dedupable` to shape the generated object data for storage-efficiency benchmarks. These controls are useful for testing how a storage target handles compressible or deduplicated data.

```bash
# Write 75% compressible data (each 4KB chunk: ~1KB random + ~3KB zeros)
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --object-data-compressibility 75
```

```bash
# Write dedupe-resistant data (per-4KB anti-dedupe stamping)
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 4MB \
    --duration 5m \
    --object-data-dedupable=false
```

```bash
# Combine both: 50% compressible + dedupe-resistant
spt run write \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 4MB \
    --duration 10m \
    --object-data-compressibility 50 \
    --object-data-dedupable=false
```

**How it works:**

- **Compressibility** (`--object-data-compressibility`): Each 4KB chunk of generated data is split into a pseudo-random (incompressible) portion and a zero-filled (compressible) portion. At 75%, each 4KB chunk contains ~1KB random data and ~3KB zeros. The target percentage is an input characteristic, not an exact compression-ratio guarantee -- actual ratios depend on the storage system's compression algorithm.

- **Dedupe resistance** (`--object-data-dedupable=false`): Every 4KB of the output stream is stamped with a 16-byte header containing a deterministic 64-bit object identifier and an 8-byte absolute stream offset. This practically eliminates inline deduplication for full-object writes on typical fixed/variable chunking systems. The stamp is deterministic: the same object produces the same byte sequence on repeated reads. The stamp overhead (~0.39%) slightly reduces the effective compressibility of the data.

**Constraints:**

- `--object-data-compressibility` must be in the range `[0, 100]`. Values outside this range are rejected.
- `--object-data-dedupable=false` is incompatible with file-based data input (`item.data.input.file`). If both are configured, the engine rejects the configuration with a clear error.
- When `--object-data-dedupable=false` is set, data integrity verification is disabled in incompatible paths and a warning is logged. Full stamp-aware verification is planned for a future release.

### Target dedupe ratio

`--object-data-dedupe-ratio R` generates data whose dedupe ratio is R: the logical bytes written divided by the distinct bytes among them, counted in fixed blocks. SPT generates data whose dedupe ratio approaches R as data accumulates, at fixed block sizes from 4 KiB up to the unit U (`--object-data-dedupe-unit`, default `128KiB`) that divide U, for full-object writes. Only a block size that divides U keeps R. Other sizes lose ratio: R = 3 gives about 2.65 at 12 KiB blocks with U = 128 KiB. U is a power of two from 4 KiB to 4 MiB; with `--engine-override item.data.input.layer.size` set, U may be as large as that layer size, and the engine checks the exact bound.

SPT does not claim that an array will report R. The array's reported ratio depends on its chunking, alignment, compression order and accounting.

```bash
spt run write -e http://s3.example:9000 -a KEY -s SECRET -b bench \
  --object-data-dedupe-ratio 3:1 --object-data-dedupe-unit 128KiB
```

The unit and salt are recorded in `defaults.yaml` under `item.data.dedupe` and in `spt_run_params.json`. When the ratio is active and no `--object-data-dedupe-salt` is given, the CLI draws a salt at random once per run. Each step derives its own salt from the run salt, so steps and runs do not repeat unique blocks.

Limits:

- **Array behaviour.** The array must deduplicate fixed blocks of a grain G with 4 KiB ≤ G ≤ U that divides U, with objects stored block-aligned. A grain of 2U collapses the ratio to about 1.3 at R = 3. A constant header in front of the data, or unaligned packing of objects, also lowers the ratio.
- **Multipart part size.** The assembled object keeps the object's own block boundaries whatever the part size. Arrays that align each multipart part separately lose ratio when the part size is not a multiple of U. SPT warns when `--part-size` is not a multiple of the unit and the ratio is active; the run still starts.
- **Content-defined chunking.** Arrays that chunk by content lose ratio at the default unit. For such arrays, raise the unit, for example to `512KiB`. At R = 3 that recovers about 2.5 to 2.8 at 8 to 64 KiB average chunks.
- **Compress before dedupe.** A compression window larger than U collapses dedupe.
- **Small runs.** R is a target that the measured ratio approaches as data accumulates. The first copy of each duplicate-pool slot is distinct, so a run adds up to one layer (4 MiB at the defaults) of distinct bytes to its unique blocks: after L logical bytes the ratio is about L / (L/R + the pool bytes written). At R = 3 a single 1 MiB object measures 1.0, 100 such objects about 2.7, and a fill of 50 × R × the layer size (600 MiB at R = 3) is expected to measure about 2 % below R from the pool bytes alone. Object names and counts spread a measurement around that estimate: such fills have measured up to 3.5 % below R. Few objects, or objects smaller than U, also spread around 1/R unique blocks. Judge an array's ratio on a fill well above that size.
- **Large fills.** At the defaults the duplicate pool has 32 slots (layer size divided by U). On large fills each slot carries very high reference counts on the array (about 9 million each at 51 TB, R = 3), which may hit an array's per-block reference limits. A larger `item.data.input.layer.size` adds slots at the cost of a longer warm-up before the ratio converges; a larger U means fewer slots.
- **Scope.** The ratio is promised for full-object writes (PUT and multipart create). Updates, appends and ranged updates are best effort. It does not apply to server-side copies, `s3-tables`, `read --items-file`, `delete`, `list` or `stat`.
- **Salts.** Serial names written twice within one step repeat unique blocks. Different steps and runs draw different salts, so they do not repeat each other's unique blocks. Give the same `--object-data-dedupe-salt` to reproduce the bytes: each step's salt comes from the run salt and the step's place among the run's ratio steps, so the same command with the same salt writes the same bytes when the object names, their order, sizes, offsets and data settings are also the same. Random object names differ between runs, and so do their bytes. A salt of 0 is refused, because the engine reads `item.data.dedupe.salt: 0` as no salt and draws a run salt itself; omit the flag to draw one.
- **Engine overrides.** An `--engine-override` that sets `item.data.dedupe` keys, or replaces `item.data` or `item` as a whole, can change what the flags set. SPT then warns, lists the engine's values under Selected Options, and records them as `ObjectDataDedupeEffective` in `spt_run_params.json` next to the requested values. The run still starts, with the engine's values.
- **Replay.** `spt replay` does not carry a ratio. The replayed workload writes ordinary data.
- **Mixed versions.** A step that sets a ratio is refused at start (exit 1) when a worker runs an SPT that cannot honour it. The entry's message counts the lacking engines without naming their addresses; the addresses are in the entry's engine error log. With `storage.targetBucket.provision: true` the bucket check and creation run before workers are contacted, so a refused step can leave that bucket in place. The refusal writes no slice, so the run never mixes ordinary data into a ratio run. Run the same SPT version on the entry and every worker. The entry also warns once per step about workers on a different build; that warning never refuses the step.
- **Legacy verify.** With a ratio set, the engine turns `item.data.verify` off with a warning. Use `write-verify` to check the data as it is written, as described in [S3 Persisted-Data Integrity Verification](S3_INTEGRITY.md). `read-verify` takes no ratio flags and refuses an env ratio, even with `--object-data-dedupe-ratio 0`; unset `SPT_OBJECT_DATA_DEDUPE_RATIO` for it.

### Mixed Workload

The `mixed` workload runs GET, PUT, DELETE, and STAT operations concurrently with configurable weights. A seed phase pre-creates objects, then the benchmark phase issues operations at the specified distribution for the given duration.

```bash
# Default 4-op mix (GET 45% / STAT 30% / PUT 15% / DELETE 10%) for 5 minutes
spt run mixed \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --seed-objects 5000
```

```bash
# Heavy-read mix with cleanup
spt run mixed \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 32 \
    --object-size 256KB \
    --duration 10m \
    --get-distrib 70 --put-distrib 20 --delete-distrib 5 --stat-distrib 5 \
    --cleanup
```

```bash
# GET/PUT-only mix (no deletes or stats)
spt run mixed \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --get-distrib 60 --put-distrib 40 --delete-distrib 0 --stat-distrib 0
```

```bash
# Use a pre-existing item set (skip seed), with AWS SDK driver
spt run mixed \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket benchmark-test \
    --threads 16 \
    --object-size 1MB \
    --duration 5m \
    --read-items-file ./results/w-1mb-*/w-1mb-*.items.csv \
    --s3-driver aws
```

**How it works:**

1. **Seed phase** — writes `--seed-objects` objects to populate the read/delete pools. Skipped when `--read-items-file` is provided.
2. **Mixed benchmark** — runs for `--duration`, issuing operations at the specified weights. The engine's `MixedLoad` step draws from the item set for GETs, STATs, and DELETEs while PUTs create new objects. PUT-created objects are eligible for DELETE during the benchmark. Exact final reporting of PUT-created objects that remain after mixed DELETEs is deferred.
3. **Cleanup** (optional, `--cleanup`) — deletes the seed objects and any objects created by PUT operations during the benchmark.

### Distributed / Attach Mode

If operators have already started SPT worker containers, `spt` can attach to those workers and only launch the entry node:

```bash
spt run write \
    --test-hosts entry,worker1,worker2 \
    --attach-existing \
    --endpoints http://minio:9000 \
    --access-key demo \
    --secret-key demo123 \
    --bucket perf-test \
    --threads 8 \
    --object-size 1MB \
    --object-count 2000
```

Notes:
- Workers must already serve the run's API port (`--api-port`, default 9999) and RMI registry port (`--rmi-registry-port`, default 1099). `spt` starts no worker, so a worker on other ports fails the run's readiness wait; start one for other ports with the engine options `--run-port=<api-port>` and `--load-step-node-port=<rmi-registry-port>`.
- `spt` still launches and manages the entry node; worker containers remain untouched during shutdown. At the end of a run, normal or interrupted, `--shutdown-on-complete` asks only the entry node to shut down, which ends its run, so the attached workers keep running and the next run can attach to them again. Whoever started a worker stops it.
- The workers' steps end only when the entry ends its run. If the entry dies or can't be reached mid-run, or an interrupted run's entry takes more than 10 seconds to stop its run, a worker's step keeps running for a while: only a count limit stops a worker's step on its own. Otherwise the worker stops and closes it 120 seconds after the entry's last call, and a run whose entry loses its step on a worker fails, since the totals can leave out all of that worker's operations. `POST /shutdown`, the end of the worker process, or `DELETE /run` on the worker naming that run stop it sooner, and are the only way to stop a step whose entry died before its first call after starting that step. After a failed or interrupted attach run, check the workers and restart them before the next run.
- `--items-file` and the other item files are copied only to the entry node, not to the attached workers.
- `spt` does not check or pull the engine image on attached worker hosts; the engine identity check still compares the build of each attached worker that takes part in the run.
- The host list must include at least one worker; the tool enforces this when `--attach-existing` is set.

### Headless CI Mode

```bash
spt run write \
    --headless \
    --endpoints https://s3.example.com \
    --access-key "$S3_ACCESS_KEY" \
    --secret-key "$S3_SECRET_KEY" \
    --bucket ci-bench \
    --threads 8 \
    --object-size 1MB \
    --duration 2m \
    --auto-terminate-seconds 300 \
    --verbose
```

### TUI Live View Indicators

When you launch the interactive TUI (`spt run` without `--headless`), the Host column reflects the orchestrator's lifecycle phases:

- Red — the node is still pending; SSH/Docker contact has not succeeded yet or the host dropped offline.
- Blue — the node has been contacted, the container is starting, or `/ready` is reachable, but metrics are not flowing yet.
- Green — the node is responding to metrics polls and streaming data successfully.

If a node regresses (for example metrics parsing fails while `/ready` stays healthy), the indicator automatically drops from green back to blue so you can spot transient issues without mistaking them for a full outage.

---

## Infrastructure Command: `spt verify`

The `verify` command validates that distributed testing infrastructure is properly configured and ready for coordinated SPT benchmarks.

### Purpose

Distributed SPT testing requires multiple nodes to be properly configured with:
- Docker installed and accessible
- Network connectivity between nodes
- Required ports available (RMI registry: 1099 and REST API: 9999 by default)
- Ability to run SPT containers in node mode

The `verify` command performs comprehensive pre-flight checks to ensure all nodes meet these requirements.

### Syntax

```bash
spt verify [--test-hosts <hosts>] [options]
```

**Note**: If `--test-hosts` is not specified, spt first looks for a `HOSTS` environment variable (from OS or `.env`). If not set, it defaults to localhost (127.0.0.1).

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `--test-hosts` | `""` (localhost) | Comma-separated list of hosts to verify |
| `--min-hosts` | `0` (all) | Minimum number of hosts that must pass |
| `--network-mode` | `host` | Docker network mode: `host` (required for RMI) or `bridge` |
| `--api-port` | `9999` | REST API port the test engine serves and verify checks |
| `--rmi-registry-port` | `1099` | RMI registry port the test engine serves and verify checks. `spt run` takes the same flag for every engine in a run |
| `--rmi-port-start` | `40000` | No effect; kept for compatibility. The engine serves RMI on the registry port |
| `--rmi-port-count` | `10` | No effect; kept for compatibility |
| `--force-cleanup` | `false` | Automatically clean up conflicting containers without prompting |
| `--use-rdma` | `false` | Include RDMA hardware and configuration checks |
| `--interfaces` | `""` (none) | Plan each node's NIC set: `auto`, or a comma-separated list of interface names, IPv4 addresses or RDMA devices. Reads `SPT_INTERFACES` when not given |
| `--host-interfaces` | `[]` | Replace `--interfaces` on one host: `<host>=<value>`, repeatable, also from `SPT_HOST_INTERFACES`. `none` lists that node's NICs without a plan. |
| `--endpoints`, `-e` | `[]` | S3 endpoint URLs to plan Paths for with `--interfaces`. With a NIC set, reads `S3_ENDPOINTS`, then `S3_ENDPOINT`, when not given |
| `--slice-endpoints` | `false` | Plan each node's slice of the endpoints, as a distributed run with `--slice-endpoints` |
| `--threads`, `-t` | `1` | Concurrency limit whose per-NIC permit shares the plan shows. With a NIC set, reads `THREADS` when not given |
| `--workload` | `write` | With `--use-rdma` and a NIC set, the run's workload for the [RDMA pool lines](#rdma-pools): `write`, `read`, `mixed` or `delete` |
| `--object-size` | `""` | The run's object size, which turns the RDMA pool lines on |
| `--part-size` | `""` | The run's multipart part size |
| `--mpu-concurrent-objects`, `--mpu-concurrent-parts` | `0` | The run's multipart limits |
| `--items-file`, `--read-items-file` | `""` | The read or mixed run's item file, read on this host, which also turns the RDMA pool lines on |
| `--rdma-threshold` | `1MB` | The run's minimum object size for RDMA |
| `--rdma-buffer-pool` | `true` | `false` turns the pool off, which has nothing to preview |
| `--rdma-pool-shortfall` | `fail` | What a short pool does: `fail` fails the check, `warn` warns. Also from `RDMA_POOL_SHORTFALL` |
| `--attach-existing` | `false` | The run attaches to its workers, which the CLI cannot size |

### Verification Process

For each specified host, the verify command:

1. **Checks Connectivity** — local Docker API access or remote SSH connectivity
2. **Validates Docker** — daemon running, API accessible, version compatibility
3. **Detects Port Conflicts** — checks the RMI registry and REST API ports (`--rmi-registry-port` and `--api-port`), identifies existing SPT containers
4. **Starts Test Container** — launches SPT in node mode on those ports, validates startup and port mapping
5. **Verifies Services** — waits up to 30 seconds for the RMI registry and the REST API on those ports; if they are not all reachable by then, names the ports last seen closed and any port it got no result for, or says that each port was seen open but never all at once
6. **Lists NICs** — reads the node's interfaces and RDMA devices in the test container and, with `--interfaces`, plans the node's NIC set
7. **Performs Cleanup** — removes test container, ensures clean state

With `--use-rdma`, the RDMA readiness check reads port 1 of every RDMA device in the container, not only the first.

### NICs and the NIC Plan

Each node's report ends with its NICs, read in the test container by the SPT 5.17 or later image: the interface, its state, IPv4 address and prefix, speed, MTU and NUMA node, its RDMA device, the port of its RoCE v2 GIDs and the GID index of each address, and the other interfaces on the same physical port. DC support and the RoCE active MTU of the RDMA devices are read with `--use-rdma`, and show `?` without it. Without `--interfaces`, the list is information only and checks nothing, and verify reads none of the endpoint and `THREADS` variables: a node whose image predates the list shows `NICs: not listed` with the reason, and passes or fails as before.

With `--interfaces`, verify plans the node's NIC set for the S3 endpoints as a run would, and adds a `NIC Plan` check. The plan shows:

- the endpoints the node targets and its NIC set;
- each interface, whether it is used, with the source address it uses and, with RDMA, that address's GID index, its Paths, its permit share at `--threads` and the endpoints it serves, or why it is not used;
- each pairing group, with its Paths, each a NIC paired with an endpoint it serves;
- the failures, each with its fix when there is one, and the warnings;
- the node's policy routing rules other than the defaults, which the NIC choice does not follow: it uses connected subnets and the main routing table only.

With `--host-interfaces`, each node plans with its own value, and a `none` node only lists its NICs. A node whose plan has a failure fails verification; warnings do not. With `--slice-endpoints`, each node plans its own slice of the endpoints, the entry node first and the workers in `--test-hosts` order, as a distributed run slices them. `--interfaces` needs the S3 endpoints and `--network-mode host`: a container on a bridge network sees only its own interface, and verify says so in the NIC list.

```text
  NICs (engine 5.17.0):
    INTERFACE  STATE  ADDRESS           SPEED  MTU   NUMA  RDMA      PORT  GID  DC   ROCE MTU  SHARES PORT WITH
    eno8303    up     198.51.100.10/24  1G     1500  0     -         -     -    -    -         -
    ens2np0    up     192.0.2.11/24     400G   9000  0     mlx5_0    1     3    yes  4096      -
    ens5f0np0  up     192.0.2.21/24     200G   9000  0     bnxt_re0  1     3    no   4096      -
    ens10np0   up     192.0.2.12/24     400G   9000  0     mlx5_1    1     3    yes  4096      -
  NIC plan (--interfaces auto, RDMA): ok
    Endpoints: 192.0.2.101:9000, 192.0.2.102:9000
    NIC set: ens2np0, ens10np0
    Permits at --threads 64: 32 per NIC
    eno8303    not used: no endpoint on its subnet
    ens2np0    used from 192.0.2.11 (GID 3): 1 Path, 32 permits; serves all 2 endpoints
    ens5f0np0  not used: RDMA device without DC support
    ens10np0   used from 192.0.2.12 (GID 3): 1 Path, 32 permits; serves all 2 endpoints
    Group 1: ens2np0, ens10np0; 2 endpoints, 2 Paths
      ens2np0 → 192.0.2.101:9000
      ens10np0 → 192.0.2.102:9000
```

The plan uses the same rules as a run with `--interfaces` for the same endpoints, NICs and slices; [Network Interfaces](NETWORK_INTERFACES.md) describes them and the host settings they check. It does not reproduce exact-output participation: a step that must write an exact object count smaller than the node count runs only on the first nodes, and slices the endpoints over those nodes alone, so verify's slices can differ from that step's.

### Examples

```bash
# Verify localhost (default)
spt verify

# Verify three remote nodes
spt verify --test-hosts "root@node1,root@node2,root@node3"

# Partial cluster readiness (2 of 4 must pass)
spt verify --test-hosts "node1,node2,node3,node4" --min-hosts 2

# Automated cleanup of conflicts
spt verify --test-hosts "test1,test2" --force-cleanup

# Verify this host beside a running engine that holds ports 1099 and 9999
spt verify --api-port 19100 --rmi-registry-port 11099

# Include RDMA hardware checks
spt verify --test-hosts "rdma1,rdma2" --use-rdma

# Preview each node's NICs and Paths for a run's endpoints
spt verify --test-hosts "rdma1,rdma2" --use-rdma --interfaces auto \
  -e http://192.0.2.101:9000,http://192.0.2.102:9000 --slice-endpoints --threads 64

# Preview the RDMA pools and direct memory of a read run on those NICs
spt verify --test-hosts "rdma1,rdma2" --use-rdma --interfaces auto \
  -e http://192.0.2.101:9000,http://192.0.2.102:9000 --threads 96 --workload read --object-size 1GiB
```

### RDMA pools

With `--use-rdma`, a NIC set and the run's workload flags (`--object-size`, or an item file), verify previews the estimate `spt run` makes, from the same planner, run on each node in a short-lived container:

```text
RDMA pools on rdma1 (shortfall: fail):
  Step seed: needs 192GiB
    Driver 1 PUT: 1GiB in the 1GiB class, from --object-size
      NIC ens1f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens2f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens3f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens4f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
  Step read: needs 192GiB
    Driver 1 GET: 1GiB in the 1GiB class, from seed
      NIC ens1f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens2f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens3f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
      NIC ens4f0np0: minimum 24, cap 25, need 24GiB (24 x 1GiB)
  Checks at 192g: each pool within its budget: passes (needs 192GiB); the process limit: passes (needs 104GiB); the steps need 192GiB
  Pools hold: 96GiB, which is what capacity is compared with
  Capacity: 1016GiB from host memory of 1024GiB, less 4GiB heap and a 4GiB reserve
  MaxDirectMemorySize: the CLI would set 192g
  Pre-warm: makes 96GiB resident
```

Each step shows each driver's demand: zero, known or unknown, with where its sizes came from: the setting, the file, or the step that writes the file. The checks are given at the value the engine would run with: the one the CLI would set, the one in `SPT_JAVA_OPTS`, or the shipped default. With `--attach-existing`, a worker's limit is its own, so verify says only its engine can check it. A short pool fails verification under `--rdma-pool-shortfall=fail`, the default, and warns under `warn`. Pools that fit under a limit above the capacity warn under either, and never fail it. Without a NIC set, without `--use-rdma` or without those flags, verify shows none of these lines. See [S3-RDMA with a NIC set](S3_RDMA.md#nic-sets) for the rules.

### Output Interpretation

- **READY**: Minimum required nodes passed all checks
- **NOT READY**: Insufficient nodes passed verification

---

## Observability Command: `spt status`

The `status` command provides a concise snapshot of the nodes participating in a run. It polls each host's SPT API (`/ready`, `/health`, `/status`, and `/metrics/json`) with short timeouts and prints readiness, run state, and the most recent metrics sample.

### Syntax

```bash
spt status [--test-hosts <hosts>] [--api-port <port>]
```

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `--test-hosts` | `""` (localhost) | Comma-separated hosts to inspect |
| `--api-port` | `9999` | SPT REST API port to query |

### Example

```bash
$ spt status --test-hosts entry,worker1
Node status (port 9999)
✅ [entry] entry: READY (http 200, status=ready, node=entry:9999)
  run: state=RUNNING, run=1795061536976
  metrics: state=RUNNING, completion=26%, overall=7%, sample=2026-11-19T04:12:18Z (31.819964ms ago)
✅ [worker] worker1: READY (http 200, status=ready, node=worker1:9999)
  run: state=IDLE
  metrics: state=RUNNING, completion=12%, sample=2026-11-19T04:12:19Z (7.37238ms ago)
```

The `[entry]`/`[worker]` label is the node's current `/ready` role, so between runs every node, the last entry included, shows `[worker]`. The entry's `run=` is the run id it accepted, shown while the run is active and after it ends; a worker's `/status` stays `IDLE`, so its line has no run id.

### When to Use

- Spot-check distributed runs from another terminal without streaming full logs.
- Confirm that pre-started workers in `--attach-existing` workflows remain healthy.
- Quickly identify which node is lagging (e.g., stuck in `starting`, no metrics).

---

## Maintenance Command: `spt update`

The `update` command checks GitHub Releases for newer SPT CLI binaries and can
install a verified release binary. Release downloads are checked against the
release `SHA256SUMS` file before any output file or running binary is replaced.
This is integrity verification, not signed authenticity verification.

### Syntax

```bash
spt update [--check] [--pre] [--yes] [--timeout 30s] [--output <path>] [--token <token>]
```

### Options

| Flag | Default | Description |
|------|---------|-------------|
| `--check` | `false` | Report current/latest CLI versions without downloading or writing files |
| `--pre` | `false` | Include prerelease tags such as `-rc.1` when selecting the latest release |
| `--yes`, `-y` | `false` | Skip the interactive confirmation prompt for self-replacement |
| `--timeout` | `30s` | Network timeout for GitHub API and asset downloads |
| `--output` | `""` | Write the release binary to an explicit path instead of replacing the running binary |
| `--token` | `""` | GitHub token for rate limits/private assets; prefer `SPT_GITHUB_TOKEN` or `GITHUB_TOKEN` |

### Exit Codes for `--check`

| Exit code | Meaning |
|-----------|---------|
| `0` | Check succeeded and the CLI is already up to date |
| `10` | Check succeeded and a newer release is available |
| `1` | Check failed, for example due to network, rate-limit, parse, or unsupported-platform errors |
| `2` | Argument error, such as `--check` with `--output` or `--yes`, or a non-positive `--timeout` |

`--check` prints one stable line, for example:

```text
current=5.10.4 latest=5.11.0 available=true
```

### Notes

- Local/dev builds such as `dev`, `*-dev+<commit>`, and `*-SNAPSHOT` refuse running-binary self-update so local development binaries are not overwritten by a GitHub release.
- Dev builds may still use `--output <path>` to download and verify a release binary without replacing themselves.
- Windows running-binary self-update is disabled for now; use `--output <path>` to download a verified Windows release binary.
- Before downloading assets for running-binary replacement, `spt update` verifies that the resolved target can be replaced and reports whether to re-run with elevated privileges or use `--output`.
- If `SPT_IMAGE` is set, self-update warns that engine runs will continue using the pinned image until the override is changed or removed.
- `--check` does not query GHCR and does not create or truncate the default `spt.log`; an explicitly supplied `--log-file` is still honored.

---

## Implementation Status

| Feature | Status |
|---------|--------|
| `write` workload | Implemented |
| `list` workload | Implemented |
| `read` workload | Implemented |
| `mock` workload | Implemented |
| `tables` workload (S3 Tables / Iceberg) | Implemented |
| `verify` command | Implemented |
| `status` command | Implemented |
| `update` command | Implemented (`--output` only for Windows self-update) |
| Post-test cleanup (`--cleanup`) | Implemented |
| Auto-results retrieval | Implemented |
| Save/reuse item lists (`--save-items` / `--items-file`) | Implemented |
| Checksum validation (`--checksum`) | Implemented |
| RDMA acceleration | Implemented |
| TUI live dashboard | Implemented |
| Headless / CI mode | Implemented |
| Distributed multi-host orchestration | Implemented |
| `mixed` workload | Implemented |
| Data compressibility control (`--object-data-compressibility`) | Implemented |
| Anti-dedupe stamping (`--object-data-dedupable`) | Implemented |
| Target dedupe ratio (`--object-data-dedupe-ratio`) | Implemented |
| Post-quantum TLS (`pqcMode`: `off`/`prefer`/`require`) | Implemented |
| `delete` workload | Implemented |
| `results` command | Planned (stub exists) |

### Disable direct dispatch

Supported engine drivers use completion-driven direct dispatch by default.
Set `SPT_JAVA_OPTS=-Dspt.dispatch.direct=false` in the environment of the SPT CLI
to use dispatcher scheduling. Preserve any other required JVM options in that
variable. The setting applies when the engine driver is constructed, so restart
the workload to change it. Drivers without direct-dispatch support continue to
use dispatcher scheduling regardless of this setting. See the
[engine documentation](../../engine/README.md#direct-dispatch).
