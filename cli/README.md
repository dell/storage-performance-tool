# spt - Spt CLI Wrapper

A modern command-line interface wrapper for the Spt benchmarking tool, designed to simplify S3-compatible storage performance testing.

## Overview

`spt` provides a user-friendly interface to execute various benchmark tests against S3-compatible storage endpoints. It wraps the Spt benchmarking tool with an intuitive CLI similar to Docker's command structure and includes both an interactive TUI (Terminal User Interface) and a headless mode for automated environments.

## Quick Start

```bash
# Build the tool
git clone https://github.com/dell/storage-performance-tool.git
cd storage-performance-tool/cli
make build

# Run a simple mock benchmark (no S3 endpoint required!)
./spt run mock --duration 30s --threads 4
```

**TUI Navigation Tips:**
- Press **'g'** to show/hide the performance graphs (they start hidden)
- Press **'m'** to show/hide the spt messages window (also starts hidden)
- Press **TAB** to switch between viewports
- Use **arrow keys** or **j/k** to scroll
- Press **'q'** or **Ctrl+C** to quit

The mock mode is perfect for demos and testing without any storage setup. You'll see real-time performance data once you press 'g' to reveal the charts!

Once comfortable with the tool, try a real S3 benchmark:

```bash
# Run a write benchmark against S3
./spt run write \
  --endpoints http://your-s3:9000 \
  --access-key your-key \
  --secret-key your-secret \
  --bucket test-bucket \
  --duration 1m \
  --threads 8 \
  --object-size 1MB
```

Need to profile how fast an existing namespace can be enumerated? The list workload reuses the same credential handling but never creates or deletes data:

```bash
# Run a list benchmark against S3 and stop after two minutes
./spt run list \
  --endpoints https://s3.example.com \
  --access-key "$S3_ACCESS_KEY" \
  --secret-key "$S3_SECRET_KEY" \
  --bucket analytics-data \
  --prefix reports/2025/ \
  --threads 4 \
  --auto-terminate-seconds 120
```

Tip: If you omit both `--object-count` and `--duration`, the list workload will continue until you stop it. Always set `--auto-terminate-seconds` for unattended runs so CI jobs do not hang: at the deadline the CLI stops the run (through the engine API with auto-results on, the default, or through shutdown and container stop with `--auto-results=false`), keeps its results, and exits 0 if the run was healthy up to then and the stop is confirmed. A DELETE or verification workload stopped at the deadline exits 1, because it did not complete. The deadline starts after the CLI has connected to the hosts and covers engine start-up, launch and the run.
Authentication defaults to Signature Version 4. Add `--auth-version 2` only when working with a legacy S3 implementation that rejects SigV4.

For read benchmarks, `spt` can seed an item set automatically and optionally widen read randomness within each fetched batch:

```bash
# Seed 5,000 objects, then read them with bounded batch-local shuffling
./spt run read \
  --endpoints https://s3.example.com \
  --access-key "$S3_ACCESS_KEY" \
  --secret-key "$S3_SECRET_KEY" \
  --bucket benchmark-test \
  --threads 16 \
  --object-size 10KB \
  --seed-objects 5000 \
  --duration 5m \
  --shuffle \
  --shuffle-batch-size 512000 \
  --cleanup
```

For persisted-data qualification, use `write-verify` to write each object with
versioned SHA-256 metadata and either read it back once or preserve its manifest
for later campaigns, then use `read-verify` for later checks. These are
correctness workloads, not ordinary benchmarks; corruption returns exit code
`20` and leaves a resumable `verify-remaining.csv`. A command-line argument error
exits `2` before anything runs. See [S3 Persisted-Data Integrity](docs/S3_INTEGRITY.md).

For an operator-focused DELETE walkthrough, including destructive selection modes,
verification, artifacts, and recovery, see [S3 DELETE](docs/S3_DELETE.md).

Standalone DELETE is a supported destructive workload. Its safe default source owns what it deletes: with
neither `--items-file` nor `--delete-existing`, a count run creates exactly
`--object-count` objects under a
run-unique `spt-delete-<run-id>/` namespace, freezes the successful PUT identities,
then times DELETE against only that canonical manifest. `--prefix` changes the
owned namespace root by itself; it never discovers or selects existing objects. A
duration run instead seeds `--seed-objects`, default 2,500. That default lasts well under
a second on most targets, and a run that attempts every object fails as exhausted, so set
it to at least the DELETE rate you expect times the duration, with margin. Omitting both
count and duration also selects 2,500 objects. Omitting `--object-size` selects 1 KiB rather than
the shared 1 MiB write default. PUT-returned versions are preserved for exact-version
DELETE; objects without a returned version use current-key semantics.

The separate destructive existing-prefix source requires `--delete-existing`, an exact
`--bucket`, and an explicitly supplied, normally nonempty `--prefix`. An empty prefix selects
the whole bucket and therefore requires the additional `--allow-empty-prefix` opt-in; no
interactive confirmation substitutes for either flag. A destructive prefix must not start with
`/`, because the S3 drivers remove that path separator before LIST. SPT lists current keys, freezes and
canonicalizes the complete selection, applies `--object-count` (`0` means all), and refuses an
empty result before any DELETE request. Discovery counts, the selected count, SHA-256, and LIST
provenance are committed with the manifest. Any delimiter-derived shard or returned identity outside
the immutable requested prefix is fatal and removes incomplete artifacts before DELETE. Distributed
discovery also requires one immutable engine identity across all workers. Discovery is an untimed setup step; only
the later standalone DELETE step contributes DELETE request measurements. Keep the namespace quiescent:
a concurrent writer can replace a frozen current-key identity before it is deleted. Existing-prefix
mode does not select versions or delete markers and rejects `--versions=all`.

Seed and DELETE are separate engine steps, so setup time and PUT metrics do not enter
DELETE request latency, duration, or throughput. Any seed failure or incomplete
frozen inventory stops before timed DELETE. Count and duration are mutually exclusive.
Manifest and existing-prefix duration runs use their frozen selections without recycling;
seeded duration runs use their finite seed inventory. Duration is valid only when live-object
requests remain schedulable through the requested deadline. Exhausting the inventory early
invalidates the run and, for seeded mode, requires increasing `--seed-objects`.
`--auto-terminate-seconds`, engine retry, and recycle remain incompatible with standalone
DELETE. If the inventory is smaller than
`threads * delete-batch-size`, the CLI warns once and reports the maximum complete
request waves; it does not auto-calibrate or reject the finite run solely for
concurrency underfill.

Seeded mode alone accepts the optional `--cleanup` flag because only that source is
owned by SPT. Explicit-manifest and existing-prefix modes reject it before orchestration.
After the timed DELETE has drained, the engine first completes any requested
post-verification and freezes the measured step's canonical residual `items.csv`.
Cleanup then runs as a separate ordinary DELETE step over exactly that residual: failed,
unattempted, unresolved, still-present, or verification-inconclusive identities as
applicable. Current-key and exact-version identities are preserved, and retrying an
already-absent target is safe. Cleanup still runs after an operational failure-budget
stop. Its duration, metrics, and errors remain separate from seed and measured DELETE;
partial cleanup is logged once at finalization and never changes the measured verdict or
exit code. Neither the seed inventory nor the pre-cleanup residual is rewritten, so both
remain durable evidence independent of the cleanup outcome.

At the deadline the controller closes request and driver admission across every local or
distributed input slice before permitting recovery on any slice. Identities
still in generator or driver queues are unattempted; identities that reached actual driver
dispatch are attempted and may drain for `load.op.wait.limit` (30 seconds by default).
Their terminal outcomes and latencies remain part of the DELETE measurement. Any dispatched
identity still lacking a terminal result after the bound is unresolved and invalidates the run.
All slices then drain through a bounded coordinator against one step-wide remaining-time budget,
so the wait bound is not multiplied by the input count. The coordinator retains at most one
lifecycle call per frozen input, offers every input each phase, and never duplicates a still-running
call on cleanup retry. A slice that attempted every object in its inventory ran out, which
invalidates the run; each worker decides that from its final counts after the drain, or earlier
once every request has been dispatched, and handing the inventory to the driver's input queue doesn't
count. Each worker retains a semantic verdict; after admission closes, the controller requires a
reached-deadline verdict from every slice, so delayed, missing, or failed evidence cannot validate a
run. The scheduled interval and subsequent drain interval are reported separately. `--threads`
bounds concurrent logical DELETE requests, so a request may contain as many as
`--delete-batch-size` object targets.

Standalone DELETE uses a controller-owned failed-object budget. The default is a new
object-unit policy permitting 100,000 operationally failed DELETE targets; it is not the legacy
failed-operation limit. `--max-failed-objects N` permits exactly N failures and stops only after
the global count becomes greater than N. Alternatively, `--max-failure-percent P` uses cumulative
accepted-plus-operationally-failed object outcomes (0 through 100 inclusive). Zero is enforced
immediately; a positive percentage is evaluated after `--failure-budget-grace` (30 seconds by
default) and always again at completion. The flags are mutually exclusive, and an explicit grace
is accepted only with a positive percentage and must be a whole number of seconds.

Workers publish counters; the controller alone aggregates all local and distributed slices and
makes the stop decision. A breach closes admission, recovers undispatched objects, and drains
already-dispatched requests, so the final failed count may exceed the trigger—the budget is not a
hard cap. Protocol/correctness failures, unresolved targets, setup/discovery/manifest failures,
and verification failures remain fatal outside this operational budget. Cleanup failures are
reported separately and never change the standalone DELETE benchmark verdict or exit code. Missing
terminal counters also fail closed. Successful runs report either completed cleanly or completed
within budget and exit 0; a breach or invalid terminal result reports the policy, threshold, failed
objects, observed percentage, and exits nonzero. Even a 100% budget cannot validate a run with no
fully successful request or no accepted object.

Schema-v4 `failure_policy.outcome` is controller-owned. Live rows use `running`; a reconciled
terminal row uses `completed_cleanly`, `completed_within_failure_budget`, or `failed`. Human output
renders the same terminal distinction. Worker rows do not independently infer the fleet verdict.

Standalone DELETE metrics use explicit units. The existing operation rate and success/failure
counts remain logical API requests: one full-success request succeeds, while a partial or failed
request fails once regardless of batch size. Schema-v4 detail separately reports request outcomes;
selected, attempted, accepted, failed, unattempted, and unresolved object identities; configured
and actual batch counts; current-key versus exact-version targets; and request/object completion.
Multi-bucket counts are bounded to 100 named buckets plus `__other__`; bucket latency is not
created. Result identity records single versus batch mode, configured batch size, and canonical
selection order, and unlike identities are not merged.

DELETE latency remains first request byte sent through first response byte received. Duration is
request formulation through the last response byte. Netty records the request marker when the first
nonempty encoded (or TLS-encrypted) outbound buffer reaches the channel transport and the response
marker on the first nonempty inbound transport buffer, before HTTP headers have been decoded. On
AWS, SPT records CRT's native HTTP-stream `send-start` and
`receive-start` timestamps directly,
including header-only single DELETE, rather than substituting SDK request handoff, publisher
subscription, or body delivery. The wrapper separately records the first received response headers
and the response publisher's actual completion for duration. Transparent retries retain the logical
request's first native send timestamp but replace earlier response timing, so a final failure without
a received response contributes neither stale latency nor fabricated duration. Available
request distributions expose p50, p90, p99, and p99.9. There is no
per-object latency for a batch. Object size, data moved, bandwidth, and TTFB display as N/A. Phase
output distinguishes seed, discovery, pre-validation, scheduled DELETE, drain, post-verification,
cleanup, and total wall time, leaving phases that are not yet applicable unset. Live schema-v4 JSON
uses `null` for a phase until its interval has actually been measured; `0` means an applicable
interval was measured as zero. With verification
disabled, `accepted` always means a logical DELETE API outcome—not confirmed removal—and human and
machine output carry an explicit warning. The existing TUI continues to chart logical request
rate/count while tolerating the additive detail; headless and engine-only output expose it. The
top-level `delete_detail_expected` marker opts standalone rows into strict detail validation;
generic or cleanup DELETE rows without that marker remain compatible even when the engine reports
schema v4.

Fleet schema v4 preserves the existing `nodes_present` remote-address representation and adds
`contributors_present` for the fresh identity set used by completeness checks (`local` plus fresh
remote contributors). Headless DELETE output exposes both fields; stale, duplicate, or incomplete
contributor sets remain partial. A local run is normalized to exactly one `local` contributor before
fleet comparison. After terminal status, the CLI makes three bounded attempts to capture and splice
the controller-authoritative detailed DELETE row before reporting a presentation failure; it does
not report a stale `running` outcome as completed. A 404 with no previously observed standalone
DELETE detail retains compatibility with engines that do not expose the detailed endpoint.

## Features

- **Intuitive CLI**: Docker-style command structure (`spt run`, `spt replay`, `spt results`)
- **Multiple Workload Types**: Support for write, read, write-verify, read-verify, delete, list, mixed, and mock operations
- **Dual Execution Modes**:
  - **Interactive TUI**: Built-in terminal interface for monitoring benchmark progress
  - **Headless Mode**: Non-interactive mode for CI/CD, scripting, and automated environments
- **Real-time Performance Visualization**: Dual synchronized ASCII bar charts showing ops/sec and latency
- **Historical Data Navigation**: Interactive time-based navigation through performance samples
- **Auto-Detection**: Automatically switches to headless mode when no TTY is available
- **Trace File Support**: Comprehensive output capture for debugging and analysis
- **Flexible Configuration**: Extensive command-line options for customizing tests
- **SigV4-First Auth**: Defaults to Signature Version 4 while allowing an opt-in downgrade for legacy V2-only targets
- **Comprehensive Logging**: Configurable file-based logging for debugging
- **Infrastructure Verification**: Pre-flight checks for distributed testing nodes
- **Replay Archived Workloads**: Import archived SPT or legacy Mongoose artifacts and replay the equivalent S3 workload against a current target
- **Target Dedupe Ratio**: Generate data with a chosen dedupe ratio (`--object-data-dedupe-ratio`), with `--object-data-dedupe-unit` and `--object-data-dedupe-salt`. Limits and the mixed-version rule are in [SPT_SYNTAX.md](docs/SPT_SYNTAX.md#target-dedupe-ratio)
- **S3 Compatible**: Works with any S3-compatible storage endpoint

## Installation

### Prerequisites

- Go 1.27.4 or higher
- Docker (Docker daemon must be running)
- Local CI checks: golangci-lint v2.2+ (required for `make ci-local`).

## Lint Policy

We lint production and test code differently to keep tests practical while maintaining strong quality for shipped code.

- Production code: `govet`, `staticcheck`, and `errcheck` are enforced.
- Tests (`*_test.go`): only `unused` is enforced; other linters are intentionally relaxed to avoid noisy failures in mocks and scaffolding.

Run locally:

```bash
make ci-local        # includes two-pass linter enforcement
```

Notes:

- `golangci-lint` v2.2.0 or newer is required. The `ci-local` script checks the version and fails with upgrade instructions if outdated.
- You can still run `make lint`, but `ci-local` is the source of truth for the two‑pass policy.

Dependency management: this project does not vendor dependencies. Builds and tests use Go modules via the module proxy. Ensure your build environment has network access to fetch modules (or a warmed module cache). If your environment requires a proxy mirror, set `GOPROXY` accordingly.

### Docker Requirements

spt requires Docker to be installed and running. The tool uses the Spt container image (`ghcr.io/dell/storage-performance-tool`) to execute benchmarks.

If you encounter Docker-related errors:
- Verify Docker is installed: `docker --version`
- Check Docker daemon is running: `docker ps`
- Ensure you have permission to run Docker commands

**Note on Port Conflicts:** Spt uses port 9999 (Spt standard) for its API. If you see port conflict errors, use the `--force` flag to automatically resolve them, or manually stop any existing Spt containers with `docker stop <container-id>`. For backward compatibility, you can specify a custom API port with `--api-port`.

### Building from Source

```bash
git clone https://github.com/dell/storage-performance-tool.git
cd storage-performance-tool/cli
make build
```

### Installing

```bash
make install
```

This will install the `spt` binary to your `$GOPATH/bin` directory.

## Distributed Testing Support

### Infrastructure Verification

Use the `spt verify` command to validate your infrastructure readiness:

```bash
# Verify local machine (localhost) - perfect for getting started!
spt verify

# Verify all nodes are ready for distributed testing
spt verify --test-hosts "node1,node2,node3"

# Verify with specific user credentials
spt verify --test-hosts "root@server1,root@server2,root@server3"

# Allow partial readiness (at least 2 of 3 nodes must pass)
spt verify --test-hosts "node1,node2,node3" --min-hosts 2

# Automatically clean up conflicting containers
spt verify --test-hosts "node1,node2,node3" --force-cleanup
```

The verification process checks each node for:
- SSH connectivity (for remote nodes)
- Docker daemon availability
- Spt container startup capability
- Ports required for distributed runs:
  - RMI Registry: 1099
  - REST API: 9999 (Spt standard)
- REST API endpoint functionality
- Clean container shutdown

Preflight details (2025‑09):
- Shared logic: `spt verify` and the multi‑host orchestrator share the same preflight checks (Docker, image, ports).
- Image ensure: verify ensures the Spt image exists on each host (pulls if missing).
- Remote Docker: remote hosts are accessed via SSH + Docker CLI (not the Docker SDK `ssh://` transport).

If existing Spt containers are found on ports 1099 or 9999, the tool will:
- In interactive mode: Prompt for resolution (cleanup, skip, retry, abort)
- With `--force-cleanup`: Automatically remove conflicting containers
- Report which containers are blocking ports

### Attaching Prestarted Worker Nodes

Some operator workflows pre-launch Spt worker containers (for example with `--run-node`) and want `spt` to attach without touching those workers. Use the `--attach-existing` flag when running in multi-host mode:

```bash
# entry node first, followed by one or more workers
./spt run write \
  --test-hosts entry,worker1,worker2 \
  --attach-existing \
  --threads 8 \
  --object-size 1MB \
  --object-count 2000
```

Key points:
- `spt` still launches and manages the entry node container; only the worker nodes are reused.
- Workers must already be running the Spt API (`--run-node`) and listening on the run's API port (`--api-port`, default 9999) and RMI registry port (`--rmi-registry-port`, default 1099). `spt` starts no worker, so a worker on other ports fails the run's readiness wait; start one for other ports with the engine options `--run-port=<api-port>` and `--load-step-node-port=<rmi-registry-port>`.
- Preflight checks tolerate expected port usage on worker hosts but continue to flag unknown listeners.
- Attached workers remain unmanaged during shutdown—`spt` stops the entry node but leaves prestarted workers running.
- The workers' steps end only when the entry ends its run. If the entry dies or can't be reached mid-run, or an interrupted run's entry takes more than 10 seconds to stop its run, a worker's step keeps running for a while: only a count limit stops a worker's step on its own. Otherwise the worker stops and closes it 120 seconds after the entry's last call, and a run whose entry loses its step on a worker fails, since the totals can leave out all of that worker's operations. `POST /shutdown`, the end of the worker process, or `DELETE /run` on the worker naming that run stop it sooner, and are the only way to stop a step whose entry died before its first call after starting that step. After a failed or interrupted attach run, check the workers and restart them before the next run.
- The host list must include at least two entries (entry + worker). `spt` enforces this and fails fast otherwise.
- Verification workloads reject `--attach-existing` because SPT cannot establish trusted runtime identity for unmanaged workers.

## Usage

### Interactive Mode (Default with TTY)

When run in a terminal with TTY support, spt displays an interactive interface:

```bash
# Run a mock benchmark with interactive TUI (no S3 required!)
spt run mock --duration 30s --threads 8
# Remember to press 'g' to see the performance graphs!

# Run a write benchmark with interactive TUI
spt run write \
  --endpoints http://minio:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --duration 5m
```

### Headless Mode (Automatic in CI/CD)

When no TTY is available (CI/CD, scripts, etc.), spt automatically runs in headless mode:

```bash
# Auto-detects headless mode in CI/CD environments
spt run write \
  --endpoints http://minio:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --duration 5m

# Force headless mode explicitly
spt run mock --headless --duration 30s

# Headless mode with trace file for debugging
spt run write \
  --endpoints http://minio:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --duration 5m \
  --trace-file benchmark-trace.log

# Mock benchmark with detailed output
spt run mock --duration 1m --threads 16 --verbose --trace-file mock-test.log
```

### Advanced Usage

```bash
# Run with custom settings and logging
spt run write \
  --endpoints http://minio:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --threads 16 \
  --object-size 1MB \
  --object-count 10000 \
  --debug \
  --trace-file detailed-trace.log

# Target multiple S3 endpoints (round‑robin across addrs)
spt run write \
  --endpoints http://s3a:9000,http://s3b:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --threads 32 \
  --duration 10m

# Distributed run with endpoint slicing (each node gets a subset)
spt run write \
  --endpoints http://s3a:9000,http://s3b:9000,http://s3c:9000 \
  --slice-endpoints \
  --test-hosts node1,node2,node3 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --threads 32 \
  --duration 10m

## Multi‑Endpoint Usage

When your S3 system exposes multiple front‑end endpoints, you can tell spt to target all of them in a single run.

- Syntax: use `--endpoints url1,url2` (CSV) or repeat the flag: `--endpoints url1 --endpoints url2`.
- Uniform scheme: all URLs must be `http` or all `https`.
- Ports:
  - If all endpoints share the same port, spt sets a common `node.port` and lists hosts only.
  - If ports differ, spt embeds `host:port` for each address.
- Distributed runs: add `--slice-endpoints` so each Spt node targets a subset of the endpoints (partitioning), reducing cross‑traffic and contention.
- Environment: set `S3_ENDPOINTS="http://s3a:9000,http://s3b:9000"` as a convenient default. Precedence for endpoints is `--endpoints` > `S3_ENDPOINTS` > `S3_ENDPOINT`. Use `S3_AUTH_VERSION` (default `4`) only when you must force Signature Version 2 for legacy storage.

Examples:

```bash
# Simple multi‑endpoint write
spt run write \
  --endpoints http://s3a:9000,http://s3b:9000 \
  --access-key X --secret-key Y --bucket bench --threads 32 --duration 10m

# Distributed with slicing
spt run write \
  --endpoints http://s3a:9000,http://s3b:9000,http://s3c:9000 \
  --slice-endpoints \
  --test-hosts node1,node2,node3 \
  --access-key X --secret-key Y --bucket bench --threads 32 --duration 10m
```

# Generate scenario file without execution
```bash
spt run write \
  --endpoints http://minio:9000 \
  --access-key your-access-key \
  --secret-key your-secret-key \
  --bucket test-bucket \
  --duration 5m \
  --generate-only
```

### Command Reference

#### Global Flags

These flags are available for all commands:

- `--debug`: Run in debug mode (alias for --log-level debug)
- `--log-level string`: Set logging level (debug, info, warn, error) - default: "info"
- `--log-file string`: Specify log file path - default: "spt.log"
- `--log-append`: Append to existing log file (default is to create new)

#### Exit codes

- A command-line argument error (an unknown command or flag, a bad or conflicting flag value) exits `2` before anything runs. A run failure, an unreadable file or a value only the engine checks exits `1`. See [SPT Syntax](docs/SPT_SYNTAX.md#exit-codes).

#### `spt update`

Checks GitHub Releases for newer SPT CLI binaries and can install a verified release binary.

```bash
spt update --check
spt update --yes
spt update --output /tmp/spt-release
```

Key behavior:

- `--check` prints `current=<version> latest=<version> available=<true|false>` without downloading or writing files. Exit code `10` means a newer release is available; `0` means up to date.
- Downloads are verified against the release `SHA256SUMS` file before any output file or running binary is replaced. This is integrity verification, not signed authenticity verification.
- Local/dev builds (`dev`, `*-dev+<commit>`, `*-SNAPSHOT`) refuse running-binary self-update so local development binaries are not overwritten by a GitHub release. Use `--output <path>` to download a release binary separately.
- Windows running-binary self-update is disabled for now; use `--output <path>` to download a verified Windows release binary.
- Before downloading assets for running-binary replacement, `spt update` verifies that the resolved target can be replaced and reports whether to re-run with elevated privileges or use `--output`.
- `--pre` includes prerelease tags, `--timeout` controls GitHub requests, and `--token` can be used for GitHub API rate limits; prefer `SPT_GITHUB_TOKEN` or `GITHUB_TOKEN` over passing a token on the command line.
- If `SPT_IMAGE` is set, self-update warns that engine runs will continue using that pinned image until the override is changed or removed.

#### `spt run <type>`

Executes a benchmark test with the specified workload type.

**Workload Types:**

- `write`: Write-only test, creating new objects
- `read`: Read-only test on pre-existing objects
- `write-verify`: Write objects with v1 SHA-256 metadata, then verify every successful write now or defer readback
- `read-verify`: Verify v1 metadata objects selected by LIST or `--items-file`
- `mixed`: Concurrent GET/PUT/DELETE/STAT with weighted distribution
- `delete`: Measure single-object or batched object deletion performance against a frozen inventory
- `mock`: Run tests with dummy-mock driver (no S3 endpoint required)

**Required Flags (for S3 workloads, optional for mock):**

- Connection: `--endpoints, -e <url[,url,...]>` — one or more S3 endpoint URLs (comma-separated or repeatable). Supplying a single value is fine for the common single-host case.
- Credentials and bucket:
  - `--access-key, -a`: S3 access key credential
  - `--secret-key, -s`: S3 secret key credential
  - `--bucket, -b`: Target bucket for the test

**Workload Definition (one required):**

- `--object-count, -n`: Fixed number of objects to process
- `--duration, -d`: Fixed time duration (e.g., 5m, 1h)

**Optional Flags:**

- `--threads, -t`: Number of parallel client threads (default: 1)
- `--object-size, -o`: Size of each object (e.g., 1MiB, 256KiB, 4GiB; legacy MB/KB/GB suffixes remain accepted as 1024-based aliases)
- `--part-size`: Enable S3 multipart upload with the given part size (e.g., 5MiB, 64MiB; legacy MB remains accepted as a 1024-based alias). The engine schedules multipart objects and parts safely without requiring a `load.batch.size` override. Individual parts are retried automatically (up to 3 times) and incomplete uploads are aborted on failure. Per-part checksums are applied when checksum is enabled. See [`SPT_SYNTAX.md`](docs/SPT_SYNTAX.md) for details
- `--checksum`: Enable S3 checksum validation with the specified algorithm: `crc32`, `crc32c`, `sha1`, `sha256`, `crc64-nvme`. When used with `--part-size`, checksums are applied per part. (env: `SPT_CHECKSUM`)
- `--object-data-compressibility`: Target compressibility percentage for generated object data, 0-100 (default: 0 = fully random). Each 4KB chunk is split into random and zero-filled portions according to the percentage. (env: `SPT_OBJECT_DATA_COMPRESSIBILITY`)
- `--object-data-dedupable`: Whether generated data remains dedupe-friendly (default: true). Set `false` to stamp every 4KB with a unique object-id + offset header that defeats inline deduplication. Incompatible with `--items-file` / file-based data input. (env: `SPT_OBJECT_DATA_DEDUPABLE`)
- `--object-data-dedupe-ratio`: Target dedupe ratio R as `N` or `N:1`, from 1 to 10000 (default: 0 = off; `0` cancels an env ratio). Generated data approaches dedupe ratio R as data accumulates, at block sizes that divide the unit; see [Target dedupe ratio](docs/SPT_SYNTAX.md#target-dedupe-ratio) for the limits. Not with an explicit `--object-data-dedupable`. (env: `SPT_OBJECT_DATA_DEDUPE_RATIO`)
- `--object-data-dedupe-unit`: Dedupe block unit, a power of two from 4KiB (default: 128KiB; up to 4MiB, or the layer size with `--engine-override item.data.input.layer.size`). Needs an active ratio. (env: `SPT_OBJECT_DATA_DEDUPE_UNIT`)
- `--object-data-dedupe-salt`: Run salt, as an unsigned 64-bit decimal or `0x` hex (default: drawn at random once per run). Give the same salt, with the same object names and sizes, to reproduce the bytes. A salt of 0 is refused; omit the flag to draw one. Needs an active ratio. (env: `SPT_OBJECT_DATA_DEDUPE_SALT`)
- `--range-size`: Partial READ length (for example `64KiB`); supported with the Netty S3 driver only.
- `--range-offset`: Fixed partial READ offset, including explicit `0`. Omit it for a random aligned offset selected from inventory size and retained across retries.
- `--range-align`: Alignment in bytes or binary units; omitted, `0`, and `1` mean byte alignment. A fixed offset must be divisible by the effective alignment. Offset/alignment require `--range-size`. A positive `--part-size` conflicts with partial reads.

- `--seed-objects`: Objects to pre-create for `read` benchmarks and duration-based standalone DELETE (default: 2500)
- `--items-file`: Path to a saved `items.csv` for `read`, a canonical manifest for `read-verify`, or, for explicit-manifest DELETE, a canonical manifest or the `items.csv` an S3 `write --save-items` saved. Mutually exclusive with `--delete-existing`. A file that can't be opened, has no items, or has a blank or invalid line ends the run with an error naming the file or line, before any requests from it
- `--delete-batch-size`: Standalone DELETE request size, from 1 through 1000 canonical identities (default 100). Multi-bucket manifests require 1
- `--delete-existing`: Destructive DELETE opt-in that discovers and freezes current keys beneath the exact bucket/prefix before timing
- `--allow-empty-prefix`: Second destructive opt-in required with `--delete-existing --prefix=''` for intentional whole-bucket selection
- `--max-failed-objects`: Operational DELETE object failures permitted before the controller stops scheduling (default 100,000; zero is strict; mutually exclusive with `--max-failure-percent`)
- `--max-failure-percent`: Cumulative operational DELETE object failure percentage from 0 through 100; zero is strict and positive values use the grace period
- `--failure-budget-grace`: Delay before evaluating a positive percentage budget (default 30s; whole seconds only; accepted only with a positive `--max-failure-percent`)
- `--allow-empty-selection`: Permit a clean empty `read-verify` selection to succeed
- `--defer-verification`: `write-verify` only. Stop after durable, nonempty CREATE evidence and preserve `written.csv` for later `read-verify` campaigns. Incompatible with `--cleanup`. (env: `SPT_DEFER_VERIFICATION`)
- `--versions`: `read-verify` bucket/prefix discovery only: `current` (default) or `all`. All-version discovery preserves exact version IDs, excludes and reports delete markers, requires list-version permission, and must not be combined with `--items-file`.
- `--integrity-max-console-failures`: Maximum corruption samples printed to the console (default 20; 0 suppresses samples)
- `--integrity-runtime-identity-tier`: Distributed verification or guarded existing-prefix DELETE runtime proof: `image` (default) or the stronger `payload` tier required for controlled comparisons and release evidence
- `--shuffle`: `read` only. Shuffle items within each fetched read batch before issuing reads.
- `--shuffle-batch-size`: `read` only. Override the read-phase shuffle window used with `--shuffle` (bounded to 1,000,000).
- `--random-objects`: `read` only. Pick each read's object uniformly at random, with replacement, from the engine's share of the item list instead of reading it in order. Each engine holds its share in memory, and an object whose read failed can be picked again. Can't be combined with `--shuffle`. See [Read Objects at Random](docs/SPT_SYNTAX.md#read-objects-at-random).
- `--cleanup`: Best-effort deletion after test completion. For READ with `--items-file`, this deletes objects from the supplied inventory, including objects not created by the current run. Seeded DELETE retries its immutable measured residual in a separate phase; explicit-manifest and existing-prefix DELETE reject it. For `write-verify`, delete only successfully verified objects; unsupported for `read-verify` and deferred verification
- `--provision-target-bucket`: Create a missing target bucket before the phase that writes the run's objects (default true); `false` still checks that every target bucket exists and is accessible. See [Target Buckets](docs/TARGET_BUCKETS.md)
- `--create-prefix`: Deprecated; has no effect and will be removed in the next minor release
- `--output-dir, -O`: Deprecated; has no effect and warns when used. Results always go under `--results-dir` (default `./results`)
- `--generate-only`: Generate scenario file without executing Docker
- `--force`: Resolve supported port conflicts without interaction and permit a known engine build mismatch. It does not override invalid build information or collection failures
- `--api-port`: Spt API port that every engine in the run serves, the entry and every worker (defaults to 9999, legacy: 43234)
- `--rmi-registry-port`: Engine RMI registry port that every engine in the run serves, on local, remote and distributed runs (default 1099); the entry reaches each worker on it. To run several `spt run` instances on the same hosts at once, give each its own `--api-port` and `--rmi-registry-port`, also when a run has a local worker (this host in `--test-hosts`, after the first): those are the only ports a local worker publishes. With `--attach-existing`, the workers must already serve the run's ports ([Attaching Prestarted Worker Nodes](#attaching-prestarted-worker-nodes))
- `--spt-image`: Override the engine image ref. By default, release builds use an image tag matching the CLI version (for example, `...:v5.10.3`) and local/dev builds use `...:spt_dev`.
- `--skip-image-pull`: Skip pulling the Spt image before each run when it is already present locally. A missing non-dev image is still pulled. Dev images such as `spt_dev` are local-only and never pulled, with or without this flag. Same as `SPT_SKIP_IMAGE_PULL` (see image pull control below).
- `--keep-scenario`: Keep the generated JavaScript scenario file after test completes (useful for debugging)

See [Partial-object READs](docs/PARTIAL_READS.md) for examples, response rules, mutable datasets, and result semantics.

Partial reads apply only to the READ phase. Size must be positive and the inclusive endpoint must fit a signed 64-bit integer. Fixed spans are sent unchanged, including out-of-bounds spans; random selection fails locally when the recorded object size is too small. Success requires a structurally valid, complete HTTP 206 response with the exact requested bytes. Inventory size is preserved when objects change, and content is not verified. READ-VERIFY, MIXED, AWS S3, and native S3-RDMA are unsupported. Count and duration runs recycle successful partial reads; failures retire the item, except with `--random-objects`, where an object whose read failed stays in the pool and can be picked again. When range flags are enabled, merged engine overrides must keep legacy ranges, verification, metadata-only reads, tagging, and recycled content updates disabled, and any explicit network timeout must be positive. Set the partial-read policy with the range flags; global `load.op.read.range` overrides would also affect preparation and cleanup. Ordinary READ and WRITE runs (range flags omitted) showed no regression in the v5.15.2 release performance check against v5.14.2, the last release before partial reads; that check does not isolate the partial-read cost or include partial-read workloads, and no partial-read performance figures are published. See the feature guide for current limitations.

The public `delete` command's explicit-manifest mode takes a canonical manifest with the exact CSV
header `bucket,key,size,version_id`, or a saved S3 items file (below), performs strict
CSV validation and identity conflict checks before orchestration, de-duplicates identical rows,
and rejects an empty selection. An optional `--bucket` value asserts every source row; omitting it
allows multiple buckets when `--delete-batch-size=1`. `--object-count` caps objects only after the
manifest is globally canonicalized, and SPT records source/unique/selected counts and the staged
SHA-256. Canonical selection order is deterministic but can differ from another tool's input order.
Duration mode uses the complete frozen selection without recycling and rejects early inventory
exhaustion. This slice rejects `--prefix` and `--cleanup`; failed staging is removed.

A saved `items.csv` (`--save-items` output) is a different format, and adding the header does not
convert it. A row counts as saved when its `key` is a hexadecimal offset that fits a signed 64-bit
integer and its `version_id` is `<layer>/<mask>`: the layer a hexadecimal number that fits a signed
32-bit integer, the mask hexadecimal digits or none, so `0/` counts. Either number may carry a sign,
and digits may be upper or lower case. `delete --items-file` and `read-verify --items-file` refuse
any such row under the header before anything starts, with exit 1; `read-verify` also explains this
when a saved file has no header, which `delete` reads as a saved items file (below).
`read --items-file`, `mixed --read-items-file` and `mixed --delete-items-file` still take a saved
`items.csv` as it is; given the header, they refuse a local regular file whose first data row is
saved. Both checks split rows as the engine's CSV parser does, so a quote inside an object path or a
bare-CR line end, alone, mixed with LF, after earlier bare-CR rows or ending the file, does not hide
a saved row. Not judged: a size in non-ASCII digits; a key, size or version ID over 1 MiB (an object
path cut at 1 MiB is still judged); and, on the first two flags, a saved row whose end the CLI does
not see within 1 MiB after it stops reading a row it cannot parse, or, on a named pipe or other
stream, one whose line end is not yet in the CLI's buffer. The first two flags then stop with exit 1 and the CLI's own error for the file; the
other three run. A real object with such a key and version ID would be refused too; no S3 server
tried issues such an ID.

`delete --items-file` also takes the `items.csv` that an S3 `spt run write --save-items` saves, as
it is, with no header. The CLI reads a file whose first record is not the canonical header as such
a file and converts each row `/<bucket>/<key>,<hex offset>,<size>,<layer>/<mask>` to
`<bucket>,<key>,<size>,` (bucket = the first path segment, key = the rest, verbatim), then applies
the same canonical selection, de-duplication, `--bucket` assertion, `--object-count` cap and
provenance as for a manifest; the run prints the format, the rows converted and the buckets. A
write and its later update collapse to one object. These are **current-key deletes only**: on a
versioned bucket the data versions stay and each DELETE adds a delete marker; exact versions need a
canonical manifest. One row that can't be mapped safely to one object refuses the whole file before
anything starts, with exit 1 and the line number: a name that does not start with `/` (an `fs` or
mock-driver row, or a canonical file without its header), an empty bucket or key, a key starting
with `/`, a `~` anywhere in the key (a versioned write's `key~versionId`, whose version ID can hold
`/`), a `%` anywhere in the name (a Netty write can store a `%XX` escape decoded, a known 5.17.1
limit), a `+` anywhere in the name (a Netty write sends it raw, which a target can read as a space,
while DELETE encodes it), a comma in the key (more than four fields), a quote in the name, a line over 1 MiB, a blank
line, a bare CR, invalid UTF-8, or a malformed offset, size or layer/mask; convert a file refused
for `~`, `%` or `+` by hand to a canonical manifest of the stored keys. The error gives the line number
and reason, never the row's bucket or key. The file must come from an S3 write: an absolute `fs`
path reads as an S3 path, so pass `--bucket`, which is a recommended check and must be the first
path segment of the saved names (`b` for a write with `--bucket b/sub/`). The CLI cannot see whether
a row names a real object (for example rows that an `s3-aws` write before 5.17.1 saved with a
trailing-slash bucket, which stored other keys): `--validate-inventory` checks that every selected
key exists before the timed phase, and `--verify` does not catch wrong keys, because a 404 for a
selected key counts it as verified absent, not as deleted. A
multi-bucket file needs `--delete-batch-size=1`. `--object-count` caps after the canonical sort, not
in file order. Rows saved by a manifest-driven read of a key that starts with `/` lose that slash.
`read-verify --items-file` still takes canonical manifests only.

Existing-prefix mode is mutually exclusive with `--items-file`. It requires
`--delete-existing --bucket <exact-bucket> --prefix <exact-prefix>`; the prefix must be nonempty
unless the command also supplies `--allow-empty-prefix`. A whole-bucket scope is never inferred,
and neither opt-in is replaced by a prompt. The LIST setup phase selects current keys only,
canonicalizes the complete result, applies the global object cap, and publishes source, unique,
selected, SHA-256, and LIST-step provenance evidence before the DELETE step can start. An empty
selection is fatal even if an empty-selection override is requested. LIST setup has its own step
metrics and is excluded from DELETE timing. Operators must keep the namespace quiescent because
current-key deletion cannot protect against a concurrent writer replacing a frozen identity.
All-version and delete-marker selection and cleanup are unavailable in this slice. Duration mode
uses the complete frozen current-key selection without recycling and is invalid if it exhausts early.

Multi-endpoint options:
- `--endpoints`: Comma-separated list (or repeat the flag) to target multiple S3 endpoints.
- `--slice-endpoints`: In distributed runs, partition the endpoint list across Spt nodes instead of having every node target all endpoints.
- `--interfaces`: Spread each engine's S3 connections over a NIC set: `auto`, or a comma-separated list of interface names, IPv4 addresses or RDMA devices (env: `SPT_INTERFACES`; default Netty S3 driver and host networking). See [Network Interfaces](docs/NETWORK_INTERFACES.md)
- `--host-interfaces`: Replace `--interfaces` on one host: `<host>=<value>`, with `<value>` `auto`, a list, or `none` to turn NICs off there. Repeatable, also from `SPT_HOST_INTERFACES`; see [Host overrides](docs/NETWORK_INTERFACES.md#host-overrides).

**Headless Mode Flags:**

- `--headless`: Force headless (non-interactive) mode even with TTY
- `--trace-file`: Save all output to specified trace file
- `--trace-append`: Append to existing trace file (default: overwrite)
- `--verbose`: Show detailed Docker API calls, debug information, and textual live metrics in headless output or the TUI messages window

#### `spt replay`

Imports archived SPT or legacy Mongoose workload artifacts from a result-folder
URL, remaps the workload to your current S3 target configuration, and launches
an equivalent replay workload.

```bash
spt replay \
  --from 'https://archive.example.com/results/2031/result.2031-04-05.06:07:08/' \
  --endpoints https://s3.example.com \
  --access-key "$S3_ACCESS_KEY" \
  --secret-key "$S3_SECRET_KEY" \
  --bucket replay-bucket \
  --test-hosts worker1,worker2,worker3 \
  --headless
```

Use `--generate-only --output-dir ./replay-preview` to inspect the generated
scenario, defaults, metadata, warnings, and command transformations without
launching containers. RDMA replay launch is not implemented yet; `--s3-driver
rdma` is limited to generate-only inspection. See [`REPLAY.md`](docs/REPLAY.md)
for source archive requirements, supported transformations, limitations, and
troubleshooting.

Managed runs and replays record the CLI and every participating engine build,
then reject known mixed-build fleets unless `--force` is supplied. See
[`ENGINE_BUILD_INFO.md`](docs/ENGINE_BUILD_INFO.md) for the endpoint, artifacts,
compatibility states, summaries, and force policy.

#### `spt verify`

Pre-flight verification of distributed testing infrastructure. Ensures all specified nodes are ready for coordinated Spt testing.

**Required Flags:**

- `--test-hosts`: Comma-separated list of hosts to verify (e.g., "node1,node2" or "user@host1,user@host2")

**Optional Flags:**

- `--min-hosts`: Minimum number of hosts that must pass verification (default: all)
- `--network-mode`: Docker network mode - "host" (default) or "bridge". Host networking is required for Java RMI distributed communication.
- `--api-port`: REST API port the test engine serves and verify checks (default: 9999)
- `--rmi-registry-port`: RMI registry port the test engine serves and verify checks (default: 1099). `spt run` takes the same flag for every engine in a run.
- `--rmi-port-start`, `--rmi-port-count`: No effect; kept for compatibility (defaults 40000 and 10). The engine serves its RMI services on the registry port, so verify neither publishes nor checks a separate RMI range.
- `--force-cleanup`: Automatically clean up conflicting containers without prompting

**Example Output:**
```
═══ Spt Distributed Testing Verification ═══
Nodes tested: 3
Time: 12.5s

Node: node1.example.com
✅ SSH Connectivity: SSH connection successful (0.2s)
✅ Docker Available: Docker 28.3.3-ce accessible via SSH (0.1s)
✅ Container Start: Container started: abc123def456 (2.5s)
✅ Ports Accessible: Essential service ports accessible (1099 RMI registry, 9999 REST API) (0.3s)
✅ Metrics Endpoint: REST API responsive (0.2s)
✅ Control Endpoint: Control API functional (0.1s)
✅ Container Cleanup: Container removed successfully (0.5s)

Node: node2.example.com
[similar output...]

═══ Summary ═══
✅ READY: 3 of 3 nodes passed verification
You can run distributed tests with these nodes.
```

**Port Conflict Resolution:**

When the verify command detects existing Spt containers on required ports, it provides options:

1. **Cleanup** - Remove conflicting containers and continue
2. **Skip** - Mark this host as failed and continue with others
3. **Retry** - Re-check after manual intervention
4. **Abort** - Cancel entire verification

Use `--force-cleanup` to automatically choose cleanup without prompting.

### Remote Multi‑Node Networking

**Host networking is the default** for distributed testing. Engines bind their RMI services through the registry's loopback address, so Java RMI no longer refuses them from Docker's bridge gateway as "non-local": a local bridge worker and `spt verify --network-mode bridge` start. Remote multi-node runs use host networking by default, and remote workers always do.

- Remote workers always run with `--network host`. The entry node does too by default (since v5.1.0); with `--network-mode bridge` it runs on a bridge network and publishes its API port.
- spt detects a routable "advertised" IP per worker (default‑route IP) and sets both:
  - `JAVA_OPTS=-Djava.rmi.server.hostname=<ip>`
  - `JAVA_TOOL_OPTIONS=-Djava.rmi.server.hostname=<ip>`
- The entry node receives `--load-step-node-addrs=<ip:1099,...>` built from the detected worker IPs.
- Required open ports between nodes: 1099 (RMI registry) and 9999 (REST API). Ensure firewalls allow TCP connectivity between the PRIMARY and all workers.

**Readiness + Metrics Handshake**

- `spt` does not start the workload until every node returns HTTP 200 from `/ready`; the status payload is recorded in debug logs together with `/health` identity data.
- Once the entry node is ready you should see the idle JSON metrics sample shortly thereafter (typically <1 s). If metrics lag, check `/metrics/json?verbose=1` and the node logs.

Environment override: if detection is flaky on specific hosts, set `ADVERTISED_IPS` to a comma‑separated mapping like `ADVERTISED_IPS="workerA=10.0.0.11,root@workerB=10.0.0.12"`. When present, spt uses the mapped IPv4 for those hosts instead of auto‑detecting.

Single‑node local runs use host networking by default (same as distributed). For local development, optionally set `SPT_LOCAL_RMI_LOOPBACK=1` to force the JVM's advertised RMI hostname to loopback.

Quick start (distributed):

```bash
# Verify connectivity and Docker on all nodes
spt verify --test-hosts "primary,worker1,worker2" --min-hosts 3

# Run a distributed mock test (entry on first host, workers on the rest)
spt run mock --test-hosts "primary,worker1,worker2" --threads 8 --duration 5m

# Run a distributed S3 write test
spt run write --test-hosts "primary,worker1,worker2" \
  --endpoints http://minio:9000 --access-key KEY --secret-key SECRET --bucket bench \
  --threads 8 --duration 5m --object-size 1MB
```

Troubleshooting:
- If worker logs show `AccessException: Registry.rebind disallowed; origin /172.17.x.x is non-local host`, it indicates an incorrect advertised address. spt’s host‑networking + detection eliminates this; re‑run `spt verify` and check firewalls.
- Validate endpoints quickly:
  - `curl -I http://<worker>:9999/run` → 200 or 204
  - `curl -s http://<worker>:9999/metrics/json?verbose=1 | jq '.'` → non‑empty array during runs
  - `curl -I http://<primary>:9999/run` → 200 or 204

### Helper Script

- `tools/testmulti.sh`: Example multi‑node write run. Includes `--force` and `--verbose` to clean conflicts and surface details. Edit `HOSTS`, S3 endpoint, and credentials at the top before use.
- `tools/stopmulti.sh`: Stops Spt‑like containers across multiple hosts (SSH or local). Usage: `tools/stopmulti.sh --hosts "root@host1,root@host2,127.0.0.1" [--dry-run] [--parallel]`.

#### `spt results` (Coming Soon)

Lists and inspects past benchmark results. This feature is under development.

## Development

### Project Structure

``` text
cli/
├── cmd/                  # Command implementations
├── tui/                  # Terminal UI components
├── internal/
│   ├── logging/          # Logging utilities
│   ├── scenario/         # JavaScript scenario generation
│   └── portcheck/        # Port conflict resolution
├── headless/             # Headless mode implementation
├── tools/                # Test scripts and utilities
├── main.go               # Entry point
├── go.mod                # Go module definition
└── Makefile              # Build automation
```

### Running Tests

```bash
make test          # Run all tests
make test-coverage # Run tests with coverage report
make ci-local      # Run local CI-like checks (tidy, fmt-check, vet, build, optional lint, compile tests)
```

## Execution Modes

### Interactive Mode (TUI)

When run in a terminal with TTY support, spt displays an interactive interface with multiple viewports:

**Layout:**

- **Top Viewport**: Spt container output (logs only)
- **Middle Viewports**: Dual real-time performance charts side-by-side:
  - Operations/sec (left) - tracks throughput over time
  - Mean Latency (right) - displays response times in μs/ms/s
- **Bottom Viewport**: spt messages and errors
- **Status Line**: Current date, time, container status, and elapsed time

**Navigation Controls:**

- **'g'**: Show/hide performance graphs (starts hidden - press this to see charts!)
- **'m'**: Show/hide spt messages viewport (starts hidden)
- **TAB**: Switch between Spt output and spt messages viewports
- **↑/↓** or **k/j**: Scroll up/down in the active viewport
- **PgUp/PgDn**: Page up/down in the active viewport
- **q** or **Ctrl+C**: Quit the TUI

**Metrics Source (JSON-only):**

- Charts and percent values are driven exclusively by the Spt JSON endpoint (`/metrics/json`).

Auto Results and Shutdown
- `--auto-results` (default: true): automatically discovers step IDs, waits for terminal state via `/status` + idle JSON, then fetches artifacts (preferring per-step `/logs/<stepId>/index.json`).
- When auto-results completes successfully, `spt` now writes a human-readable summary alongside the fetched artifacts (`spt_<runID>_results_summary.txt`) and prints a shortened version to the console. The summary pulls from the same metrics `.csv` files, `spt_run_params.json`, and the copied scenario file so the bundle stays self-contained. Its rate table shows each phase's steady-state IOPS and bandwidth from `metrics.steady.total.csv` beside the whole-step Avg values, or "n/a" with the reason when the window is not `valid` or the engine predates 5.17; see [steady-state window](../engine/core/spt-base/doc/usage/output/README.md#25-steady-state-window).
- The summary shows each phase's failed requests in a `Failed` column, and as a warning when any failed. A `read`, `write`, `mixed` or `tables` run that finished cleanly exits 1 if every request of a phase failed: no successes and at least one failure. In a `mixed` phase this applies to each operation too. A `list` run exits 1 if it found no objects and at least one request failed, since that listing can't show the prefix is empty. A `--cleanup` phase doesn't count, because cleanup is best-effort. A run stopped before its phases finish keeps its exit code, but a stop that only cuts the pause after them doesn't change this check. A `mixed` run with `--delete-items-file` full of keys that don't exist exits 1 on a target that answers 404 to those DELETEs, because every DELETE failed. Partial failures don't change the exit code, and an outage after earlier successes still exits 0, so read the `Failed` column and the warnings. Without auto-results the CLI has no counts, so this check doesn't run.
- A phase that the engine stopped at its failure limit (`load.op.limit.fail.count`, default 100,000, or `load.op.limit.fail.rate`) is named in the warnings, for example `Create: stopped at its failure limit after 28 failed requests (load.op.limit.fail.count 20), 694ms into its 12s time limit`; the run still exits 0 unless the phase had no successes. The engine doesn't report why a step ended, so the CLI infers it from the step's `config.yaml`: the failures passed the count limit, or the rate limit was on and the phase had failures, and the phase ended more than 1 second before its time limit or short of its request count. A rate-limit stop is worded as likely, not certain. A run ended by `--auto-terminate-seconds`, Ctrl-C or a failed step gets no such warning, nor does a DELETE phase (standalone or `--cleanup`), a `list` run, a seed phase, a step bounded by `load.step.limit.size`, or a weighted or pipeline step (through `spt replay`). In a distributed run the entry's `config.yaml` holds one engine's share of `load.op.limit.count` and `load.op.limit.fail.count`, not the fleet's, while the summary's counts are the fleet's, so a distributed phase gets no failure-limit warning. A stop that only some engines reached can go unnamed.
- The seed phase of a `read` or `mixed` run has no row of its own. When it wrote fewer objects than asked, because PUTs failed or the engine stopped it at its failure limit, the warnings say how many it wrote, from its `operation.lifecycle.csv`, for example `Seed: wrote 27 of 2500 objects (28 failed, 2445 not attempted) and stopped at its failure limit (load.op.limit.fail.count 20); later phases used only the objects written (operation.lifecycle.csv)`. In a distributed run the limit is named per node (`load.op.limit.fail.count of up to 10 per node`). A multipart seed (`--part-size`) gets no such warning, since its lifecycle file counts requests, not objects. The exit code is unchanged.
- A phase's steady window can be `valid` with its rate falling inside it, because `valid` tests coverage, not stability. The summary warns when a valid window's `SteadyTrend[%]` is -50 or lower, or its `SteadyCV` is 0.5 or higher. The status and the steady rate don't change. These cutoffs are uncalibrated, and a rising ramp alone won't warn.
- `--results-dir`: directory where fetched artifacts and a manifest `index.json` are saved.
- Engine provenance is recorded in one run-level `engine.info.json` and shown with the separate CLI identity in the Environment section. See [`ENGINE_BUILD_INFO.md`](docs/ENGINE_BUILD_INFO.md).
- Each engine's event loops for every step are fetched as `<step>.event.loops.json`, stored under `eventLoopEngines` in `spt_run_params.json` and named in the summary's `Event loops` line. See [`EVENT_LOOPS.md`](docs/EVENT_LOOPS.md).
- `--label`: prefix for the output directory name and step ID prefix used in filenames.
- `--shutdown-on-complete` (default: true): after a successful fetch, POST `/shutdown` to all Spt hosts, or with `--attach-existing` to the entry node only, and wait for `/status` to linger in a terminal state.

Environment configuration
- spt loads environment variables from `.env` files at startup using the `godotenv` library: first from `$HOME/.env` (if present) and then from `./.env` (if present). Existing OS environment variables are not overridden; the local `./.env` overrides values from `$HOME/.env` loaded by spt.
- Variable expansion follows `godotenv` rules. Use `$VAR` or `${VAR}`. Command substitutions like `$(pwd)` are not supported; use `$PWD` instead.
- Hosts: if `--test-hosts` is not specified, spt will use the `HOSTS` environment variable (from OS or `.env`). If neither is set, it falls back to localhost.
- S3 defaults: you can provide `S3_ENDPOINTS` (CSV) or `S3_ENDPOINT` (single), plus `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_BUCKETS` (CSV, as `--buckets`) or `S3_BUCKET`, and (optionally) `S3_AUTH_VERSION` via environment or `.env`. `S3_AUTH_VERSION` defaults to `4`; set it to `2` only when targeting legacy services that cannot accept SigV4.
- Image selection: by default, release CLIs run the matching engine image tag (`ghcr.io/dell/storage-performance-tool:v<version>`), while local/dev builds use the local-only `ghcr.io/dell/storage-performance-tool:spt_dev` image.
- Image override (optional): set `SPT_IMAGE` or pass `--spt-image` to override the default Docker image spt uses for verify and run. Overrides are used verbatim, including floating tags such as `:latest`.
- Image pull control: set `SPT_SKIP_IMAGE_PULL=1` to skip pulling the Spt image before each run. For non-dev images, spt still pulls if the image is missing locally. Dev images such as `spt_dev` are never pulled; if missing, build them with `make docker-local` and distribute them to workers with `engine/tools/push-worker-image.sh`.
- Data shaping: `SPT_OBJECT_DATA_COMPRESSIBILITY` (0-100, default 0) sets target compressibility; `SPT_OBJECT_DATA_DEDUPABLE` (true/false, default true) controls anti-dedupe stamping; `SPT_OBJECT_DATA_DEDUPE_RATIO` (N or N:1, default 0 = off), `SPT_OBJECT_DATA_DEDUPE_UNIT` (default 128KiB) and `SPT_OBJECT_DATA_DEDUPE_SALT` (decimal or 0x hex; 0 is refused) set the target dedupe ratio.
- Precedence: CLI flags > OS environment > `./.env` > `$HOME/.env` > built-in defaults. For endpoints specifically: `--endpoints` > `S3_ENDPOINTS` > `S3_ENDPOINT`. For target buckets: any bucket flag wins, `--bucket` or `--bucket-count` still takes its base from `S3_BUCKET`, and otherwise `S3_BUCKETS` wins over `S3_BUCKET`. For authentication: CLI flag `--auth-version` overrides `S3_AUTH_VERSION`.
- Quick start: copy `.env.example` to `.env` and edit placeholders for your environment.

Tools scripts configuration
- Helper scripts under `tools/` (e.g., `nodes-up.sh`, `nodes-down.sh`, `nodes-status.sh`, `test-nodes-s3.sh`) use environment variables beyond what spt itself reads.
- See `tools/.env.example` for a comprehensive template of script variables. Copy it to the repository root as `.env` if you plan to use the scripts.
- `--shutdown-linger` (default: 5): seconds to require `/status` to keep returning a terminal state after `/shutdown` before considering shutdown successful.
- The top viewport shows container logs for visibility and debugging; it is not parsed for metrics.
- This simplifies behavior, eliminates flicker, and keeps a single source of truth.

**Historical Chart Navigation:**

The TUI supports interactive time-based navigation through performance samples:

- **←/→** or **h/l**: Navigate backward/forward in time through historical samples
- **ESC**: Jump immediately back to live mode
- When in historical mode:
  - Selected sample is highlighted in yellow across both charts
  - Chart headers show the selected sample's timestamp and value in yellow
  - Charts automatically scroll to keep the selected sample visible
  - New samples continue to be collected while viewing historical data

This feature is particularly useful for identifying performance anomalies or comparing different time periods during a benchmark run.

### Headless Mode

When no TTY is available (CI/CD environments, Docker containers, etc.), spt automatically switches to headless mode:

**Features:**

- **Auto-Detection**: Automatically detects when TTY is not available
- **Structured Output**: Timestamped, categorized console output
- **Real-time Metrics**: Parsed performance data is always collected; textual updates are shown with `--verbose`
- **Trace Files**: Complete output capture for post-analysis
- **Signal Handling**: Graceful shutdown on interruption (Ctrl+C)

**Verbose Output Format:**

```
[2025-08-06 14:23:45] [INIT] Starting spt in headless mode
[2025-08-06 14:23:45] [DOCKER] Starting container with image: ghcr.io/dell/storage-performance-tool
[2025-08-06 14:23:46] [DOCKER] Container started: abc123def456
[2025-08-06 14:23:47] [SPT] Spt v5.0.2 starting...
[2025-08-06 14:23:48] [METRICS] ops/sec=45 latency=1024µs type=CREATE success=100 concurrency=8.0
[2025-08-06 14:23:49] [METRICS] ops/sec=52 latency=956µs ttfb=430µs type=READ success=156 concurrency=8.0
```

The `ttfb` field is emitted only for samples that include Time to First Byte data, currently READ and LIST operation metrics.

**Trace Files:**

Use `--trace-file` to capture complete execution logs:

```bash
spt run mock --duration 30s --trace-file benchmark.log
```

Trace files include:
- Complete console output
- Raw Spt output with ANSI codes preserved
- System metadata and command information
- Execution timeline with precise timestamps

When `--auto-results` is enabled and `--trace-file` is not set, spt now auto-creates a per-run trace file:
- Path: `<results-root>/spt-<runTimestamp>.trace.log`
- Applies to both headless and TUI runs
- Auto traces always start fresh (no append)
- If the results-root trace path cannot be initialized, spt falls back to `./spt-<runTimestamp>.trace.log` and prints a warning
- The trace is recorded in the results bundle manifest (`index.json` → `runFiles`) and run metadata (`spt_run_params.json` → `traceFile`, `traceAuto`)

### Logging and Debugging

`spt` provides multiple debugging approaches depending on your needs:

**Standard Logging (both modes):**
- **Log Levels**: debug, info (default), warn, error
- **Log Output**: All logs written to file (default: `spt.log`)
- **Debug Mode**: Use `--debug` flag for detailed information
- **Log Management**: Choose between creating new files or appending

**Headless Mode Debugging:**
- **Trace Files**: Complete execution capture with `--trace-file`
- **Verbose Mode**: Docker API details and textual live metrics with `--verbose`
- **Structured Output**: Categorized real-time output

**Examples:**

```bash
# Interactive mode with debug logging
spt --debug run write --endpoints http://minio:9000 --access-key test --secret-key test --bucket test --duration 30s

# Headless mode with comprehensive tracing
spt run mock --duration 30s --verbose --trace-file debug-trace.log

# CI/CD friendly (auto-detects headless mode)
./spt run write --endpoints $S3_ENDPOINT --access-key $ACCESS_KEY --secret-key $SECRET_KEY --bucket $BUCKET --duration 5m > benchmark-output.log 2>&1
```

## License

Copyright © 2025 Dell Technologies

## Acknowledgments

- Built with [Cobra](https://github.com/spf13/cobra) for CLI structure
- Uses [Bubble Tea](https://github.com/charmbracelet/bubbletea) for the TUI
- Wraps the [Spt](https://github.com/dell/storage-performance-tool/tree/main/engine) benchmarking tool
