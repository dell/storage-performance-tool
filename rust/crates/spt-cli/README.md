# Native CLI plans

[`spt verify`](../../README.md#verify-native-worker-sessions) uses the same
host syntax as `status`. It validates the complete list, minimum count and
worker slice before the controller starts any workers. Verification
also resolves `--interfaces`, host overrides and endpoint URLs locally.
The worker receives its selection, endpoint group and requested checks.
For [pool estimates](../../README.md#estimate-rdma-pool-demand), item paths
and summaries stay on the controller. Empty host flags
fall back to `HOSTS` for verification. For `engine` and `node` a
fleet requires an explicit, nonempty startup `--test-hosts`. See
[Monitor and control](../../README.md#monitor-and-control).

For read-only monitoring, `spt status` accepts multiple hosts and uses
`HOSTS` alone for its host default. See [Check node status](../../README.md#check-node-status)
for the port, authentication and exit codes.

## Run plans

`spt-cli` turns arguments into a run plan. The binary supplies the engine,
scenario runtime, cancellation, result files and exit status. This library never
starts a worker, mutates the environment or writes a scenario to disk.

## Examples for the unified binary

```sh
spt run mock -t 4 -o 4KiB -n 100 --headless
spt run write -b bench -e https://store.example -t 4 -o 1MiB -n 50 --save-items
spt run read -b bench --endpoint https://store.example --seed-objects 50 -d 30s --cleanup
spt run read -b bench --endpoint https://store.example --items-file saved.csv -n 20
spt run write-verify -b bench -e https://store.example -n 50 --cleanup
spt run mixed -b bench -e https://store.example -t 8 -d 1m --cleanup
spt run delete -b bench -e https://store.example -n 10000 -t 8 --verify
spt run --scenario trusted.js --engine-override load.op.limit.count=10
```

Provide `S3_ACCESS_KEY` and `S3_SECRET_KEY` for generated S3 runs. Their
`-a` and `-s` flag equivalents expose credentials in process listings.
Use `spt run --help` for the option list. `put`, `get` and `dummy-mock`
are aliases for `write`, `read` and `mock`.

Flags take precedence over the process environment, then the current
directory's `.env`, then the home directory's `.env`, then defaults.
A malformed or unreadable file stops the run. An unset file is optional.

| Setting | Environment | Default |
| --- | --- | --- |
| Endpoints | `S3_ENDPOINTS`, then `S3_ENDPOINT` | Required for S3 |
| Bucket | `S3_BUCKETS`, then `S3_BUCKET` | Required for S3, except with `delete --items-file` |
| Signing | `S3_REGION`, `S3_AUTH_VERSION` | Engine region, version 4 |
| Driver | `SPT_S3_DRIVER`, `SPT_RDMA` | Core S3, RDMA off |
| RDMA interface | `RDMA_DEVICE`, `RDMA_LOCAL_IP` | Route to the endpoint |
| RDMA transfers | `RDMA_THRESHOLD_BYTES`, `RDMA_TIMEOUT_MS`, `RDMA_ALLOW_MISSING_BYTES_HEADER` | 1 MiB, 30000, false |
| RDMA buffers | `RDMA_BUFFER_POOL`, `RDMA_POOL_SHORTFALL` | true, fail |
| RDMA fallback | `RDMA_FALLBACK_ENABLED` | false |
| S3 NIC Set | `SPT_INTERFACES` | Kernel route |
| Per-host exceptions | `SPT_HOST_INTERFACES` | None |
| Parallel clients | `THREADS` | 1 |
| Part size | `SPT_PART_SIZE` | Objects are whole |
| Payload | `SPT_OBJECT_DATA_COMPRESSIBILITY`, `SPT_OBJECT_DATA_DEDUPABLE` | 0%, true |
| Verification | `SPT_DEFER_VERIFICATION`, `SPT_INTEGRITY_MAX_CONSOLE_FAILURES` | false, 20 |
| Engine setters | `SPT_ENGINE_OVERRIDES` | None |
| Worker list | `HOSTS` | Loopback |
| Native home | `SPT_LOG_DIR` | `./results/<label>-<UTC timestamp>` |

`--bucket` or `--bucket-count 1` suppresses `S3_BUCKETS`. A single
`--buckets` entry overrides both bucket variables. `mock` ignores `S3_BUCKETS`.
For more than one bucket see [several buckets](../../README.md#use-several-buckets).
Options for v5's containers are [refused or ignored](../../README.md#options-of-v5-that-are-gone).
`--test-hosts localhost` explicitly
selects local execution even with remote host defaults. Use `--test-hosts` to override a
legacy remote `WORKER_HOSTS` setting. Select only trusted workers. See
[distributed runs](../../README.md#run-a-distributed-step) for how the
controller passes settings and collects results. `Run::fleet` is absent
for an unplaced single local run.

`Run::verification` is present for `write-verify` and `read-verify`. It names
the steps that leave the evidence. The binary stages a supplied manifest
before them and reconciles their files afterwards. See
[object integrity](../../README.md#verify-object-integrity).

A [`mixed`](../../README.md#run-a-mixed-workload) run is a seed step, the mix and
the optional cleanups. `Step::optional` names a list that the mix may leave
empty, for example if no PUT succeeded. The binary skips the cleanup of such a list.

A [`delete`](../../README.md#measure-deletes) run is a seed step or a listing, the delete and the
optional cleanup. `Run::deletion` names the step that measures, so that the binary can
tell it how long the phases before it took. It also has the user's list, which the
binary stages before the first step. `Step::best_effort` marks the cleanup: it
follows a failed delete, and its own failure does not count.

`--use-rdma` selects [S3 over RDMA](../../README.md#run-s3-over-rdma). It
conflicts with a different `--s3-driver`, and `--interfaces` replaces
`--rdma-device` and `--rdma-local-ip`. `RDMA_COPY_THREADS` and
`RDMA_LOG_LEVEL` are accepted without effect. Boolean variables take the
spellings of the Go CLI. Any other value stops the run.

Use [local NIC binding](../../README.md#bind-a-local-s3-workload) for
multiple S3 endpoints. Supply `--interfaces auto` or a list of NIC
names or IPv4 addresses. An empty `--interfaces ""` clears the profile
selection. For [distributed binding](../../README.md#bind-distributed-s3-workers),
use `--host-interfaces HOST=LIST` to override a worker and
`--slice-endpoints` to divide endpoints in admitted order. The controller
maps host names to participant ordinals after admission. Avoid combining
CLI selections with engine interface overrides.

Use one `--engine-override path=value` per setting or separate environment
entries with semicolons or newlines. These are scalar or comma-list engine
setters. The CLI converts dotted paths to dashed paths, takes the quotes off a
value that is in quotes as a whole, and leaves value coercion and expression
evaluation to the engine. Whole YAML map replacements are
outside this slice.

For inventory reads, `--shuffle` randomizes selection within batches of up to
512,000 entries. Set `--shuffle-batch-size` to a value from 1 to 1,000,000
to change the batch size. The native engine reuses a permutation across full
batches and recycled passes. It shuffles the last short batch separately.
Concurrent requests may complete in a different order.

`--random-objects` lets each read take [any of the objects](../../README.md#change-the-order-or-the-list)
instead. It cannot be used with `--shuffle`, nor with an override that turns on
`load.op.shuffle` or `load.op.recycle.mode`. SPT refuses an override of
`load.op.randomItems`, which would reach every phase of the run. Only a script of
your own (`--scenario`) takes it, as any other engine setting. Its steps that
cannot read objects at random fail then.

With `--range-size`, the read phase requests only a part of each object. See
[ranges](../../README.md#read-a-part-of-each-object).

## Integration contract

- Handle `-h` and `--help` with `spt_cli::help() -> String` and exit 0.
  Call `spt_cli::parse(args: &[String]) -> Result<Run, String>` with `run`
  as the first element. Print the returned diagnostic on error and exit
  `EXIT_ARGUMENT` (2). Report run or script failures with `EXIT_FAILURE` (1),
  and success with `EXIT_SUCCESS` (0).
- Emit `Run.warnings: Vec<String>` and `Run.notes: Vec<String>` once. Pass `engine_args: Vec<String>` to the
  in-process configuration parser as `--key=value` strings, then apply each
  step to a fresh copy of those defaults. **Never print, archive, or forward
  these arguments to a subprocess.** They can contain credentials. Redact
  engine diagnostics and effective configuration before publishing them.
- Use `output: PathBuf` as `home_dir`. `--log-dir` chooses that exact directory,
  and `--results-dir` the one in which each run makes its own. `params` has the
  options that the results repeat, none of them a secret. Each `Step` in `steps: Vec<Step>`
  has a `class: String` and a nested `overlay: serde_json::Value`. Run steps in
  order, closing the inventory before starting the next phase. Read
  `phase_pause_seconds: u64` between phases and honor
  `auto_terminate_seconds: u64` (zero disables the deadline). Stop on
  cancellation or failure.
- If `script: Option<PathBuf>` is present, run the trusted JS file in place of
  generated steps. A script gets only explicit engine setters from this parser.
  The runtime controls file access, process access and script-visible globals.
- Pass `headless: bool` and `minimal: bool` to
  [spt-tui](../spt-tui/README.md). The native engine writes results directly.
  `--auto-results=false` warns and leaves those files in place.

## Phases

Generated objects default to `1MB` (binary), and to `1KB` for delete. Without a limit, write creates
1,000 objects and mock creates 100. With `--cleanup`, a mock also deletes
them, in a [pipeline](../../README.md#run-several-loads-in-one-step), and with
`--duration` it warns and ignores the flag. A seeded read creates 2,500 objects by
default. With neither limit a seeded read runs for 60 seconds and cleans up
unless explicitly disabled. An external inventory skips the seed and defaults
to retaining the objects. **Passing `--cleanup` with `--items-file` requests
deletion of the supplied inventory**, even if the read count is smaller.

The inventory path is `<home_dir>/log/<create-or-seed-id>/items.csv`.
A seed uses `PreconditionLoad`. Both timed and counted `ReadLoad` steps set
`load.op.recycle.mode` as in the v5.17.5 templates, and an override of it with
`false` has the read end after one pass, in which it reads each object once
unless the limit comes first. Only the requested limit
is set. A final `DeleteLoad` consumes the original list without recycling.
Existing-object phases disable bucket provisioning. When `temporary_items: Option<PathBuf>`
is set for a write with cleanup and no `--save-items`, remove that inventory
after successful cleanup and before indexing. This field never identifies an
external file or seed inventory.
