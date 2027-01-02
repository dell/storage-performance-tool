# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/), and this project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- **Native reads of random objects** — `spt run read --random-objects` and `load.op.randomItems` read any of the objects each time, with or without workers, as in the Java engine. Lists can also be manifests whose keys have leading or double slashes, or that name versions if `storage.object.versioning=true`. `spt run read` also follows `--engine-override load.op.recycle.mode=false` now, and reads each object once then. Unlike in v5, workers that share a count leave none of them out.

- **Native operation traces** — With or without workers, `output.metrics.trace.persist=true` writes a row for each request to `op.trace.csv`, in v5's columns, for every kind of load except standalone DELETE, and `output.metrics.timing.persist=true` the latency and duration of each successful operation to `timing.metrics.log`. Both are in the directory of the step, and for v5's `/tmp/spt/timingMetrics_ID` this is a new place. See [traces](rust/README.md#write-down-every-request).

- **Native mixed workloads** — With or without workers, `spt run mixed` and `MixedLoad` in scripts mix GET, STAT, PUT and DELETE by weight, with v5's options, seeding, cleanup and files. Each operation has its own metrics. Unlike in v5, `overall_completion_percent` shows the progress of the whole step, and an engine override of `item.input.file` is refused while a run creates the objects to read, since it would write over those of the list. See [mixed workloads](rust/README.md#run-a-mixed-workload).

- **Native run summaries** — `spt run` ends with v5's summary of its phases, hosts, builds and warnings, and leaves it in the results directory with `index.json`, `spt_run_params.json` and `engine.info.json`. `spt results [DIR]` shows the summary of a run of v5 or v6, or lists the runs in a directory. `--results-dir` now names the directory in which each run makes its own `<label>-<timestamp>`, as in v5, and `--log-dir` the exact directory of the run. A mixed run in which one operation only failed, and a run without a complete summary, exit 1, and a healthy run that `--auto-terminate-seconds` stops exits 0, as in v5. See [results](rust/README.md#read-the-results-of-a-run).

- **Native steps at the same time** — With or without workers, steps of a script run beside each other with `start()`, `await()`, `stop()` and `close()`, as in v5, and on Linux and macOS a script of this host starts programs with `java.lang.ProcessBuilder`. Such scripts can use all variables of the environment, the step class names of v5 and its old names of settings, as in `{"test": {"step": {"limit": {"time": "1m"}}}}`, and a step without any limit runs until it is stopped. Unlike in v5, the time limit of a step counts without an `await()` too, and a failed step fails the run even if nobody waits for it. See [steps at the same time](rust/README.md#run-steps-at-the-same-time).

- **Native updates and verified reads of data** — Native steps change and read random cells or fixed ranges of objects and files, append to them, replace them as a whole, and compare what they read with what the object should have (`item.data.ranges`, `item.data.verify`, `load.op.recycle.content.update`, `item.data.input.file`), with the item lists of v5. Unlike in v5, new data fits all earlier updates of an object, and settings that a driver cannot follow are refused. See [updates](rust/README.md#update-objects-and-verify-their-data).

- **Native steps without an item list** — With `item.input.path`, native steps find their objects in a bucket or directory themselves, and CREATE has the service copy them, as in v5, also with workers, in pipelines and in mixed steps. `item.output.path` and `item.naming.prefix` can have `${...}` and `#{...}` expressions, so that each new object gets a directory or a prefix of its own. Unlike in v5, a step that finds nothing fails, and the name of a bucket needs no slash at its start. See [finding, copying and naming objects](rust/README.md#find-objects-copy-them-and-name-them).

- **Native settings for failures, the end and the lists of a step** — `load.op.retry` with `load.op.retryLimit` tries an operation again after a failure that can pass, `load.op.limit.fail.rate` ends a load when more operations fail than succeed, `load.op.wait.finish=false` leaves the last operations, `load.op.output.duplicates` lists an object after each successful operation, and `load.op.shuffle` works for all loads, as in v5. Unlike in v5, a CREATE with a time limit is tried again too, and its failures count. `output.metrics.threshold` and `storage.driver.limit.concurrency=0` are refused. See [failures and the end](rust/README.md#say-what-happens-after-failures-and-at-the-end).

- **Native release files and the last options of v5** — A Linux archive of the native executable runs on systems with glibc 2.28 or newer, one for macOS on version 11, and a container image is optional. `spt run --api-port` serves the measurements of a run, `--trace-file` keeps what SPT printed, and `--generate-only` and `--keep-scenario` write the steps of a run as a script for `spt engine`. Unlike in v5, a run listens on no port and writes no trace file without these options. `--spt-image`, `--skip-image-pull`, `--network-mode` and `--attach-existing` are refused, and other options for containers, Java or v5's log only give a warning. See [options that are gone](rust/README.md#options-of-v5-that-are-gone) and [release files](rust/README.md#make-the-files-of-a-release).

- **Native repeats without failed objects** — As in v5, a native step that repeats its objects, such as `spt run read --duration`, no longer asks again for an object on which an operation has failed, and ends once no other is left. Before an object comes again, its worker has asked for each of the others once, also after a failure. For a step with one load, `messages.log` says how many it left out.

- **Native replay** — `spt replay --from URL` runs the workload of an archived run of SPT or Mongoose again, with v5's report, step IDs, `--generate-only` and failure classes. Before the first step starts, SPT checks that it can run all of them. Unlike in v5, JavaScript archives can use variables, loops and functions, replays over RDMA run, and options that the archive decides are refused, as are lists of this host with objects of another bucket. Scripts have `spt.exec`, `spt.sleep` and `spt.homeDir` for item files. See [replay](rust/README.md#run-an-archived-workload-again).

- **Native updates** — `spt update` replaces the native executable with the latest release, with v5's options, messages and checks. Wrong options exit with 2 now, proxies come from the environment of the process, not from `.env`, and the executable keeps its owner if SPT may set it. See [updates](rust/README.md#update-spt).

- **Native deletes** — With or without workers, `spt run delete` measures DeleteObject or DeleteObjects requests on its own objects, on the objects of `--items-file` or, with `--delete-existing`, on those under a prefix, with v5's options, failure budget, checks before and after, evidence files and exit codes. Scripts use `load.op.delete.standalone`. Unlike in v5, a step that is over its failure budget always ends. Any native step also takes a manifest as its `item.input.file`. See [deletes](rust/README.md#measure-deletes).

- **Native endpoint selection** — With or without workers, `--endpoint-selection` has the native S3 driver choose an address for every request, in turns over the `--endpoints` or by a DNS lookup each, with v5's options and log lines. The summary of a load no longer counts its bucket check. Without a selection, a lane now moves on to the next endpoint if it cannot connect, and `messages.log` says so. See [endpoint selection](rust/README.md#choose-an-endpoint-for-each-request).

- **Native checksums, tags and versions** — With or without workers, native S3 steps send checksums (`--checksum`), own headers and query arguments, work with the tags of objects, name their versions, and turn on the versioning of buckets, as in v5. On a single host, they can take their users from `storage.auth.file`. Expressions in headers and arguments give each request its own values. Scripts can use `UpdateLoad` and `StatLoad`. Unlike in v5, only requests that write an object have a checksum, and tags belong to the version that a manifest names, or a list of a step with versioning. See [checksums, tags and versions](rust/README.md#use-checksums-tags-and-versions).

- **Native `s3-aws` driver** — With or without workers, `--s3-driver aws`, `SPT_S3_DRIVER=aws` and `storage.driver.type=s3-aws` have native runs send their object requests with the AWS SDK for Rust, for all workloads, with v5's `storage.crt` time limits, part size, checksums and tags. Unlike in v5, a read is one request without a HEAD before it, all endpoints are used, uploads in parts have the tags too, and `messages.log` counts repeated, stalled and unanswered requests. Updates of a part of an object, ranged, metadata-only and verified reads, NIC sets and endpoint selection need another driver. See [requests with the AWS SDK](rust/README.md#send-requests-with-the-aws-sdk).

- **Native S3 Tables** — With or without workers, `spt run tables` and `storage.driver.type=s3-tables` measure appends to an Iceberg table, its compaction and the catalog, with v5's options and `tables.metrics.log`. Unlike in v5, each commit keeps the files of the earlier ones, other Iceberg programs can read the table, the configured concurrency and `--commit-freq-ms` have an effect, a compaction that does not end in time is a failure, and catalog names have underscores (`ns_0`, `tbl_0`). See [tables](rust/README.md#measure-tables-in-s3-tables).

- **Native files** — Native steps with `storage.driver.type=fs` create, read and delete files, with or without workers, in pipelines and in mixed steps, with v5's names, contents and lists. Unlike in v5, as many operations as configured are under way at the same time, and a file that cannot be closed is a failure. See [files](rust/README.md#create-read-and-delete-files).

- **Native listings** — With or without workers, `spt run list` and `ListLoad` in scripts measure how fast a service lists the objects of a bucket or below a prefix, with v5's division among lanes, counts, messages and settings. Unlike in v5, an unreadable page is a failure, `--object-count` ends the listing at once, and `--engine-override` can change its settings. See [listings](rust/README.md#measure-listings).

- **Native objects in parts** — With or without workers, `--part-size`, `SPT_PART_SIZE`, `--mpu-concurrent-objects` and `--mpu-concurrent-parts` have native runs store larger objects with multipart uploads and read them in ranges, as in v5, over HTTP or with RDMA uploads. Scripts use `item.data.ranges.threshold`. `custody.json` counts the requests. At a stop, uploads with all parts sent are completed, and the others are aborted and count as `unresolved`, not as failed. `errors.log` names uploads that may still be open. Distributed steps collect `parts.upload.csv` and `multipart.lifecycle.csv` from all workers. Objects with versions can be read in parts too. See [objects in parts](rust/README.md#store-and-read-objects-in-parts).

- **Native bucket sets** — With or without workers, `--bucket-count`, `--buckets`, `--buckets-file` and `S3_BUCKETS` spread the new objects of a native run over up to 1000 buckets, as in v5, and `metrics.bucket.total.csv` and `metrics.bucket.steady.total.csv` have the numbers of each. Scripts use `storage.targetBucket`. Native steps now look at every bucket that they need before their first object request, and those of existing objects first. See [several buckets](rust/README.md#use-several-buckets).

- **Reasons of native workers** — If a worker cannot prepare a step, the run now says why and names the worker, and `errors.log` has it too.

- **Native partial-object reads** — With or without workers, `spt run read --range-size` requests a random or, with `--range-offset`, a fixed range of each object, as in v5. Scripts use `load.op.read.range` and `load.op.retry`. `range.read.csv` has the outcome of the reads and requests. `worker_id` in that file is now the number of the worker. See [ranges](rust/README.md#read-a-part-of-each-object).

- **Native pipelines and weighted steps** — With or without workers, `PipelineLoad` and `WeightedLoad` in scripts run up to 64 loads at the same time, with v5's handoff of objects, `item.output.delay`, weights, IDs and files. Each load has its own metrics. `--interfaces` and `--use-rdma` settings apply to these steps too. `spt run mock --cleanup` deletes the objects it created. Unlike in v5, no load starts an operation while the others finish theirs at a stop, a pipeline load that reaches its own limit stops the loads before it, and a failure limit ends a weighted step. See [several loads in one step](rust/README.md#run-several-loads-in-one-step).

- **Native integrity verification** — On Linux, with or without workers, `spt run write-verify` stores objects with their SHA-256 digest and reads all of them back, and `spt run read-verify` checks the objects of an earlier run from its manifest or by listing a prefix, with all versions if requested. Both take v5's options and leave its manifests, failure and hashing files and the `integrity` object in `index.json`. Corrupt objects end the run with exit code 20. A cancelled run, or one that lost a worker, still reports the corrupt objects it found. Both accept `--interfaces` and `--use-rdma`. An S3-RDMA read that reports success without filling the buffer counts as corrupt. Unlike v5, a read fails if the reply names another version than requested or the intact object has another size than in its manifest. A script can select objects with a `ListLoad` step. See [object integrity](rust/README.md#verify-object-integrity).
- **Native S3 over RDMA** — On Linux glibc, `spt run write` and `spt run read` accept `--use-rdma` and v5's `--rdma-*` options and `RDMA_*` variables, locally and on workers. `--rdma-pool-budget` limits registered memory. When all buffers are in use, operations wait for one in order. An unusable device in a NIC Set stops the step before any request. Without a NIC Set, `--rdma-fallback` continues over HTTP if the host has no usable device, but not if admission fails for lack of memory or access. The run warns when an engine override disables RDMA or no payload used it. `nic.paths.csv` shows payloads by transport and each NIC's device and pool. Tests use a substitute verbs library, and no RDMA adapter has qualified this path yet. See [S3 over RDMA](rust/README.md#run-s3-over-rdma).
- **Native RDMA preflight** — The default Linux glibc build reports `s3-rdma` and checks the required rdma-core libraries on selected RDMA workers during verification. `spt verify --use-rdma` tests local DC target creation and reports the active MTU on success. Other commands do not require the libraries. See the [native RDMA runtime](rust/crates/spt-driver-rdma/README.md).

- **Native distributed S3 paths** — Select interfaces per worker with `--host-interfaces HOST=LIST` or return that worker to the kernel route with `HOST=none`. Use `--slice-endpoints` to split endpoints across admitted workers. Every selected worker probes its paths before the step starts. Check `nic.paths.node-NNN.csv` for that worker's attempts and whether its evidence is complete. See [worker NIC selection](rust/README.md#bind-distributed-s3-workers).

- **Native local S3 paths** — On Linux, `spt run write` and `spt run read` accept `--interfaces` or `SPT_INTERFACES`. A NIC Set binds object requests to selected IPv4 sources and devices, keeps endpoint addresses fixed for each step, and records per-path attempts in `nic.paths.csv`. Bucket checks use the kernel route. See [local S3 binding](rust/README.md#bind-a-local-s3-workload).
- **Native worker pool checks** — `spt verify --capacity` reports memory and estimates per-NIC and process demand for a supplied workload. Size ranges may start at zero or include a numeric bias. A comma on a fixed size is rejected. Use `--rdma-threshold=0` to include small objects. Inventory-only hosts in a NIC plan skip the pool override. `--use-rdma` checks selected device access and the worker's memory-lock limit. No data transfer or registration runs. See [pool sizing](rust/README.md#estimate-rdma-pool-demand).

- **Native NIC pool estimates** — On Linux, use `spt nic-plan --capacity` to see how much memory a NIC pool may use. Add `--pool-request` to a successful interface plan to estimate demand and `--rdma-pool-budget` to check a specific ceiling. The command allocates no RDMA buffers. See [pool sizing](rust/README.md#estimate-rdma-pool-demand).

- **Native NIC planning** — On Linux, `spt nic-plan` prints the local network inventory as JSON. Add `--interfaces` and repeated `--endpoint` options to inspect IPv4 paths, shared ports and host settings. The optional RDMA checks cover device attachment and RoCE v2 identifiers. See [NIC planning](rust/README.md#inspect-linux-network-paths).

- **Native distributed runs** — Use `spt run --test-hosts` or `HOSTS` with trusted Linux workers for mock, S3 write, read, cleanup and linear JavaScript steps. The controller stages workers over OpenSSH, splits input rows, reports live fleet progress and collects terminal metrics and successful item lists. Missing evidence fails the run and withholds complete totals. Workers can receive S3 credentials. Check your profiles or use `--test-hosts localhost` for local execution. Only the Entry Node can provision the bucket. Each active worker checks access before object requests start. A creation conflict triggers one existence check. See [distributed runs](rust/README.md#run-a-distributed-step).

- **Native fleet monitoring** — Start `spt node` or `spt engine` with `--test-hosts` to select a fixed worker list. REST submissions remain limited to inline mock workloads. Read entry metrics at `/metrics/json` and combined metrics at `/metrics/fleet/json` or `/metrics/cluster/json`. Partial fleet results carry no terminal claim. The step log index includes available per-worker evidence.
- **Native worker verification** — The preview's `spt verify` starts and stops a local Linux worker or stages remote Linux workers over OpenSSH. For remote-only checks on a different controller platform, release builds can download and cache a verified Linux executable once native assets are published, also through the HTTP proxy of `HTTPS_PROXY`. It treats localhost spellings as one local destination and checks executable identity, authenticated sessions, heartbeats and clean shutdown. Use `--min-hosts` to set the required count. Each worker lists its NICs. Add `--interfaces` and `--endpoints` to verify IPv4 paths and preview permit shares. Use `--host-interfaces` to replace a host’s selection and `--slice-endpoints` to split targets in host order. The probe sends no storage requests.
- **Native node status** — The preview's `spt status` reports readiness, run IDs, progress and recent metrics for one or more REST nodes. Use `--test-hosts` or `HOSTS` to select nodes and `--api-port` to change the port. For a trusted loopback listener or local tunnel, `--use-api-token` sends the process's `SPT_API_TOKEN`.
- **Native Linux worker sessions** — Both preview builds report `worker-session` on Linux x86-64 and arm64. A private launcher can request a system slice for the remote worker, authenticate it, send heartbeats and cancel it. The worker checks its build and launch pipes before requesting placement. The private worker can prepare and run a native step after explicit admission and return its item list and terminal evidence. The controller can stop a running step and retrieve its evidence before shutdown. Shutdown allows time for the configured operation wait and cleanup. If cancellation cannot be acknowledged, the launcher closes the worker’s input pipe and waits for exit before reporting failure. A handler panic, drain timeout or failed artifact verification ends the session with an error.
- **Native Linux process placement** — The preview's `spt engine` and `spt node` commands accept `--cgroup-slice NAME.slice` on Linux with systemd and unified cgroup v2. They verify placement before starting work, including for names that systemd escapes such as `io.slice`. Without the flag they keep the caller's cgroup.
- **Native single-node preview** — The separate Rust binary now runs local mock and single-bucket S3 write and read workloads, including item handoff, shuffled reads, cleanup and linear JavaScript scenarios. It supports standalone engine flags, live terminal and headless output, signed HTTP and HTTPS requests, and a REST worker for inline mock scenarios. Non-loopback listeners require a bearer token. Count-limited runs wait for requests to finish. A stop bounds the drain and records unresolved operations. The worker exposes each step’s masked configuration, build identity, operation counts and enabled metrics after completion. The [native guide](rust/README.md) describes the supported subset and compatibility checks.
- **Native run compatibility** — Each step gets a new default naming seed. An explicit single-node seed stays fixed. A partial failure leaves successful objects available for later phases and cleanup. A step with no successes fails. The client reconnects after detecting an idle close and records each distinct TLS negotiation. Stalled progress output no longer delays a stop, and timings below one microsecond count in the first histogram bucket.
- **Native CLI preview** — The separate Rust build supports `spt version`, `spt --version` and `spt version --json`. The JSON includes the build target and compiled features. The native library detects conflicting build information across Java and Rust records. Source builds read the revision from the checkout even when a Git hook exports another repository’s settings. The Rust bake-off engine now reports `spt-engine` and a full source revision when known so the existing Go collector can read its version. The shipped CLI and engine are unchanged.

- **Read objects at random** — `spt run read --random-objects` picks each read's object uniformly at random, with replacement, from the engine's share of the item list, seeded or from `--items-file` (an `items.csv` or a canonical manifest), instead of reading it in order; an object whose read failed can be picked again. The read step bounds how far each engine builds reads ahead: its `storage.driver.limit.queue.input` is 16 × `--threads`, from 1,024 to 32,768, except with an engine override of that setting, which it keeps, and for a read that splits objects into parts (`--part-size` on a seeded read, or an engine override of `item.data.ranges.threshold`). It is refused with `--shuffle` or an engine override that turns on `load.op.shuffle` or `load.op.recycle.mode`, on every workload but `read`, with fewer objects than engines, and for a canonical manifest with a `version_id` value or a key that starts or ends with `/` or contains `//`. **Compatibility:** `--engine-override load.op.randomItems` (or `SPT_ENGINE_OVERRIDES`), with any value and in any form, is refused on every workload; use `--random-objects`. (#511)
- **Engine option `load.op.randomItems`** — `--load-op-randomItems`, off by default, is what `--random-objects` sets; it needs recycle off. The engine refuses it with recycle, shuffle, integrity verification, non-data items, an endless item input, or the manifest rows `--random-objects` refuses. With it on, the HTTP-based drivers (`s3`, `s3-rdma`, `s3-tables`, `swift` and `atmos`) log missing-object failures past the first 10 of a step at DEBUG, with a closing count. An engine image older than the CLI doesn't know the option. (#511)

### Fixed

- **Native event loop report** — `event.loops.json` now uses v5's route names, `default` and `nic_set`, and its `source` values.
- **Native storage diagnostics on bound paths** — `errors.log` no longer names a transport failure for an operation that a stop withdrew before it was sent.
- **Native distributed metrics** — The controller now saves fleet samples in `metrics.csv` when periodic output is enabled and all worker receipts validate. It skips partial observations and uses a verified final sample if no complete live sample was available.
- **Native RDMA verification** — A live device probe now replaces the unknown DC warning on success and reports a low active MTU. If RDMA cleanup fails, the worker refuses further RDMA work until restart.

- **Native NIC pool estimates** — Capacity checks use visible Linux cgroup mounts, including stacked mounts, container subtrees and combined v1 controllers. Concurrent drivers now each get enough room for an equal split across NICs. Invalid size bounds and incomplete summaries without a reason are rejected.

- **Native NIC verification** — Permit previews honor `THREADS` unless `--threads` overrides it. Host overrides accept line breaks and empty separators. An empty `--interfaces` clears a profile selection. The preview explains why it skipped each unused interface. An unavailable inventory warns on a listing and fails a requested plan.
- **Native item lists** — On Unix, a named pipe supplied as an item file now fails the regular-file check immediately, even when no writer has opened it.

- **Native bound S3 requests** — Clearing the interface list restores the kernel route. Lanes check every eligible path within their permit share before waiting. A wait reserves no item and adds nothing to measured operation duration. When all paths fail, real connection attempts continue to count toward the failure limit. The driver never retries an object request.

- **Native fleet listeners** — The entry metrics endpoint now returns an idle sample when only peers have measurements. A later script error preserves the last completed step’s state. Invalid direct step options fail before the metrics listener binds, and fleet nodes check inline script syntax before contacting workers.

- **Native S3 bucket validation** — Local and distributed steps now reject generated keys without a fixed bucket before contacting storage. Previously, a sharded workload with an empty output path could write to buckets named after its shards.

- **Native failure limit** — The preview now stops when failures exceed a positive `--load-op-limit-fail-count`, matching the Java engine. Previously it stopped one failure early.
- **Native credential masking** — Step files, API responses and trusted script diagnostics now cover credential headers and query parameters consistently. Scripts can still transform or supply their own values.
- **Native step validation** — The CLI checks every generated phase before contacting S3 or creating results. Bad arguments, including driver thread counts above 256, exit 2. The CLI and engine accept contiguous fractional sizes such as `1.5MiB`. Positive values below one byte are rejected to prevent silently disabling a limit. Empty inventories, script and runtime failures exit 1. The engine checks named scripts before opening its metrics listener.
- **Native step byte limits** — Size limits now use successful payload bytes, including actual GET sizes and inventory reads. Sampling and drain can take the total past the threshold. A bodyless step requires an independent stop condition. With only a byte limit, repeated completions without payload for at least 30 seconds fail the step and preserve terminal operation counts. Each distributed worker stops at its share of the limit, and one stalled worker fails the step.
- **Native storage diagnostics** — The first storage failure retains its HTTP status or transport category without parsing error text.

- **Integrity writes start with the first hashed object** — With integrity metadata on (`write-verify`), an engine with nothing in flight starts sending as soon as an object is hashed. Before, it sent nothing until it had hashed its whole batch (up to `load.batch.size`, 32768 objects by default). That happened at the start of a step, and again whenever the storage answered faster than the engine hashed. `time_to_first_request_seconds` in `integrity.performance.csv` falls accordingly.
- **`s3-aws` and `fs` requests no longer wait after a lost result** — When these drivers freed a request slot without recording a result (a part of an upload that had already failed, or a result the step could not record), queued requests could wait until another request finished, or until the step ended. The freed slot now goes to a queued request.
- **Split reads with a small driver queue** — A read that splits each object into range GETs (`--part-size` on a seeded `read`, or an `--engine-override` of `item.data.ranges.threshold`) no longer fails ranges with `FAIL_TIMEOUT` after 30 s when `storage.driver.limit.queue.input` is small. Split reads now get a window like multipart uploads: a few objects are read at a time, each with up to `--threads` ranges in flight, and the next object starts once the previous one has queued its last range and one more of its ranges has ended. This also removes the read-ahead of up to about 1,000,000 queued ranges, and the out-of-memory error with many ranges per object. **Compatibility:** a split read's duration (`Duration*` in the metrics files) no longer includes its wait behind other objects' ranges, so it is lower for the same workload; latency (`Latency*`) is unchanged. `--mpu-concurrent-objects` now also limits split reads.
- **Mixed runs without DELETE no longer fill the engine's memory** — A `mixed` run with a PUT share and `--delete-distrib 0` kept every object it created in memory until the step ended. With the default 4 GB heap, throughput collapsed after about 13.5 million PUTs per engine; a single-host run still exited 0, and a distributed run could fail with a lost step slice. Such a run now keeps none of them, and `put-remaining.csv` still lists them all. (#551)

### Changed

- **Benchmark tooling** — Build the standalone Linux test target with `cargo build --locked -p spt-bakeoff-stub` from the Rust workspace. The test executable keeps its name and options.

- **Less lock waiting with many small requests** — The load generator queues new operations, and takes recycled reads, in runs of up to 64 for each time it takes a lock, instead of one. In the Netty-based drivers, connection event loops recycle completed reads without waiting for each other, and one that finds the dispatch lock busy leaves the next operation to the dispatcher instead of waiting. Signature Version 4 requests reuse their thread's HMAC, and its `x-amz-date` within a second. The aim is less time parked in a client with many concurrent small requests (#549).
- **Old internal engine image no longer treated as SPT** — Port-conflict reports no longer count a container from the pre-release internal `mongoose-v5` image as an SPT container. Containers from `ghcr.io/dell/storage-performance-tool`, from any image whose name contains `spt`, or named `spt-verify*` count as before.
- **Engine Makefile and helper scripts** — The engine `Makefile` drops its `docker-push`, `docker-build-push`, `docker-login` and `docker-setup` targets, which needed a helper script that was not shipped; `./gradlew :bundle:dockerPushImage` still pushes to the configured registry. The developer helper scripts under `cli/tools` and `engine/tools` default to placeholder hosts, endpoints and credentials, so set `HOSTS`, `S3_ENDPOINT(S)`, `S3_ACCESS_KEY` and `S3_SECRET_KEY` for your environment.

## [5.17.5] - 2026-12-14

### Fixed

- **Distributed read shutdown** — When a large `--items-file` read reaches its time limit, the engine can record successful responses while it recovers unused items. Previously, reads could appear stuck in flight and the engine could report a step-slice timeout. (#539, PR #542)
- **Read recycling override** — `spt run read` now honors `--engine-override load.op.recycle.mode=false` for seeded reads and `--items-file` reads. With this setting, the read step can finish early when it exhausts the input. Reads still recycle by default. (#539, PR #541)

### Changed

- **Go dependencies** — Updated `golang.org/x/sys` to v0.51.0, `x/net` to v0.65.0 and `x/text` to v0.45.0 for the CLI, and `x/tools` to v0.54.0 and `x/mod` to v0.44.0 for the dead-code checker. (PR #540)

## [5.17.4] - 2026-12-11

### Fixed

- **Runs wait for the engine to finish writing their results** — Every run except LIST now waits for the engine's final state before fetching, so results files are no longer saved short or missing. Since 5.11.0. **Compatibility:** runs end up to about 1 s later, and Ctrl-C or an engine failure while the engine finishes now exits 1 instead of 0. (#535)
- **A run whose results summary can't be produced exits 1** — `spt run`, `spt replay` and DELETE runs now exit 1 with the cause, instead of exiting 0 with it only in `spt.log`. A summary that runs out of time still exits 0. Since 5.0.1. **Compatibility:** scripts that saw exit 0 for such runs now see 1. (#536)
- **Op traces and integrity files are complete when a run ends** — The engine writes every queued `op.trace.csv` and integrity row before reporting the run done, so these files, including distributed workers' trace rows, are no longer cut short. Since 5.0.1. **Compatibility:** on a slow log disk a step can wait up to about 10 s, then logs a WARN. (#537)

## [5.17.3] - 2026-12-09

### Fixed

- **Distributed runs keep every node's items list and op traces** — A distributed `write --save-items`, `mixed` run with a PUT share, or run with operation tracing now waits for the entry engine to collect every node's `items.csv`, `put-remaining.csv` or `op.trace.csv` before fetching, instead of exiting 0 with the file missing or cut short; a missing or short `items.csv` gets a warning. Since 5.6.0. **Compatibility:** these runs end a few seconds later (about 10 s more with `--cleanup`), and Ctrl-C while the files are collected exits 1 instead of 0. (#531, #533)
- **A run that loses its engine exits 1** — `spt run` and `spt replay` exit 1 with an error, instead of exiting 0 or waiting forever, when the engine stops answering or is restarted during the run or the results fetch, when the fetch finds no totals for a step that writes them or runs out of time, when the run is stopped with `DELETE /run`, or, with `--auto-results=false`, when the engine has not answered for 2 minutes; a frozen remote engine's container is removed. A standalone DELETE run keeps its exit code. **Compatibility:** such runs used to exit 0 or hang. (#519, #522, #527, #530)
- **Stopping a run without auto-results exits 1** — With `--auto-results=false`, Ctrl-C, SIGTERM or `DELETE /run` exits 1 instead of 0 with `Benchmark completed`, a remote-host run stopped from outside ends instead of waiting forever, and the TUI no longer freezes on SIGINT or SIGTERM. **Compatibility:** a script that saw exit 0 for such a run now sees 1. (#522)
- **A failed step stop waits for every engine** — In a run with several engines, an interrupted or failed step stop or shutdown returns only after every engine it started has returned. (#529)
- **Configuration errors name their cause** — A setting the storage driver refuses as it is built, for example `storage.net.ssl.provider=OPENSSL`, now gives the refusal's text and saves the step's `errors.log`, and a value of the wrong type, in the run's settings or a scenario's `config(...)` or `append(...)`, names the setting and the type it takes, never the value, instead of an empty `status 400:` reason. (#523, #524)
- **Checksums on `s3-rdma` and `s3-aws`** — With `--checksum`, `s3-rdma` PUTs and parts send the checksum of their payload, not of the bytes after it (since 5.7.1), and `s3-aws` multipart uploads with crc32c, sha1, sha256 or crc64-nvme no longer fail at CompleteMultipartUpload (since 5.9.0); `write-verify --checksum sha256` without `--part-size` no longer fails on objects above `storage.crt.minimumPartSizeBytes`. (#518, #521)
- **Local runs leave no undeletable engine logs** — The engine's logs stay inside its container, as on remote hosts, instead of leaving files the user cannot delete in `/tmp/spt-node-logs-*`, `/tmp/spt-diagnostics-*` or `.node-home`. **Compatibility:** `.node-home` is no longer written to the results folder, so the engine's node-level logs and the step files of an engine lost before its results were fetched are no longer kept. (#520)
- **Credentials in saved run records** — `-s<key>` and `-a<key>` values, credential headers set with `--engine-override` and credentials in an override map literal are masked in the trace log's `# Command:` line and `spt_run_params.json`, and the run's credential values are masked in each saved `errors.log`. (#526)
- **NIC-set start failures quote no raw exception text** — A NIC-set step whose engine call fails at start now says `the engine could not be reached` or `see the engine log` instead of quoting the Java exception. Since 5.17.0. (#525)

## [5.17.2] - 2026-12-06

### Added

- **TLS stack and group in the engine log** — The engine log names the TLS stack (`SunJSSE` or `BCJSSE`) once per step, and the `negotiated TLS` line ends with the key-exchange group and stack, for example `group=X25519MLKEM768, stack=SunJSSE`. (#513)

### Changed

- **TLS stack for `pqcMode=prefer` and `require`** — `storage.net.ssl.jsseProvider` now defaults to `auto`: the JDK's TLS when it offers a configured post-quantum group (as Java 25 in the image does), otherwise Bouncy Castle TLS, which now encrypts with the JDK's AES-GCM. `cli/docs/PQC_TLS.md` gives the full rules. **Compatibility:** on the image, `prefer` and `require` now run on `SunJSSE` instead of `BCJSSE`; a blank `jsseProvider` means `auto`; on a JDK with JEP 527, a pure ML-KEM group such as `MLKEM768` mixed with a hybrid group is offered only with `jsseProvider=BCJSSE`; replayed archives that record `jsseProvider: BCJSSE` keep Bouncy Castle TLS. (#512, #513)
- **Unknown `pqcMode` refused** — An unknown `storage.net.ssl.pqcMode`, such as `hybrid`, now stops the engine at start instead of running as `off`. **Compatibility:** also with TLS disabled and in replayed archives. (#513)
- **TLS settings that cannot start a handshake** — Under `pqcMode` `off` or `require`, a configuration that cannot write a ClientHello, such as an empty `protocols` or `ciphers` list, now stops at start instead of failing every connection. (#513)
- **`pqcMode=off` offers no post-quantum group** — Since 5.17.0, `off` negotiated X25519MLKEM768 on the image; it now drops post-quantum groups from `namedGroups`. **Compatibility:** `off` with only post-quantum groups in `namedGroups` stops at start. (#513)

### Fixed

- **`pqcMode=require` enforced** — `require` now offers only post-quantum groups over TLS 1.3, so a classical or TLS 1.2 target refuses the handshake and one ERROR per step says why; a configuration that cannot offer such a group stops at start. **Compatibility:** runs that passed under `require` against such targets now fail. (#513)
- **HTTPS CPU cost with post-quantum TLS** — Under `prefer`, `require` or `jsseProvider=BCJSSE`, the Netty drivers no longer use Bouncy Castle's pure-Java AES-GCM, which took about three times the client CPU of `pqcMode=off` at 1 MiB and limited throughput. (#512)
- **Spaces in `namedGroups` and `protocols`** — Entries are trimmed, so a list such as `x25519, X25519MLKEM768` works as written instead of dropping the spaced entry or failing. (#512, #513)
- **PQC TLS docs** — `cli/docs/PQC_TLS.md` and the Netty README match this release and explain how to check the negotiated group. (#514)
- **Live view `DoneMiB`** — It now shows the bytes the engine reports, not successes times `--object-size`, so items-file reads, size ranges, range, split and multipart operations, a running local `mixed` step and cleanup deletes count correctly; since 5.17.1 it read 0 for `read --items-file` without `--object-size`. (#516)
- **`storage.net.ssl.provider` other than `JDK` refused** — With TLS on, `OPENSSL`, `OPENSSL_REFCNT` or an unknown name now stops at start with a clear error instead of a `ClassNotFoundException`; SPT never bundled netty-tcnative. **Compatibility:** a user-supplied tcnative is no longer supported; use `JDK`. (#515)

## [5.17.1] - 2026-11-30

### Added

- **`--rmi-registry-port` on every command** — `spt verify` and `spt replay` gain `--rmi-registry-port`, and `spt run` now applies it to remote and distributed engines. **Compatibility:** all three refuse an `--api-port` equal to it. (#276, #281, #287, #308)
- **Mongoose versioning flag** — The engine accepts `--storage-net-http-versioning` as a synonym for `storage.object.versioning`. **Compatibility:** on `s3` and `s3-rdma` a command that passed it now enables versioning on a bucket never versioned before and writes `key~versionId` names. (#289, #333)
- **DELETE from a saved items file** — `spt run delete --items-file` also accepts a `write --save-items` file and deletes current keys; rows that can't map safely to one object are refused with exit 1. (#452)
- **S3 error codes in `errors.log`** — `s3`, `s3-rdma` and `s3-aws` now log the S3 error code and message of a refused request after its status line. (#341, #502)
- **Split-read failure mark for extensions** — New class `PartialDataOperationFailureMark` and protected method `CoopStorageDriverBase.finishCompositeRead(read)`; existing driver subclasses work unchanged. (#490)
- **Extension API additions** — New for extension authors: `CompositeOperationsUnsupported`, `LoadGenerator.isCountLimitDrained(long)`, `MetricsManager.getLastProgressSnapshot(MetricsContext)`, `MetricsAggregatorImpl.SliceLoss`, `DeleteVerificationProbe.observe`, `HttpStorageDriverBase.RejectedRequestException`, `DaemonBase(boolean)`, and protected hooks on `LoadStepClientBase`, `LoadStepBase` and `S3StorageDriver`. (#319, #332, #374, #428, #440, #453, #465, #472, #480, #495, #505)
- **Run summary warnings** — The `spt run` summary now warns about a failure-limit stop, a short seed, and operations left unresolved at a stop. (#404, #461, #491)

### Changed

- **RMI object range** — `--rmi-port-start` and `--rmi-port-count` now have no effect; ports 40000-40009 are no longer published or checked. (#308)
- **Partial-read performance wording** — The docs cite the v5.15.2 release check instead of a pending qualification. (#310)
- **Known issue: default S3 auth version** — A direct engine run should pass `--storage-auth-version`; `spt run` is not affected. (#311)
- **Engine that never becomes ready** — `spt run` and `spt verify` now show its container state and last log lines, credentials masked. (#317)
- **SSH timeouts** — SSH commands and copies give up about 60 s after a host stops answering, and return promptly at their deadline. (#275, #280)
- **RMI handshake timeout** — The image and launchers set a 10 s RMI handshake timeout, so an entry fails minutes sooner when a worker hangs. (#454)
- **Launcher JVM options** — The image and launchers drop `-XX:-DoJVMTIVirtualThreadTransitions`, which can deadlock Java 25, and `SPT_JAVA_OPTS` now adds to the launchers' defaults. **Compatibility:** your experimental options need `-XX:+UnlockExperimentalVMOptions`, another collector `-XX:-UseZGC`, and a heap below 1 GiB a matching `-Xms`. (#279, #503)
- **Op trace bucket** — `ItemPath` in `op.trace.csv` now holds `/<bucket>/<key>` for manifest-driven steps. (#293)
- **Bucket versioning at first use** — `s3` and `s3-rdma` log each bucket's versioning state. **Compatibility:** a Suspended bucket, or one whose state can't be read or recognised, now runs un-versioned with a warning instead of being re-enabled. (#333)
- **`spt run --output-dir` deprecated** — The flag never had an effect and now warns; use `--results-dir`. (#315)
- **CLI value checks** — **Compatibility:** `spt run` refuses a bad `--object-size` or `--duration`, and `spt run` and `spt replay` a bad `--api-port` or `--network-mode` (now case-insensitive), with exit 1 before starting. (#313, #318, #337, #348)
- **Port conflicts** — Without a terminal, a held API port now exits 1 and leaves the holder alone; `--force` and `g` stop and shut down an SPT engine instead of failing with 400. **Compatibility:** `--force` removes only a container it verifies as the one shown, via a local Docker socket. (#447, #450)
- **Known issue: rate limit in a mixed step** — A `MixedLoad` step still ignores `load.op.limit.rate`, and now warns at its start. (#462)
- **Ignored flags** — `spt run` warns when a workload ignores `--part-size` (a known issue for `mixed` and `read --items-file`) or an items-file flag. **Compatibility:** `spt_run_params.json` no longer records them; `SPT_PART_SIZE` no longer refuses `read --items-file`. (#501)

### Fixed

- **Port detection** — The port checker recognises an engine by its own API answers, and `--force` no longer removes a container that doesn't publish the port. (#314, #345, #359, #388)
- **`--api-port` and bridge mode on remote runs** — `--api-port` works for distributed runs and `spt verify`, and bridge-mode remote entries and local workers start again. (#276, #281, #308, #326)
- **Several runs on one host** — Remote containers started in the same second no longer clash, and `spt verify` no longer stops another invocation's container. (#281, #321)
- **Runs on one remote engine** — A run on one remote engine records its driver statistics, and a clean standalone DELETE there exits 0 instead of 1. (#274)
- **Remote starts and item files** — Item-file copies no longer time out at 30 s, and a failed remote start rolls back once and removes what it created. (#280, #297, #300)
- **Start failures and attach runs** — A start failure with no run submitted no longer requests shutdown, and `--attach-existing` no longer stops, copies files to, or pulls images on attached workers. (#327, #330, #384)
- **Ctrl-C while connecting** — Ctrl-C while `spt run` or `spt replay` connects to its hosts now cancels at once. (#358, #379)
- **`spt replay`** — Replay exits 1 (was 0) when the scenario FAILED, warns about dropped launch-script flags, and keeps remote diagnostics. (#287, #397)
- **`--skip-image-pull` messages** — Messages and docs now say a missing image is still pulled, and RDMA pool sizing pulls one too. (#353, #377)
- **Headless runs** — A local headless run no longer ends with a false `context canceled` error. (#361)
- **`--auto-terminate-seconds`** — It stops the run at the deadline again (broken since 5.14.0), exiting 0 when the stop is confirmed and 1 otherwise. (#354)
- **Summary totals** — The summary no longer shows zero or a partial sum as run totals; it says `unavailable` or `(N of M phases)`. (#347)
- **Object size of items-file reads** — `read --items-file` shows the measured size, not the 1 MiB default, and leaves `ObjectSize` empty in `spt_run_params.json`. (#426)
- **Node role and run id** — Worker `/metrics/json` rows report `"role": "worker"`, and `spt status` prints the run id. (#414)
- **Multi-host completion** — The CLI shows a multi-host step complete only once every operation type and engine has finished. (#304)
- **Verification runs** — `read-verify` and `write-verify` fetch steps the live view missed, and exit 1, not 0, when objects remain unverified. (#325)
- **`push-worker-image.sh`** — It now fails on an empty or mismatched image instead of reporting success, and needs `python3`. (#396)
- **Bundle launchers** — The arm64 image and JDKs start again, `run.bat` and `run.sh` match the image's options, and the Compose `spt-weighted` service starts. **Compatibility:** `run.sh` execs the JVM; match `spt.jar`. (#279)
- **Engine arguments** — `--help` prints options and exits 0, and `--version` writes nothing. **Compatibility:** unknown options, wrong-type values and booleans other than `true` or `false` now fail (exit 2 on the command line) instead of being ignored. (#277, #398)
- **Engine exit status** — **Compatibility:** the engine exits 1 on a start, scenario or defaults failure (was 0), a failed node scenario reads `FAILED`, and refused settings raise `ScenarioConfigurationException`. (#277, #312)
- **Scenarios** — Shipped example scenarios no longer fail. **Compatibility:** a `.groovy` or `.py` scenario without its engine in `ext/` fails with exit 1 instead of running as JavaScript. (#305, #316)
- **Out-of-date `SPT_HOME` files** — The engine exits 1 instead of running on an old file it cannot replace in a user-set `SPT_HOME`. (#421)
- **Credentials** — `cli.args.log` and `config.yaml` mask credentials and auth headers. **Compatibility:** `GET /config` now masks them too. (#299)
- **Numeric settings** — Numbers and booleans in URI arguments, headers and tags no longer fail with `ClassCastException`; `config.yaml` records them quoted. (#364)
- **Map settings between runs** — Headers, URI arguments, tags and `nodeInterfaces` from one `POST /run` no longer carry into later runs. (#437)
- **Engine exit and driver close** — Final log lines and close failures at exit are no longer lost, and closed drivers finish closing and free their memory. (#285, #295, #386, #431)
- **Failed or interrupted starts** — A refused or failed start, or a signal during startup, no longer throws, leaks threads or logs false close failures. **Compatibility:** extension methods named `registerForCloseAll()` or `startStepEntered()` must be renamed. (#389, #423, #468, #472, #478)
- **Warnings in `errors.log`** — Warnings are no longer dropped when debug lines hit the rate limit. (#283)
- **Node run API** — Workers close on `/shutdown` and accept runs after a slice ends; a refused `POST /run` (now 409 first) no longer alters the active run; an interrupted run reads `FAILED`. (#405, #406, #459)
- **Signals** — A signal no longer starts a scenario's next step, damages result files, or waits for a step start to finish; the node reports `STOPPED`. (#407, #411, #415, #445, #446, #474)
- **Lost worker fails the step** — A distributed step that loses a worker now fails at once with exit 1 instead of running on or passing without its operations. **Compatibility:** a failed slice stop or close now fails the run, and an extension's own `afterCloseTransition()` must be renamed. (#451, #453, #479)
- **Slice close failures** — A failing slice stop or close no longer skips the step's close, result files or other nodes' files. (#400, #427, #469, #479)
- **Distributed time limit** — A step no longer runs a multiple of its time limit when slices outnumber the entry's CPUs. (#434, #454)
- **Unreachable remote node** — Each connection try to a remote node gives up after 10 s, so a dead node fails minutes sooner and a stop takes effect. (#429)
- **Retries on a distributed entry** — The entry's own retries no longer end unattempted; extension `retry` code must not block the shared retry timer. (#410, #483)
- **Interrupted distributed totals** — A distributed run stopped by Ctrl-C or `DELETE /run` now keeps the stopped step's totals and `result.xml` instead of a zero summary. (#360)
- **Counts on several engines** — No engine is left without a count. **Compatibility:** a count below the number of engines now fails before the step starts. (#292)
- **`test_state` of unlimited steps** — **Compatibility:** an unlimited step reports `test_state` 1 until it ends, not 2 when idle, in JSON and Prometheus metrics. (#302, #357)
- **HTTPS seed hang** — A distributed HTTPS step no longer hangs after a worker `LinkageError`. **Compatibility:** an unexpected Java error in a load generator now fails the step. (#488)
- **RDMA containers** — RDMA device settings are applied to a lone remote RDMA engine and no longer to engines that don't use RDMA. (#466, #467)
- **Multipart CREATE dispatch** — A multipart CREATE no longer stops sending mid-run (time-limited runs exited 0 with fewer operations; count-limited runs hung), and the dispatch thread no longer spins a core while uploads wait for a multipart slot. Since 5.15.0. (#508)
- **Missing upload ID or ETag** — A 2xx initiation without an upload ID, or part reply without an `ETag`, now fails as `RESP_FAIL_NOT_FOUND`; `S3StorageDriver` adds protected ETag hooks. (#334, #380, #499, #504, #505)
- **Multipart failures** — Uploads and multi-range reads count once by outcome, failed uploads retry whole, and aborted or unqueueable parts no longer stall the step (a standard `s3` step could hang with a core spinning after an aborted upload; since 5.15.0). (#296, #335, #392, #420, #484, #490)
- **Multipart at a stop** — Uploads and split reads in flight end promptly at a stop, and a final abort is awaited before connections close; uploads can stay open (known issue). **Compatibility:** new protected `CoopStorageDriverBase` methods can clash. (#336, #340, #371)
- **Error responses** — A completion or copy answered `200 OK` with an `<Error>` body now fails, `s3-aws` 5xx failures are `RESP_FAIL_SVC`, and oversized control responses are capped. (#329, #350, #363, #390, #393)
- **Multipart log** — `spt run` saves `<stepID>.multipart.csv` for single-engine steps, without a false error line per upload. (#294, #383)
- **Ranges threshold refused** — **Compatibility:** `fs`, `atmos` and `s3-tables` fail a CREATE or READ step at start when `--part-size` (the ranges threshold) is above 0. (#440)
- **Non-split operations above the threshold** — Only CREATE and READ are split into parts, so a `--cleanup` DELETE no longer hangs (since 5.6.0). **Compatibility:** some `fs` and `mixed` counts change. (#307)
- **Split reads** — Split reads count when their last range ends, retries drop failed bytes, and updated items are verified correctly. **Compatibility:** `DataOperationImpl` adds `resetAttemptProgress()`. (#351, #381, #490)
- **Partial reads** — A `--range-size` step no longer ends early on one object or stalls at a stop with retries waiting. (#460, #476)
- **Silent NIC** — A NIC that goes silent in a NIC set no longer takes new upload parts that each wait out the timeout. (#477)
- **Weighted pacing** — A `WeightedLoad` step no longer stalls when a sub-load finishes, and small weights are scaled up; when the target sets the pace, the split follows each context's speed and can be near even (known issue). (#408, #487, #506)
- **Weighted step ids and config** — Weighted steps without a step id now work. **Compatibility:** their results move to `log/weighted_<ts>/`, and the fetched `config.yaml` has one document per sub-load. (#428, #470)
- **Step copies** — Copies of a run step get their own id and folder, and appended `MixedLoad` steps list their own items. **Compatibility:** running a step object twice now fails with exit 1. (#409, #412, #428, #448)
- **Multi-context metrics** — Mixed, weighted and pipeline rows report their own context's figures. **Compatibility:** `MetricsManagerImpl.getLastProgressSnapshot(String)` is empty for multi-context steps. (#464, #495)
- **`mixed` steps** — `mixed` steps hold one concurrency permit per multipart upload, stop at their count limit, and need no seed items without GET or STAT. Drivers declare `StorageDriver.compositeResults()`. (#286, #332, #440, #489)
- **Recycle steps** — A count-limited recycle step no longer overshoots its count, and one with output duplicates no longer ends early. (#449, #487)
- **Steady window with retry** — With `load.op.retry=true` and a finite input, the steady window now ends when dispatch finishes, as without retry, so steady rows change. (#403)
- **Reused step id** — **Compatibility:** a CREATE or READ step reusing a step id in its log directory now fails at start, not at close. (#320, #482)
- **Stopped steps end sooner** — A stopped step settles queued operations faster, so it ends seconds after its limit. (#355)
- **Size limit warning** — A DELETE, STAT or NOOP load with `load.step.limit.size`, which counts transferred bytes and cannot stop it, now warns at its start. (#443)
- **Standalone DELETE** — DELETE errors and early stops are reported once and correctly, traced DELETE is refused up front, and verification no longer floods `HEAD`s or fails at 2 GiB. (#278, #306, #374, #375, #480)
- **`result.xml` start date** — `result.xml` and `result-threshold.xml` no longer show a 1969 start date when a step closed before its row was written. (#376)
- **Mock drivers** — `netty-mock` no longer overflows the stack, and `dummy-mock` concurrency is no longer negative. (#284, #349)
- **Op traces** — Distributed traces are collected once per step, into the right file, and unsent attempts have an empty `Duration[us]`. (#465, #492, #493)
- **Manifest item files** — Manifest steps write bucket and key to `item.output.file`, and a saved items file with a manifest header is refused with exit 1. (#401, #435, #452)
- **Versioning** — Versioned reads select their version, retries keep it, and `~` in a path is no longer a version separator. **Compatibility:** a missing version now gives 404, and `dataUriPath` receives `key~versionId`. (#319, #395)
- **Request signing** — SigV2 listings, encoded version IDs, SigV4 URI arguments and several secrets now sign correctly; SPT's own signing no longer reads keys put into `signingKeyCache`. (#295, #319, #338, #342)
- **Object keys** — Keys with `?`, `#`, spaces, empty segments or under a trailing slash are addressed exactly; a path-input DELETE of a key with an empty segment could delete a different object (since 5.10.1). **Compatibility:** `key?versionId=abc` names a key; `HttpStorageDriverBase` adds `requestPath(String)`. (#387, #438, #442)
- **Path item input on `s3`** — On `s3` and `s3-rdma`, a path item input no longer stops after or repeats its first listing page, and keys SPT didn't generate are read with data offset 0 instead of failing. (#290, #352, #438)
- **Long requests** — On `s3`, `s3-rdma`, Swift and Atmos, `storage.net.timeoutMilliSec` is now an inactivity timeout, so a long transfer that keeps moving no longer fails. (#328)
- **Range UPDATEs** — On `s3`, `s3-rdma`, Atmos and Swift, fixed-range appends and retried random-range UPDATEs now record sizes and ranges correctly, so verified reads pass. (#485, #497)
- **Verified reads** — A verified READ now fails as corrupt on a short or long body, and a refused one keeps its HTTP status instead of `RESP_FAIL_CORRUPT`. (#343, #496)
- **Copies** — A copy sent again by recycle or `load.op.retry` now reads its original source, and an `s3-rdma` copy is always an HTTP server-side copy. (#344, #385, #507)
- **Dispatch task failure** — A cooperative driver whose dispatch task stops on an unexpected error now fails the step instead of silently stopping sending. Since 5.4.0. (#500)
- **`s3-aws` byte counts and timing** — **Compatibility:** `s3-aws` multipart CREATE counts parts only (about half the bytes), DELETE, STAT and NOOP count 0 bytes, and upload latency covers only the completion. (#436, #455)
- **`s3-aws` operations** — Split reads, part retries, copy mode and UPDATE now work, listed keys with a slash no longer act on another bucket, and requests at a signal complete. (#290, #294, #298, #301, #331, #444)
- **I/O workers that do not stop** — When an `fs` or `s3-aws` I/O worker doesn't stop within 1 s, the step now warns and closes normally instead of losing its lifecycle files. (#458, #471)
- **`fs` at high concurrency** — `fs` no longer stops serving, with the run exiting 0, when its concurrency exceeds the virtual-thread carriers (see **Launcher JVM options**). Since 5.7.0. (#498, #503)
- **`fs` range UPDATEs** — `fs` UPDATEs with random ranges or appends across the data ring's end, or fixed-range lists mixing appends, now write, size and count correctly. (#441, #457, #494)
- **`fs` listings and copies** — `fs` listings yield only regular files and keep SPT-written offsets, so verified reads pass, and copies from a listed path now work. (#362, #391, #413)
- **Copy into its own source** — A copy-mode step whose output path is its input path (on `fs`, also a parent of it) now fails at start, and an `fs` copy onto its own source no longer truncates it. (#439, #507)
- **`fs` failure status** — **Compatibility:** only out-of-space is `RESP_FAIL_SPACE`; other failures are `FAIL_IO` and retried. (#417)

## [5.17.0] - 2026-11-11

### Added

- **Per-bucket metrics** — A step with more than one target bucket now writes `metrics.bucket.total.csv` and `metrics.bucket.steady.total.csv`, with counts, rates and timings per bucket and operation type. `--bucket-metrics=false` (engine `output.metrics.bucket.enabled`) turns them off.
- **Driver statistics in the metrics JSON** — Rows of `/metrics/json` and `/metrics/fleet/json` gain an optional `driver_stats` object with the counters and gauges a storage driver reports about itself, summed over nodes in fleet rows (metrics schema 5). The `s3-rdma` driver reports its RDMA and HTTP data path counts, buffer registrations and pool levels. See `cli/docs/S3_RDMA.md`.
- **S3-RDMA data path in the run summary** — For each step in which the `s3-rdma` driver sent payload requests, the run summary shows the transfers made over RDMA and those sent over HTTP, and warns when a step moved no payload over RDMA. Each step's final statistics are stored in `spt_run_params.json` under `driverStats`.
- **Driver statistics on the Prometheus endpoint** — `/metrics` on the entry node now exports the fleet totals of each running step's driver statistics, as `spt_driver_<name>_total` counters and `spt_driver_<name>` gauges.
- **Bucket sets** — `spt run --bucket-count N` spreads the objects a run creates over `N` buckets named `<bucket>-0` to `<bucket>-<N-1>`, and `--buckets`, `--buckets-file` or `S3_BUCKETS` names the buckets instead. Bucket sets work with `write`, `write-verify`, seeded `read` and `delete`, and `mixed` on the `s3`, `s3-aws` and `s3-rdma` drivers; other workloads reject a set of more than one bucket. See [Target Buckets](cli/docs/TARGET_BUCKETS.md#bucket-sets).
- **Steady-state metrics** — Each step is now also measured over its steady-state window, from the end of warm-up to just before the drain, in `metrics.steady.total.csv` with the window's start, turnovers, trend, variation and status; existing outputs are unchanged. The run summary shows IOPS Steady and Bandwidth Steady beside the averages, and the JSON metrics API (`metrics_schema` 5) adds a `steady` object. A distributed run needs the same engine version on every node.
- **NIC preview in `spt verify`** — `spt verify --interfaces auto`, or a list of interfaces, addresses or RDMA devices, previews on each host the NICs and Paths a run would use for its S3 endpoints, and fails a host whose plan has a failure. See [`spt verify`](cli/docs/SPT_SYNTAX.md#nics-and-the-nic-plan).
- **NIC list in `spt verify`** — With an SPT 5.17 or later image, each host's verify report now ends with its NICs: state, address, speed, MTU, NUMA node and RDMA device. The image adds `/opt/spt/spt-nic-plan`, which prints a host's NIC inventory and plan as JSON.
- **NIC sets in the engine** — The `s3` driver can now spread its requests over chosen client NICs, set with the engine setting `storage.net.interfaces` (`auto` or a list). Each engine plans the NIC set on its own host, binds its connections to each NIC, splits the concurrency limit across the NICs, and skips a failing NIC while others are working. Control requests, such as bucket checks and multipart aborts, keep the kernel's route.
- **Per-path NIC evidence** — A step whose `s3` driver has a NIC set now writes `nic.paths.csv`, with each NIC and endpoint pair's request attempts, how they ended, and payload bytes. The CLI fetches the files and names them in the run summary. See the engine's [per-path NIC evidence](engine/core/spt-base/README.md#per-path-nic-evidence).
- **NIC sets in `spt run` and `spt replay`** — `spt run --interfaces auto`, or a list of interfaces, addresses or RDMA devices (also `SPT_INTERFACES`), gives every engine of the run a NIC set for the `s3` and `s3-rdma` drivers, and `spt replay --interfaces` does the same. Each step also writes `nic.set.json`, and the run summary shows the interfaces and event loops in use. See [Network Interfaces](cli/docs/NETWORK_INTERFACES.md).
- **Admission barrier for NIC sets** — A step in which any engine has a NIC set now starts operations on every engine at once, after all have prepared, and fails if one engine fails or `load.step.preparation.timeout` (default `10m`) passes. Its duration and rates count from that moment, so they exclude preparation.
- **Host overrides for NIC sets** — `spt run`, `spt replay` and `spt verify` now take `--host-interfaces <host>=<value>` (also `SPT_HOST_INTERFACES`), so hosts with different NICs can each have their own value, or `none` to turn NICs off on one host.
- **NIC sets for the `s3-rdma` driver in the engine** — With `storage.net.interfaces`, the `s3-rdma` driver now opens one RDMA context per NIC on that NIC's device, and each operation keeps its requests on one NIC. Each NIC has its own buffer pool, preparation and copy threads, and by default `max(4, hardware threads / 48)` event loops, so a slow NIC delays only itself. See [S3-RDMA with a NIC set](cli/docs/S3_RDMA.md#nic-sets).
- **RDMA pool check and pre-warm with a NIC set** — A step whose `s3-rdma` driver has a NIC set now checks, before any object operation, that each NIC's buffer pool fits in direct memory, then pre-warms the pools so the load starts warm. The new engine setting `storage.rdma.poolShortfall` decides whether a short pool fails the step (`fail`, the default) or only warns (`warn`).
- **RDMA columns in `nic.paths.csv`** — The per-path CSV moves to schema 2, which adds `rdma_succeeded` and `http_succeeded` columns and per-NIC buffer pool counters for the `s3-rdma` driver. A reader that goes by column name reads both versions.
- **`spt run --interfaces` for the `s3-rdma` driver, and sized direct memory** — `--interfaces` and `--host-interfaces` now work with `--s3-driver rdma`, and `--rdma-pool-shortfall fail|warn` sets the pool check. With a NIC set, the CLI sizes each container's `-XX:MaxDirectMemorySize` from that host's NIC plan when `SPT_JAVA_OPTS` doesn't set it, and `spt verify --use-rdma` previews the sizing. See [S3-RDMA with a NIC set](cli/docs/S3_RDMA.md#nic-sets).
- **Event loops in every run's results** — Every engine now writes `event.loops.json` for each step, with each driver's event loops and what sized them, and the run summary shows an `Event loops` line. See [Event loops](cli/docs/EVENT_LOOPS.md).

### Changed

- **Fewer default event loops on large clients** — With `storage.driver.threads` unset, Netty-based drivers on the default route, including `s3` and `s3-rdma` without a NIC set, now run `max(4, hardware threads / 24)` event loops instead of `max(4, hardware threads / 8)`; clients with fewer than 40 hardware threads keep 4. On a client with 192 hardware threads, 10 KiB GETs carried 16% to 29% more for about half the client CPU per operation. Set `storage.driver.threads` for the earlier count; see [Event loops](cli/docs/EVENT_LOOPS.md#default).
- **Huge pages in the image** — The SPT image now sets `GLIBC_TUNABLES=glibc.malloc.hugetlb=1`, so malloc asks for huge pages where the host's transparent huge pages mode is `madvise`. This roughly halved RDMA pool pre-warm time, with no change measured under load.
- **Driver extension methods** — `NettyStorageDriverBase.releaseTransport(Channel)`, `CoopStorageDriverBase.hasAvailableDispatchCapacity()` and `CoopStorageDriverBase.dispatchAttemptLimit(int)` are now protected. A driver extension that declares a method with one of these signatures now overrides it, or no longer compiles if it declares it with weaker access; rename that method.
- **Dependency updates** — The CLI is built with Go 1.27.4 (previously 1.25.14), which building it from source now needs, and the engine image uses Eclipse Temurin JRE 25.0.5. Updated Netty to 4.1.140, AWS SDK/CRT to 2.57.11/0.50.0, Jackson to 2.22.4, and several Go modules.

### Fixed

- **Spurious ERROR at the end of every `mixed` run** — A `mixed` step that stops normally no longer logs `MixedLoadGenerator error in doWork` with `java.io.EOFException`. It didn't affect results.
- **Outdated libraries inside extension JARs** — The `mixed`, `pipeline` and `weighted` extensions no longer bundle outdated copies of Jackson, SnakeYAML and Log4j that image scanners flagged; they use the engine's. The `s3-tables` extension now bundles Parquet 1.18.1, fixing CVE-2025-30065.
- **`NullPointerException` in every step's errors log** — A step's errors log no longer records a `NullPointerException` from closing the driver that checks target buckets. Present since 5.16.2.
- **`spt run delete --cleanup` with objects left to clean** — A seeded DELETE whose cleanup removed objects now exits by its measured result. It used to exit 1 with "unexpected current-run DELETE step" or "missing authoritative terminal DELETE step".
- **Ordinary runs that failed outright** — A `read`, `write`, `mixed` or `tables` run now exits 1 if every request of a phase failed, instead of 0, and a `list` run that found no objects and had failed requests also exits 1. The summary has a new `Failed` column. Partial failures still exit 0.
- **Steady windows across an outage** — The summary now warns when a `valid` steady window's rate didn't hold (a trend of -50% or lower, or a CV of 0.5 or higher). The window stays `valid`, and the cutoffs are uncalibrated.
- **A `written.csv` manifest as `--read-items-file`** — A `mixed` run reading from a `written.csv` manifest now reads each row's object. Every READ used to fail with 404, because the row's bucket was lost.
- **Bad items input and failed starts** — A blank or invalid line in an items file, an unreadable or empty items file, a listing that fails part-way, or an engine that fails to start now fails the run with exit 1 and a named reason, instead of passing with a wrong count. A scenario run with `--run-scenario` now exits 1 on any terminal failure.
- **`spt replay` exit code** — A replay whose scenario fails after its first step now exits 1 instead of 0.
- **`spt run delete --duration`** — A duration DELETE now runs for its requested duration. It used to stop almost at once and exit 1, with most of its inventory unattempted.
- **`--delete-items-file` in a distributed `mixed` run** — Each engine now deletes its own share of the file's rows. Every engine used to delete every row, which multiplied the reported DELETE count and rate by the number of engines.
- **Large `spt run delete` runs** — A DELETE whose step takes a moment to finish no longer exits 1 with "engine terminal state is RUNNING" after deleting everything. A failed DELETE step's error now leads with the step's own reason.
- **`spt run read-verify` on an empty bucket** — With no `--prefix` and more than one thread, `read-verify` on an empty bucket no longer hangs. It exits 1 with "selected zero objects", or 0 with `--allow-empty-selection`.
- **`spt run delete` across buckets** — A DELETE with `--delete-batch-size=1` over several buckets now works on all of them at once, instead of one bucket after another.
- **`spt run delete --validate-inventory`** — A count-based DELETE with `--validate-inventory` now runs its post-delete verification and finishes, instead of exiting 1 after correct requests.
- **`spt run delete --label`** — A standalone DELETE with `--label` no longer exits 1 with "planned DELETE step identity ... has no stable ordinal" after correct requests.
- **`spt run delete --items-file`** — A DELETE from an items file now exits by its result. It used to exit 1 with "failed to retain DELETE frozen selection evidence" after correct requests.
- **A multipart part that loses its connection before any response** — When a multipart part lost its connection before any response and its retry succeeded, the HTTP-based S3 drivers never completed or aborted the upload, which could stall the step until its time limit. The upload now completes after the retry.
- **A multipart completion or abort that cannot connect** — A multipart upload whose completion request cannot connect is now aborted, instead of staying open on the target with its parts. The operation still fails, and an integrity run's `multipart.lifecycle.csv` now records such uploads.
- **A multi-range read whose range runs out of retries** — When one range of a multi-range read failed on every retry, the read could be counted as a success or not at all, and could stop the driver sending requests. It now finishes its other ranges and counts as failed.
- **Object names that start with the bucket name** — The HTTP-based S3 drivers treated an object name that merely started with the bucket's name as already holding its bucket, so `--bucket abc --prefix abcdef/` wrote into bucket `abcdef` and `--prefix abc/` lost the prefix, with exit 0. A name now holds its bucket only when the match ends at a `/`. **Compatibility:** objects that earlier versions wrote this way stay where they were written, and items files and manifests from those runs still name the old keys.
- **Rate-limited runs start paced** — With `load.op.limit.rate` set, each node sent up to one batch at full speed before pacing began, so short runs reported rates well above the limit. Each node now paces from its first operation.
- **Mixed cleanup on several workers** — `spt run mixed --cleanup` on more than one worker left objects behind, because cleanup read only the entry engine's list. Cleanup now collects every worker's list first, and the run's `put-remaining.csv` covers every worker.
- **Collecting a worker's item list survives a failed read** — A failed read while collecting a worker's item list is now retried up to 3 times. A list that still can't be read is kept on that worker with an error, instead of being deleted.
- **The `dummy-mock` driver stops like the real drivers** — The `dummy-mock` driver now refuses operations once a stopping step closes admission, so no operation completes after the step's outputs have closed.
- **A step's final values come from its own last read** — A metrics read still in progress as a step ended, such as a CLI poll or a Prometheus scrape, could replace the step's final totals with earlier counts. Final values now always come from the step's own last read.
- **Endpoint slicing when the node count does not divide the endpoint count** — With `--slice-endpoints`, when the node count did not divide the endpoint count, the later nodes targeted every endpoint instead of their own group. Each node now targets the group the log lists for it.
- **RDMA readiness in `spt verify` covers every device** — `spt verify --use-rdma` now checks the port of every RDMA device in the container, not just the first, and warns about each inactive one.
- **A JavaScript array in a scenario step's configuration** — A list setting written as a JavaScript array in a scenario's `.config(...)` or `.append(...)` now works like the same comma-separated string, instead of failing with `Scenario syntax error`. Three shipped example scenarios that could not run are corrected.
- **Pipeline steps hand over every item** — In a `PipelineLoad` step, a sub-step after the first could end before processing every result of the sub-step before it, and the handoff could stall the step past its time limit. Each sub-step now waits for and processes every result, so `spt run mock --cleanup` deletes while it creates and its create phase can run about 10% slower.
- **In-flight counts of `mixed` steps** — A `mixed` operation that finished before the step had counted it as sent stayed counted as in flight, so `ConcurrencyCurr` and `ConcurrencyMean` could read too high. Requests, rates and latencies were not affected.

## [5.16.2] - 2026-10-22

### Added

- **Concurrent local runs** — Added `spt run --rmi-registry-port` (default 1099) to set the local engine's RMI registry port, so several `spt run` instances can run on one host at once, each with its own `--api-port` and registry port. Before, a second instance failed to start with `Port already in use: 1099`. Remote and distributed runs keep port 1099 and reject any other value.

### Changed

- **Target-bucket provisioning** — Before each phase of an `s3`, `s3-rdma` or `s3-aws` workload starts, the engine on the entry node now checks the phase's target buckets: the bucket it writes to, the bucket it reads or lists, and every bucket its items file names. It creates a missing bucket only for the phase that writes the run's objects (the write or seed phase), and only after the target answers 404. `spt run --provision-target-bucket=false` (engine `storage.targetBucket.provision`, default `true`) still checks every bucket but never creates one. A bucket that is missing or not accessible ends the run before any object operation, with the phase and the cause in the console and exit code 1. Before, each worker checked and created the bucket on the first object it wrote, distributed workers could race to create it, and a failure only failed operations. Existing buckets are used as they are; SPT never clears, deletes or reconfigures a bucket. See [Target Buckets](cli/docs/TARGET_BUCKETS.md).
- **S3 region** — The `s3-aws` driver now picks its region in the same order as the other S3 drivers: `--region` or `storage.region`, then the region of a standard AWS endpoint (`s3.<region>.amazonaws.com`), then `us-east-1`. Before, it used `eu-west-2` when no region was set. `spt run` now also reads `S3_REGION` when `--region` is not given. A CreateBucket request to a standard AWS endpoint outside `us-east-1` carries the region's location constraint.
- **Bucket names in custom scenarios** — A per-operation expression (`${...}`, `#{...}`) in the bucket segment of `item.output.path` now fails the step at start with a configuration error, because the bucket must be known before the phase starts; keep such expressions after the bucket, as in `/bucket/${...}`. An initialization expression (`%{...}`) in the bucket segment, including the engine's default timestamped output path, is now evaluated once by the entry node, so every node of a distributed run writes to the same bucket instead of one per node.
- **`--create-prefix` deprecated** — The flag never had an effect. It is now hidden, prints a deprecation warning, and will be removed in the next minor release.
- **S3-AWS workers** — With `storage.driver.threads` unset, the `s3-aws` driver now runs one I/O worker per concurrency permit instead of at most one per hardware thread. Every request blocks its worker, so a run with `--threads` above the node's CPU count previously kept only as many requests in flight as the node had CPUs and queued the rest behind busy workers; it now keeps the configured number in flight. A worker blocked in a request no longer takes queued permits with it: new operations go to idle workers first.

### Fixed

- **Bucket checks taken for a missing bucket** — The `s3` and `s3-rdma` drivers treated any failed bucket check, an authorization failure (401, 403) or a server error included, as a missing bucket and tried to create it. Only a 404 now counts as missing; any other answer is reported as the bucket being inaccessible, and no create request is sent. Worker logs no longer print the response body of a failed bucket check.
- **Runs that fail during setup** — A run that fails before any phase slice starts now ends with an engine `FAILED` status that carries the step, the category and the message, and `spt run` exits 1 for every workload. The console shows that cause rather than a missing-metrics error, and a distributed run ends instead of waiting for metrics that never come.
- **S3-AWS lost requests** — A request the AWS client lost with no connection (so that `storage.crt.socketTimeoutMs` could not see it) stayed in flight for the rest of the run and, through the worker it blocked, stalled every permit queued behind it. The driver now puts a deadline on each request with `storage.crt.requestTimeoutMs` (default 300000, `0` for no bound), from the moment it makes it until the response has been read in full, a GET's body included: a request that outlives it is cancelled and fails as a timeout, counted and logged like any other.
- **S3-AWS stop with a lost request** — A step that stopped with such a request in flight waited for the whole of `load.op.wait.limit`, could not be stopped within the engine's budget, and ended with the operation still active. Once the step has closed admission, the driver now gives the requests in flight `storage.crt.stopTimeoutMs` (default 5000, half of the engine's budget for stopping a run; `0` to turn off) and then cancels them, a GET still reading its body and a request made after the grace included, so they end as `INTERRUPTED` and the stop completes within the budget. A driver stopped and started again gets a fresh grace for each stop.

## [5.16.1] - 2026-10-19

### Fixed

- **S3-AWS stalled requests** — The `s3-aws` driver now applies `storage.crt.connectionTimeoutMs` (default 5000) and `storage.crt.socketTimeoutMs` (default 30000) to all of its S3 clients. Before, a request that stopped making progress stayed in flight indefinitely and could keep the step from stopping. Now such a request fails as a timeout once its connection has moved no data for `socketTimeoutMs`, possibly after the AWS client retries it. `0` turns this off; any other value must be at least 2000. Requests still in flight when the driver stops are now cancelled.
- **S3-AWS small PUT failures** — `s3-aws` PUTs of 8 KiB or less no longer fail with "Unexpected read size" when the object's data runs past the end of the generated data buffer (`item.data.input.layer.size`, default 4MB) and continues from its start. With the default `item.data.dedupable: true`, this failed about one 4 KiB PUT in 1,000 before sending it.

## [5.16.0] - 2026-10-13

### Added

- **S3 region selection** — Added `spt run --region` and engine YAML `storage.region` support to explicitly select the AWS region for S3 requests. Omitting the setting preserves each driver’s existing region selection.
- **S3-RDMA data-path summary** — The `s3-rdma` driver now logs one end-of-step summary in `messages.log` showing how many data operations actually moved over RDMA, were declined by the server, failed, or used HTTP (RDMA unavailable, below threshold, oversize, ineligible, or preparation fallback).
- **Automatic RDMA local address** — When `--rdma-local-ip` is not set and `--rdma-device` is `auto`, each worker now selects the local address it routes toward the first S3 endpoint for RoCE GID selection, so distributed runs no longer need one shared address. Leave the flag unset for multi-host runs; a named `--rdma-device` keeps device selection authoritative.
- **S3-RDMA payload copy threads** — Added `spt run --rdma-copy-threads` (env `RDMA_COPY_THREADS`, engine `storage.rdma.copyThreads`) to copy each RDMA PUT payload of 2 MiB or more into its buffer on several threads instead of on the driver's dispatcher thread alone. The default of 1 keeps the previous behavior.
- **Legacy RDMA byte-count option** — Added `spt run --rdma-allow-missing-bytes-header` (env `RDMA_ALLOW_MISSING_BYTES_HEADER`, engine `storage.rdma.allowMissingBytesHeader`) for servers that report RDMA GET success without `x-amz-rdma-bytes-transferred`; it counts the requested size instead of failing the read.
- **S3 endpoint selection** — Added opt-in `--endpoint-selection` for the Netty S3 driver to choose the connect destination of every request attempt: `round-robin` over the `--endpoints` addresses, or `per-request-dns`, a fresh DNS lookup of the endpoint hostname. The default mode is unchanged; see `cli/docs/ENDPOINT_SELECTION.md`.

### Changed

- **S3-RDMA buffer reuse** — The `s3-rdma` driver now keeps registered buffers and reuses them across operations instead of allocating, zero-filling, and registering a new buffer for every PUT and GET, which limited RDMA throughput. A buffer is reused only after the server's final response to its request, and a buffer used by an integrity-verified GET only after that GET verified; buffers of requests that time out, lose their connection, or fail are deregistered. Pooled buffers stay within half of the JVM's direct-memory limit and are released when a per-operation buffer would otherwise not fit; transfers above 1 GiB are not pooled. `spt run --rdma-buffer-pool=false` (env `RDMA_BUFFER_POOL`, engine `storage.rdma.bufferPool`) restores per-operation buffers. The RDMA data-path summary in `messages.log` adds pool counters.
- **Remote entry-node log relay** — Entry-node output now arrives over one `docker logs --follow` SSH session instead of a new SSH session twice a second, reducing CPU load on the entry host. The console still shows only the engine's stdout; its stderr (such as JVM and logging warnings) is kept only in the CLI log, and only with `--log-level debug`.
- **Dependency updates** — The CLI is now built with Go 1.25.14 (previously 1.25.10). Updated Netty to 4.1.139 (netty-tcnative 2.0.84), AWS SDK/CRT to 2.55.14/0.48.5, Log4j to 2.26.1, Jackson to 2.22.3, Jetty to 9.4.58, Commons Codec to 1.23.0, Commons Lang to 3.21.0, Guava to 33.7.2, Avro to 1.11.5, Disruptor to 3.4.4, SLF4J to 1.7.36, Bouncy Castle TLS to 1.86.2, and Docker Go connections to 0.8.2.

### Fixed

- **S3-RDMA reply validation** — RDMA PUT and GET now honor the server's `x-amz-rdma-reply` and `x-amz-rdma-bytes-transferred` headers. A server that declines RDMA (HTTP 200 with reply 501, or no reply) previously produced "successful" writes counted at full object size although nothing was stored; declined PUTs now fail. Declined GETs are counted once over HTTP when `--rdma-fallback` is enabled and fail otherwise. GET bytes come from the server's reported transfer size, and a success without that header, a byte-count mismatch, or any HTTP body (including chunked bodies) on an RDMA success fails as corrupt.
- **S3-RDMA multipart uploads** — The multipart initiate request no longer allocates, copies, and registers the entire object; only upload parts use RDMA, each with a part-sized buffer. Parts that fail RDMA preparation or time out now settle their upload's part accounting exactly once, so retries and abort proceed.
- **S3-RDMA ranged reads** — Reads with fixed or random byte ranges now use HTTP instead of an RDMA buffer sized for the whole object, which previously miscounted or failed valid range responses.
- **S3-RDMA memory exhaustion** — An RDMA buffer allocation that runs out of JVM direct memory, or a PUT payload copy that runs out of memory, now fails the operation, or sends it over HTTP with `--rdma-fallback`, instead of escaping the driver and stopping its dispatch of further operations.
- **S3-RDMA fallback setting** — With `--rdma-fallback` disabled, RDMA buffer-registration or token failures now fail the operation instead of silently sending it over HTTP.
- **S3-RDMA fallback payload** — With `--rdma-fallback`, a PUT whose RDMA preparation failed after its payload was copied (for example, when no RDMA token could be generated) was sent over HTTP without its body and failed. The fallback request now carries the whole payload, and the same failure with `--rdma-fallback` disabled no longer reports the object's bytes as written.
- **Partial-read retries at stop** — A partial read whose retry had not yet sent its request when a run stopped now delivers its earlier failure exactly once. Previously, the failure was counted but its result was never delivered, and the run ended with “Range result delivery failed.”
- **DELETE failure-budget reporting** — Duration-based DELETE runs now propagate a failure-budget exception consistently when the budget is exceeded during worker startup, matching failures detected during active waiting.
- **Composite expression evaluation** — Give each expression segment its own evaluation context to prevent intermittent method-resolution failures when synchronous and asynchronous segments run together.

- **Write prefixes and saved manifests** — `spt run write` now honors `--prefix` before any shard directories, preserving complete object keys in saved manifests for subsequent reads and cleanup. Combining `--save-items` with `--cleanup` retains the manifest after object deletion. Workloads that do not support `--prefix` now reject it explicitly instead of silently ignoring it.
- **Run labels on result artifacts** — `spt run --label` now applies the same sanitized label to generated step IDs and their result filenames as to the results directory. Runs without a label retain the `mt` prefix.
- **Distributed launch messages** — Ordinary distributed workloads now report “distributed run” instead of the misleading “distributed replay.”
- **Verification service startup** — `spt verify` now polls the required service ports for up to 30 seconds instead of checking once after a fixed ten-second sleep. Healthy engines that start more slowly can pass, already-ready engines proceed immediately, and unavailable ports still cause a bounded failure followed by container cleanup.
- **False metrics-schema warning at run start** — The TUI no longer reports “Incompatible metrics JSON … requires metrics_schema >= 2” while engines are reachable but have not yet published metrics for the current run, such as during the pre-step stabilization pause. Genuinely incompatible metrics payloads still produce the warning, including when they first appear after startup.
- **Credentials in step config logs** — The engine now masks storage credentials in each step's logged `config.yaml`, which single-host runs keep under `.node-home` in the results folder.

## [5.15.2] - 2026-09-21

### Fixed

- **Large-object SigV4 signing** — Sign S3 requests with payload lengths above 2 GiB without rejecting their 64-bit `Content-Length` values.

## [5.15.1] - 2026-09-16

### Fixed

- **Distributed TUI metrics** — Fixed frozen graphs and zero-valued progress during distributed runs by preserving the effective run and cluster identity in live and terminal metrics. Worker metrics now use the submitted step identity after startup while retaining safe fallback behavior for missing or legacy identity configuration.

## [5.15.0] - 2026-09-15

### Added

- **Partial S3 reads** — Added opt-in `--range-size`, `--range-offset`, and `--range-align` flags for fixed or random single-range READs with the Netty S3 driver. Strict response validation, retained retries, `range.read.csv`, and reconciled result summaries account for logical reads and transport attempts separately. Explicit operation traces include local selection and transport failures. AWS and S3-RDMA support are deferred; release-baseline READ/WRITE performance qualification remains pending.

- **Standalone S3 DELETE benchmarking** — Added public `spt run delete` support with safe seeded inventories, explicit canonical manifests, and guarded existing-prefix selection; single- and batched requests retain exact-version identities and report logical-request and object-outcome units separately. Optional full inventory validation and post-delete absence verification distinguish accepted API outcomes from confirmed absence. Qualification covers real-constructor Netty and AWS S3 canaries, hardware-free inherited-HTTP S3 RDMA contracts, lifecycle and distributed-routing safety, and versioned result and recovery artifacts.

- **Engine Build Information** — Added immutable engine provenance through `GET /version`, engine-local `engine.build.json`, and the combined CLI result artifact `engine.info.json`. Managed runs and replays check participating engine builds before scenario submission by default and show engine provenance in result summaries.

### Changed

- **Dependency updates** — Updated Jackson to 2.22.2, Commons Codec to 1.22.1, Guava to 33.7.1, Javassist to 3.33.0-GA, AWS SDK/CRT to 2.54.18/0.48.4, Bouncy Castle to 1.86/1.86.1, and Docker Go connections to 0.8.1.

- **Engine build mismatch policy** — `spt run` and `spt replay` reject known engine build mismatches by default. In addition to supported port-conflict handling, `--force` now permits a known build mismatch and records a prominent warning and forced-mismatch evidence; it cannot bypass malformed build information or collection failures.

### Fixed

- **Worker startup timeout** — Isolated advertised-IP detection's 10-second timeout from container startup and API readiness, preventing premature worker failures while preserving caller cancellation.

- **`spt replay` exit after completion** — `spt replay` could finish its workload, fetch results, stop containers, and print the summary, then never exit. The auto-results completion tracker was not bound to the replay run session, so the launcher was only released by the metrics-based completion heuristic, which does not fire for small distributed op-count replays. Replay now shares the authoritative terminal signal with `spt run`.

## [5.14.2] - 2026-08-13

### Changed

- **Recycled read dispatch** — Disabled the low-concurrency fast-recycle bypass introduced in v5.7.0 because directly resubmitting the same in-flight operations could restrict a duration-based read to a working set equal to concurrency. Completed operations now return through shared generator circulation, trading some low-concurrency dispatch efficiency for complete manifest coverage.

### Fixed

- **Recycled read working-set coverage** — Low-concurrency duration reads now circulate through the complete input manifest before repeating objects.

## [5.14.1] - 2026-08-11

### Added

- **Historical S3 version verification** — Added `read-verify --versions=current|all`; all-version discovery preserves exact `(bucket,key,version_id)` identities across every `ListObjectVersions` page, excludes and reports delete markers, and records `excluded_delete_marker_count` in completion evidence, the console summary, and `index.json`.

### Changed

- **Integrity completion schema v2** — Engine-produced completion records now use schema v2 to account explicitly for excluded delete markers; strict readers continue to accept legacy v1 records where that count is necessarily zero.
- **Root documentation** — Reorganized the README around a focused quick start and capability guide, clarified distributed Docker and SSH prerequisites and `spt verify`, documented version-matched engine images, and added a distributed TUI preview.
- **Dependency updates** — Updated the GitHub Actions Java setup action used by CI, artifact, and release workflows.

### Fixed

- **Multi-page verification discovery** — Recycled LIST discovery previously omitted intermediate pages and emitted the final page twice, so large `read-verify` prefix selections could verify only the final page. Discovery now publishes every page exactly once.
- **Failed verification discovery** — A failed LIST page could previously publish a valid-looking partial selection. Engine publication and CLI finalization now reject discovery evidence whenever any LIST operation failed.

## [5.14.0] - 2026-08-05

### Added

- **S3 persisted-data integrity verification** — Added `write-verify` and `read-verify` correctness workloads with v1 SHA-256 user metadata, full-object verification through current-version LIST discovery or exact-version manifests, corruption-specific exit code `20`, explicit empty-selection policy, and `--defer-verification` for CREATE-only seeding followed by later verification campaigns.
- **Integrity evidence and resumability** — Added canonical written/input/verified manifests and completion records, `verify-remaining.csv`, corruption diagnostics, digest-cost telemetry, multipart lifecycle evidence, structured step lifecycle, and distributed immutable-image or payload identity checks.
- **Direct-JAR integrity scenarios** — Added runnable `spt.jar` examples for write-and-read verification, CREATE-only seeding, and later verification from a QA-maintained item file.
- **Verification and maintenance helpers** — Added a repeatable `write-verify` test script and an engine line-count utility for local development and qualification work.

### Changed

- **Versioned integrity identity** — Metadata-mode reads carry S3 version IDs separately from object keys, while ordinary mode retains the legacy Netty `key~version` result naming for compatibility.
- **Verification run lifecycle** — Verification launch, artifact collection, finalization, shutdown, and summary generation now have explicit ownership and separately bounded cleanup so interrupted distributed runs retain attributable lifecycle evidence.

### Fixed

- **Legacy deterministic verification prefixes** — Parse only the generated leaf ID after configured prefixes and shards, and fail explicitly when it cannot be decoded instead of silently using offset zero.
- **S3 LIST integrity discovery** — Stream and validate LIST responses without buffering an unbounded page, distinguish root-level `Prefix` from `CommonPrefixes`, reject malformed or incomplete entries, and canonicalize discovered identities before verification.
- **Short-run rate metrics** — Preserve sub-second elapsed time when calculating IOPS and bandwidth so short phases no longer report zero rates.
- **Verification credential exposure** — Redact credential-bearing engine overrides from generated metadata, errors, dry-run output, trace output, and environment diagnostics while preserving exact values only for in-memory launch configuration.
- **Distributed interruption cleanup** — Stop the owned entry-node run before worker services, preserve STOPPED and downstream `not_started` outcomes, salvage partial evidence, and remove managed containers after interrupted verification runs.

## [5.13.1] - 2026-08-04

### Changed

- **Dependency updates** — Updated the GitHub Actions Java setup action.

### Fixed

- **Local saved-items reuse** — Local Docker runs now stage restrictive `items.csv` inputs as container-readable, read-only copies, allowing root-owned `0600` artifacts produced by `--save-items` to be reused with `--items-file`, `--read-items-file`, or `--delete-items-file` without changing the original file permissions.

## [5.13.0] - 2026-07-27

### Added

- **Prefix-sharded object naming** — Generated write, mixed, and read-seed keys now use concurrency-derived prefix directories by default; `--prefix-shards` selects an exact count or restores flat naming.
- **Read-phase settle control** — Added `--read-phase-pause-seconds` to configure the delay between seed, read, and cleanup phases.

### Changed

- **Engine scheduling efficiency** — Reused dispatch scratch state and moved recurring service tasks to dedicated platform threads to reduce client CPU overhead.
- **Dependency updates** — Updated Jackson, fastutil, Docker Go connections, and GitHub setup actions.
- **Netty failure diagnostics** — Added operation context to response-handler failure logs.

### Fixed

- **Sharded S3 lifecycle handling** — Cached bucket initialization across prefix paths to avoid redundant initialization during generated read workflows.

## [5.12.2] - 2026-07-16

### Fixed

- **IEC byte-size input** — CLI and engine size settings such as `--object-size` and `--item-data-size` now accept IEC suffixes (`KiB`, `MiB`, `GiB`, `TiB`, `PiB`, and `EiB`) while preserving legacy binary aliases such as `KB` and `MB`.

## [5.12.1] - 2026-07-14

### Changed

- **Dependency updates** — Updated `golang.org/x/tools`.

### Fixed

- **S3 write dispatch throughput** — Avoided repeated full-list scans during ordinary writes after composite-read batching.
- **Netty completion cleanup** — Cleared completed channel operations before reuse and released undispatched batch permits during shutdown.
- **Partial socket writes** — Corrected non-TLS file-region progress accounting for partial writes.
- **Remote execution routing** — Routed single remote-host runs through remote orchestration instead of local Docker.
- **Virtual-thread configuration** — Applied `load.service.threads` when engine containers start so workers use the requested scheduler parallelism.

## [5.12.0] - 2026-07-09

### Added

- **Bounded retries** — `load-op-retry` now retries only transient failures, uses exponential backoff, and is limited by the new `load-op-retryLimit` setting (default `10`; set `0` to disable retries).

### Changed

- **Binary byte-unit labels** — SPT now labels 1024-based byte sizes and bandwidth with IEC units (`KiB`, `MiB`, `GiB`, `MiB/s`, XML `MiBps`) instead of decimal-style labels (`KB`, `MB`, `GB`, `MB/s`, XML `MBps`). New result CSV files use `BWAvg[MiB/s]` and `BWLast[MiB/s]`, XML result files use `bw_unit="MiBps"`, and XML `filesize` values now render IEC size labels, including ranges such as `1KiB-2KiB`. The current CLI can still read legacy CSV totals with `BWAvg[MB/s]` and `BWLast[MB/s]`, but older CLIs and external scripts or dashboards that key on the exact old labels should be updated.

### Fixed

- **Live/status bandwidth conversion** — live TUI metrics and `spt status` now divide engine byte rates by 1 MiB before displaying `MiB/s`; previously those paths divided by 1,000,000 while using a binary-style label.
- **Retry reliability** — fixed several `load-op-retry` edge cases that could hang finite workloads, abandon pending retries, bypass configured throttles, or carry retry counts across successful recycled operations.
- **Distributed coordination stalls** — Docker entrypoints now set an RMI response timeout so transient worker-coordination stalls fail fast instead of blocking a run indefinitely.
- **Netty stuck-operation detection** — the default Netty idle timeout is now 30 seconds instead of 5 minutes, making short runs more likely to record stuck operations as failures. Set `--storage-net-timeoutMilliSec` explicitly for workloads that need longer idle headroom.

## [5.11.2] - 2026-06-29

### Changed

- **Dependency updates** — bumped `golang.org/x/tools` in the Go dependency group.

### Fixed

- **Local auto-results node log capture** — single-host local container runs now persist engine-side logs under a writable results-backed `.node-home` bind mount, allowing `--save-items` and other log artifacts to be written successfully without requiring host/container UID alignment.

## [5.11.1] - 2026-06-26

### Added

- **Bounded read-phase shuffle controls** — `spt run read` now supports `--shuffle` and `--shuffle-batch-size` to widen read randomness within the `ReadLoad` phase without globally exposing unbounded `load.batch.size`. The batch override is read-only, defaults to a bounded window when omitted, and is capped to avoid pathological buffer growth.

### Fixed

- **External items files in Docker runs** — `--items-file`, mixed `--read-items-file`, and mixed `--delete-items-file` are now rewritten to stable container paths and mounted into local or remote Docker test containers, allowing saved item catalogs to be reused by later read/delete workflows.
- **Large auto-results artifacts** — CLI artifact retrieval now downloads engine log artifacts larger than the engine log page size with HTTP range requests, preserving large `items.csv` files instead of truncating them at the first page.

## [5.11.0] - 2026-06-25

### Added

- **Archived workload replay** — added `spt replay --from <archive-folder-url>` to import archived SPT or legacy Mongoose workload artifacts, convert archived JSON or JavaScript scenarios, sanitize credentials, remap target environments, apply supported safe file-preparation transforms, generate equivalent S3 workloads, and launch single-host, remote-host, or distributed replay runs with trace capture and auto-results.
- **Linux arm64 CLI release binaries** — official GitHub releases now publish `spt-<version>-linux-arm64.gz` alongside the existing CLI assets, with checksum coverage for every packaged CLI binary.
- **SPT CLI self-update command** — added `spt update` for checking GitHub Releases and installing verified CLI release binaries. The command supports lightweight `--check` probes with distinct exit codes, prerelease selection, `--output` downloads, checksum verification, archive hardening, pre-download replace-access checks, and hardened GitHub transport. Windows running-binary replacement is intentionally disabled for now; use `--output` to download a verified Windows binary.
- **READ/LIST TTFB reporting** — Time to First Byte is now tracked for body-returning READ and LIST operations, including local filesystem reads and AWS SDK S3 LIST responses. Live/headless metrics and final summaries report TTFB only when samples are available, avoiding misleading mixed-workload or non-body-operation TTFB values.

### Changed

- **Mixed workload reporting** — mixed runs now render per-operation breakdowns in console/TUI final summaries, correct mixed interval/total CSV row shapes, suppress false artifact-health warnings when seed steps intentionally skip summary persistence, and emit final auto-results summaries after shutdown completes.
- **Release artifact gating** — GitHub release publication now waits for the published multi-architecture engine image before attaching release artifacts, and prerelease Docker tag validation now handles prerelease tags correctly.
- **Dependency updates** — refreshed Go indirect modules, GitHub Actions dependencies, and JVM dependencies for the 5.11.0 release prep, including Jackson Core/Databind/YAML 2.22.0 with Jackson Annotations 2.22, AWS SDK 2.46.17, AWS CRT 0.47.1, Bouncy Castle 1.84, JUnit Jupiter 5.14.4, SnakeYAML 2.6, commons-codec 1.22.0, Javassist 3.32.0-GA, hadoop-shaded-guava 1.5.0, and stax2-api 4.3.0.

## [5.10.4] - 2026-06-01

### Changed

- **Version-pinned default engine image** — the CLI now defaults to the matching versioned engine image instead of the moving `latest` tag, making CLI/engine behavior reproducible across runs. Use `--spt-image` to select a different engine image explicitly.

### Fixed

- **Headless completion detection** — fixed premature `--headless` completion when transient aggregate metrics briefly reported `Completed`, while preserving running state through temporary concurrency gaps. (PR #123)
- **Headless auto-results shutdown** — fixed a shutdown race that could prevent headless runs from reliably collecting final auto-results artifacts. (PR #125)
- **Headless multi-step read runs** — fixed multi-step completion detection so seeded read workflows wait for the actual read step instead of treating the seed step as the terminal workload. (PR #126)

## [5.10.3] - 2026-05-23

### Fixed

- **MPU completion race handling** — fixed race condition in multipart upload completion logic that could cause incorrect finalization timing. (PR #121)
- **CLI lint issues** — resolved linting warnings in CLI code. (PR #121)
- **CLI MPU batch override removal** — removed unnecessary CLI-level MPU batch override that conflicted with engine-level configuration. (PR #121)
- **MPU completion timing** — corrected timing logic in MPU completion operations to ensure accurate metrics reporting. (PR #121)
- **Terminal metrics refresh** — fixed TUI metrics display refresh to ensure real-time updates are rendered correctly. (PR #121)
- **Composite read batch dispatch** — fixed dispatch logic for composite read operations to prevent batch handling errors. (PR #121)
- **MPU scheduling and finalization** — improved MPU task scheduling and finalization to handle edge cases in distributed runs. (PR #121)
- **Jar-based MPU test helpers** — updated test helper utilities for jar-based MPU testing to improve reliability. (PR #121)
- **Multi-host headless completion hangs** — fixed issue where multi-host headless runs would hang after completion instead of exiting cleanly. (PR #120)

## [5.10.2] - 2026-05-19

### Fixed

- **Config YAML load.op key confusion** — config.yaml dumps now trim irrelevant `load.op.weight` keys based on step type. `MixedLoad` steps show only `load.op.weights` (distribution map); non-mixed steps (CreateLoad, ReadLoad, etc.) show only scalar `load.op.weight`. This eliminates the confusing dual-key output that made it impossible to distinguish step types from config dumps alone. (PR #118)

## [5.10.1] - 2026-05-08

### Fixed

- **S3 MPU object URI mismatch with trailing output paths** — fixed HTTP data URI joining when `item-output-path` ends with `/` and generated item names are bare. MPU init, part upload, complete, and abort requests now use the same object URI, avoiding backend-specific `404 Not Found` failures on storage systems that treat repeated slashes as significant object key characters. (PR #115)

## [5.10.0] - 2026-05-07

### Added

- **Real-time latency percentiles** — latency is now tracked in memory and reported as percentiles (`p50`, `p90`, `p99`, `p99.9`) through the Metrics API and final CLI/TUI summaries. The TUI now shows `p50` in place of mean.
- **Time-to-first-byte tracking** — TTFB is now recorded for body-returning operations, including LIST, and included in final reporting when available.

### Changed

- **Mixed workload distribution config key** — renamed the mixed workload engine config from `load.op.weight.{get,put,delete,stat}` to `load.op.weights.{get,put,delete,stat}` to avoid colliding with `WeightedLoad`'s scalar `load.op.weight` key. CLI-generated `spt run mixed` scenarios use the new key automatically; hand-written `MixedLoad` scenarios should be updated.
- **Trace output capture** — trace runs now record invocation details and attach trace output to run metadata and auto-results.

### Fixed

- **Mixed workload weighting and TTFB edge cases** — corrected mixed workload weighting behavior and tightened TTFB start timing so valid zero-length body-returning operations are not dropped.

## [5.9.2] - 2026-05-05

### Fixed

- **S3 multipart NPE on error responses** — `S3ResponseHandler` no longer throws `NullPointerException` when an MPU part PUT returns a non-2xx response without an `ETag` header. The handler previously attempted to record a null ETag into the parent task's context map (a `ConcurrentHashMap`, which rejects null values), surfacing as misleading "Premature channel closure" warnings that masked the real upstream 4xx/5xx failure. (PR #105)
- **Item name corruption with versioning enabled** — when versioning was enabled and a response omitted the `x-amz-version-id` header, the literal string "null" was appended to the item name (compounding `~null~null~…` across retries). Both header reads now early-out cleanly when absent. (PR #105)

## [5.9.1] - 2026-05-01

### Added

- **CRC64-NVME checksum support** — added support for the `crc64-nvme` checksum algorithm across all S3 drivers (Netty, AWS SDK, and RDMA). The Netty driver now includes explicit checksum strategy metadata and multipart checksum wiring for CRC64-NVME. The CLI `--checksum crc64-nvme` flag is now accepted for all S3 drivers (previously AWS-only). Added RDMA checksum parity tests covering CRC32, CRC32C, and CRC64-NVME known vectors. (PRs #101, #102)

## [5.9.0] - 2026-04-29

### Added

- **Post-quantum TLS handshake support** — the Netty HTTPS driver now offers hybrid post-quantum key exchange groups (`X25519MLKEM768`, `x25519`, `secp256r1`) during TLS 1.3 handshakes via the Bouncy Castle JSSE provider. Enabled by default in `prefer` mode with automatic classical fallback. Covers the `default`, `rdma`, and S3 Tables drivers. Engine config keys: `storage.net.ssl.pqcMode` (`off`/`prefer`/`require`), `storage.net.ssl.jsseProvider`, `storage.net.ssl.namedGroups`. See [`cli/docs/PQC_TLS.md`](cli/docs/PQC_TLS.md).
- **Data compressibility control** (`--object-data-compressibility`) — set a target compressibility percentage (0-100) for generated object data. Each 4KB chunk is split into pseudo-random and zero-filled portions, forcing the storage system's compression to evaluate every block. Engine config key: `item.data.input.compressibility`. (env: `SPT_OBJECT_DATA_COMPRESSIBILITY`)
- **Anti-dedupe stamping** (`--object-data-dedupable=false`) — stamp every 4KB of generated data with a 16-byte header (64-bit object identifier + 64-bit stream offset) to practically eliminate inline deduplication on typical fixed/variable chunking systems. Stamps are deterministic and consistent across all transfer paths (Netty, SSL, AWS SDK, RDMA). Engine config key: `item.data.dedupable`. (env: `SPT_OBJECT_DATA_DEDUPABLE`)
- **MPU concurrency limits** — add `--mpu-object-concurrency` and `--mpu-part-concurrency` flags to control object-level and part-level concurrency for multipart uploads. Prevents resource exhaustion and improves throughput control. Engine config keys: `load.op.create.mpu.objectConcurrency` and `load.op.create.mpu.partConcurrency`.
- **AWS CRT driver optimization** — optimize s3-aws storage driver to use AWS CRT (Common Runtime) library for improved performance and efficiency.

### Fixed

- **Post-5.6.0 AWS Driver performance regression** — fix performance issue introduced after 5.6.0 in the s3-aws driver.
- **Mixed-mode generator correctness** — fix correctness issues in mixed workload generator.
- **headObject rebase fix** — fix headObject to use s3AsyncClient after rebase.
- **Async stamp buffer lifetime race** — fix race condition in async stamp buffer lifetime management.
- **MPU init condition bug** — resolve MPU init condition bug in complete method.
- **Operation timing fields reset** — reset operation timing fields when generating MPU complete/abort requests.
- **Prometheus metric family names** — stabilize prometheus metric family names for consistency.
- **Operation result timing snapshot test** — stabilize operation result timing snapshot test.

### Changed

- **MPU dispatch backpressure** — harden coop MPU dispatch backpressure for better flow control.
- **Multipart limit warning noise** — reduce multipart limit warning noise.
- **Deduplication stamping** — use 64-bit object id in dedupe stamps for larger object space.

## [5.8.0] - 2026-04-17

### Added

- **Mixed Workload Benchmarking Support** — added native support for testing mixed operations simultaneously (`READ`, `CREATE`, `DELETE`, `STAT`). The CLI now exposes a `spt run mixed` command and scenario builder, supporting dynamic percentage distributions (e.g., `GET=45%`, `PUT=15%`, `DELETE=10%`, `STAT=30%`).
- **MixedLoad Engine Extension** — new native load step extension. Implements a single-generator, multi-operation state machine. Employs a non-blocking `deleteQueue` directly fed by `CREATE` completions, bounded spin locks, and re-rolls empty queues uniformly to prevent starvation or blocking.

### Fixed

- **Netty IO Buffer Sizing for Mixed Workloads** — fixed severe packet fragmentation and high context switching during mixed-object payloads. `MixedLoadStepLocal` now properly initializes socket buffers for `OpType.NOOP`, bringing `spt` mixed performance on par with competitive tools (e.g. Warp).

### Changed

- **Engine Threading Performance** — replaced busy `parkNanos` waits with cooperative thread `yield` across core engine queues and thread pools to reduce CPU waste during I/O stalls.
- **Dependency Updates** — bumped `netty` to `4.1.132.Final` (addressing 5 CVEs), `guava` to `33.6.0-jre`, and rolled out safe minor upgrades to Go CLI packages.

## [5.7.4] - 2026-04-16

### Fixed

- **Netty connection pool exhaustion failure** — resolved a `ConnectException: Connection is not active` bug where the `s3` (Netty) driver aggressively failed entire load operations if handed a stale/idle connection by the pool. The driver now automatically closes the inactive channel and loops to lease a fresh active connection without disrupting the request stream.

## [5.7.3] - 2026-04-13

### Fixed

- **`result.xml` well-formedness fix** — replace log4j2 header/footer with explicit wrapper-tag management in `MetricsManagerImpl`. The engine now logs `<result>` and `</result>` tags at step lifecycle boundaries, with safety cleanup in `doClose()` for abnormal shutdowns. The CLI's artifact fetcher includes a `normalizeResultXML()` safety net that strips stale wrappers and re-wraps entries. This eliminates the timing bug where log4j2's async rollover wrote `</result>` before the entries, producing malformed XML.

## [5.7.2] - 2026-04-13

### Fixed

- **`result.xml` format restored** — revert incorrect 5.7.1 change that collapsed per-entry `<result>` wrappers into a single document-level wrapper. Each metrics entry is again wrapped individually as `<result><result .../></result>`, matching the original Mongoose v3-compatible format.

## [5.7.1] - 2026-04-13

### Added

- **`--checksum` CLI flag** — enable per-object (and per-part for MPU) checksum validation with `crc32`, `crc32c`, `sha1`, or `sha256`. Environment variable: `SPT_CHECKSUM`. Works with both the Netty and AWS SDK S3 drivers. (PR #80)
- **S3-AWS driver checksum support** — the `s3-aws` driver now reads `storage.checksum.enabled` / `storage.checksum.algorithm` from config and sets the corresponding `ChecksumAlgorithm` on `PutObjectRequest` via the AWS SDK flexible checksum API. Supported algorithms: CRC32, CRC32C, SHA1, SHA256. (PR #80)
- **Netty S3 driver MPU checksum completeness** — multipart upload init requests now include the `x-amz-checksum-algorithm` header, the response handler captures per-part checksum headers, and the complete-upload XML body includes per-part checksum elements. (PR #80)
- **`result.xml` output** — engine now generates a `result.xml` artifact with per-operation metrics in a format compatible with Mongoose v3, including duration, latency, concurrency, byte counts, and success/fail tallies. The CLI fetches `result.xml` and `result-threshold.xml` automatically. (PR #81)

### Fixed

- **`result.xml` well-formedness** — closing XML tags moved from the log4j2 pattern to the appender footer so the output is always valid XML. (PR #81)

### Changed

- **Bump `actions/github-script` from 8 to 9** in the `github-actions` dependency group. (PR #82)

## [5.7.0] - 2026-04-09

### Changed

- **Docker runtime upgraded from JDK 21 to JDK 25** — enables compact object headers (JEP 519) and improved virtual thread scheduling for better small-object throughput. (PR #76)
- **Read throughput optimization** — replace `ArrayBlockingQueue` with lock-free `ConcurrentLinkedQueue` for operation recycling, reducing contention at high concurrency. (PR #73)
- **Fast-recycle dispatch** — short-circuit dispatch path for low-concurrency workloads; gate VT quiesce on concurrency level to avoid T8/T32 regression. (PR #74)
- **Write throughput optimization** — replace timed dispatch awaits with untimed to reduce VT-unparker overhead, eliminate per-request `Matcher` allocation in S3 header normalization, add JVM tuning flag `-XX:-DoJVMTIVirtualThreadTransitions`. (PR #75)

### Fixed

- **Backpressure signal-loss race** — fix `await()` signal-loss race condition in dispatch task that could cause stalls under sustained load. (PR #75)
- **Connection failure permit leak** — fix semaphore permit leak when Netty connections fail during setup. (PR #75)
- **RDMA native library not packaged in release artifacts** — release workflow was missing RDMA build dependencies, so `libspt_rdma.so` was never compiled into the shadow JAR. Added build-time logging when the native build is skipped. (PR #79)

### Tests

- **Netty and HTTP driver test coverage** — add unit tests covering HTTP response status mapping, data URI path generation, range-header serialization, exception-to-status mapping, and chunked NIO streams. HTTP module line coverage 23% to 43%, Netty module 30% to 38%. (PR #77)

## [5.6.0] - 2026-04-04

### Added

- **AWS SDK S3 storage driver (`s3-aws`)** — new pluggable driver built on AWS SDK for Java v2 with the Apache HTTP client. Supports CREATE, READ, UPDATE, DELETE, and LIST operations. Select with `--s3-driver aws`. (PR #61)
- **`--s3-driver` CLI flag** — choose between `default` (Netty), `aws` (AWS SDK), or `rdma` at runtime. Environment variable: `SPT_S3_DRIVER`. (PR #67)
- **S3 Multipart Upload enhancements** — per-part checksum verification, per-part retry (up to 3 attempts), automatic abort on failure, and MPU ABORT operation. Enable with `--part-size`. (PR #63)
- **Parallel range-read** for composite READ operations and per-phase latency breakdown in MPU metrics. (PR #63)
- **`--save-items` / `--items-file`** — decoupled write-then-read workflows: save item lists from write benchmarks and replay them in independent read passes. (PR #60)
- **`--s3-driver` support in test scripts** — `testread.sh`, `testlocal.sh`, and `testrdma.sh` accept `--s3-driver` for driver selection. (PR #67)
- **`--image` / `--skip-image-pull` in test scripts** — `testread.sh`, `testlocal.sh`, and `testmock.sh` now support Docker image override and pull control via flags or environment variables (`SPT_IMAGE`, `SPT_SKIP_IMAGE_PULL`).
- **Storage Drivers section in README** — root README now documents the available S3 drivers and the `--s3-driver` flag.

### Fixed

- **s3-aws error classification** — `classifyFailure()` now maps HTTP 504 to `FAIL_TIMEOUT` and 507 to `RESP_FAIL_SPACE`, matching the Netty driver's behavior. (PR #69)
- **s3-aws error logging** — exceptions in `invokeNio` are now logged at DEBUG/TRACE level instead of being silently swallowed. `resolveBucketName` errors are also logged. (PR #69)
- **s3-aws recycle fix** — strip `dstPath` prefix from mutated item names during operation recycling to prevent path corruption. (PR #61)
- **s3-aws endpoint resolution** — read port and SSL settings from standard config paths instead of hardcoded defaults. (PR #61)
- **Netty exclusion from s3-aws shadow JAR** — prevents Netty 4.1.x / 4.2.x version conflicts at runtime. (PR #61)
- **NioStorageDriverBase semaphore permit leak** — fix permit leak that could stall the driver under sustained load. (PR #65)
- **JVM performance args** — add tuned JVM settings to the bundled `run.sh` launch command. (PR #64)
- **items.csv path** — use engine `home_dir` via ThreadContext for correct artifact placement. (PR #62)
- **DataItemInputStream mark/reset** — save and restore `doneSize` counter so the stream can be re-read after reset, required by the upgraded AWS SDK's retry mechanism. (PR #71)
- **LoadStepClient test regression** — fix 10-minute test hang caused by remote node retries. (PR #57)
- **Docker publish CI gate** — verify all CI checks pass before publishing images. (PR #55)
- **README quickstart** — fix download instructions for pre-built binaries. (PR #56)

### Changed

- **AWS SDK upgraded from 2.21.29 to 2.42.28** — ~2.4 years of improvements; s3-aws driver updated to use `DataItemInputStream` (supports mark/reset) and `RequestBody.fromFile()` for compatibility. (PR #71)
- **Dependency updates** — Scala 2.13.18, Jackson 2.21.2, Guava 33.5.0-jre, Mockito 5.23.0, commons-codec 1.21.0, commons-lang 3.20.0, fastutil 8.5.18, and others. AWS SDK dependencies centralized in `libs.versions.toml`. Added `com.github.ben-manes.versions` Gradle plugin for dependency management. (PR #68)
- **JitPack removed** — akurilov JARs vendored locally, eliminating the JitPack repository dependency. (PR #58)
- **Gradle Actions** — bumped `gradle/actions` from 5 to 6. (PR #59)

## [5.5.0] - 2026-02-21

public release with CLI/TUI, engine orchestration, write/read/list/mock workloads, S3-RDMA acceleration, S3 Tables benchmarking, distributed multi-node runs, and headless CI mode.
