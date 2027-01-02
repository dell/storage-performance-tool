# Linear step distribution

`LinearPlan::new` takes a resolved step configuration on the Entry Node.
Call `Config::for_step()` once on the Entry Node and apply the step overlays
and a shared step ID before planning. Multiple participants require a
nonblank ID. The planner validates the split and keeps a reference to
the original configuration.
Use `participants()` for the ordered identities and `slice(index)` to
materialize one private configuration at a time. Keep credentials out of
diagnostics by using `Config::redacted()`.

The Entry Node participates first and disables its local periodic output.
Every participant keeps the original concurrency, time limit and run ID.
Worker addresses include a port. Hostnames are compared in lowercase.
The planner accepts IPv4 addresses and hostnames with an optional
port, bare IPv6 addresses and the CLI's comma-separated Host Overrides. Use lowercase `entry`
for the Entry Node and an explicit port for a worker named `entry`.
A scenario can clear inherited `load.step.node.addrs` or
`storage.net.interfaces` with `null`. The planner resolves overrides
before dropping the node list and override map. Storage endpoints stay
together unless slicing is enabled. In that case the greatest common
divisor of the endpoint and participant counts sets the number of groups.

For example, 10 operations across three participants give 4, 4 and 2.
Four operations give 2, 1 and 1 because a zero count would disable the
limit. If a load has one operation for each object of a list, 10 operations
give 4, 3 and 3, as its rows do, so that no object is left out. A later load
of a pipeline gets its shares from those of the loads before it
(`LinearPlan::after`): with an equal count they are the same, and otherwise no
participant gets an operation that it has no object for while another one has
too many. This is about the counts of those loads. Nobody knows at that time
whether one of them will end before its count. Ordinary counts below the participant count fail. Metadata steps
requiring exact output use a balanced split and may use a shorter prefix
of participants. The planner supports these settings independently of
the driver's ability to run the workload.

The planner uses integer arithmetic for counts, including values above
2^53. It refuses ambiguous worker identities, a zero or overflowing
distributed serial stride, and positive failure or byte limits whose
Java ceiling split would disable the limit on a participant. For example,
a failure limit of four on three participants would yield 2, 2 and 0.
The planner refuses that split. Limits of three and five remain valid.

With the default seed, the planner gives each participant a distinct
nonzero random seed. This also applies when a scenario sets the naming
type to `null`, which the native generator treats as random. Preparing a
slice again keeps its seed.

For RANDOM naming, an explicit literal gives every participant the same
seed. With an explicit expression such as `%{time:nanos()}`, Java evaluates
it at each generator. The native planner evaluates it once per participant
on the Entry Node and stores the results for the lifetime of the plan.
Only resolved numbers go into slices. For generated CREATE steps, the
fleet rejects duplicate random seeds before transferring settings. A
literal, a constant expression or multiple evaluations within one clock
tick can give identical sequences. This is common with millisecond
timestamps. Different seeds do not guarantee unique object names. Omit the seed for independent random sequences. An explicit
`null` seed is rejected for distributed RANDOM naming because each
generator would choose a new number on every restart. SERIAL
naming uses a single resolved base with a participant offset and stride.

## Item inventories

For ordinary CSV input, `LinearPlan::scatter` reads an immutable, open
regular file on the Entry Node. It validates each bounded row and writes
the original bytes to private temporary files in round-robin order. Row
zero belongs to the Entry Node. The index continues across buffer
boundaries. Memory for transfer is bounded by one writer buffer per
participant and one input buffer. Allow temporary storage for a copy of
the inventory. A memory-backed temporary directory uses RAM for the files. An empty file fails except for cleanup DELETE. Count-only
recycling requires at least one row per participant. A finite pass or
timed run can leave a participant idle.

Each transfer has a byte budget, an exact length, a row count and a
SHA-256 digest. A receiver accepts ordered chunks up to 12 KiB and
discards the unfinished file after a gap, duplicate or invalid chunk.
It checks the length and digest at completion. Before admission,
`Inventory::prepare` validates the rows and count from the held file
descriptor. The controller must remove its input filename from the
participant configuration. A received inventory cannot name a host file.

The [native controller](../../README.md#run-a-distributed-step) validates each
slice's driver settings, distributes inventories and applies worker access
controls. The planner grants no file, endpoint or
device access. A step of up to 64 loads has a plan for each of them, all with
the same participants.

Run `cargo test --locked -p spt-cluster` from the Rust workspace. The
[shared Java checks](../../../test-fixtures/native-config/README.md)
exercise the corresponding v5 methods. The in-process test runs three
mock steps independently and checks their item lists and terminal counts.

## Worker session

The internal [session service](proto/session.proto) controls a single
worker lifetime. Run it on the control runtime, separate from the I/O
shards. Only an explicit step handler can accept work.

1. The launcher calls `LaunchKey::send` on a private pipe to the worker.
   Keep the writer open for the entire session. The worker retries
   interrupted reads. Any further data, other read error or EOF stops
   the worker. Never put the key in arguments or logs.
2. `Worker::bind` reads 32 bytes and listens on an ephemeral IPv4 loopback
   port. Return its `Contact` over the trusted launch channel. The
   controller trusts the launch certificate alone. For a preconnected
   tunnel, pass its stream and the original contact to
   `Controller::open_over`. It cannot reconnect or fall back to direct TCP.
3. Start `Worker::serve` and call `Controller::open`. The worker enforces
   TLS 1.3 with HTTP/2 and a per-launch bearer credential on every RPC.
   The client uses rustls defaults with the pinned launch certificate.
   Both ends check protocol version 17 and complete, consistent native
   schema 2 build records. The launcher must check binary SHA-256
   separately. A matching build record alone cannot establish file identity.
4. Send heartbeats well within the lease returned by `Controller::lease`.
   Heartbeats, step commands and cancellation share one sequence
   starting at one, without gaps. After an ambiguous failure, close the
   launch pipe. Only a new launch can start another session.
5. `Controller::cancel` acknowledges the request. Wait for worker exit to
   confirm drain. The session callback must yield, watch its cancellation
   flag and finish cleanup within the supplied drain time. A timed-out
   callback reports an error. The process launcher remains responsible
   for terminating blocking work that ignores cancellation.

A fresh verification session can request one NIC inventory or plan via
`Controller::inspect_nics`. The request shares the authenticated command
sequence. The optional capacity flag requests physical and cgroup
memory, the default budget and the page size. For a successful RDMA
selection it also requests the memory-lock limit and inaccessible
devices. Item and workload data stay on the controller.
The controller checks the 16 KiB frame budget before launch.
The worker gives a dedicated inspection thread four seconds and returns
at most 1 MiB of nic-plan-v1 JSON. An unavailable or oversized report
returns JSON `null` so the controller can still confirm shutdown. Only heartbeat and cancellation remain
available after inspection. Workload sessions cannot switch to inspection.

Key exchange and session opening each have a five-second timeout. The
worker accepts whole-millisecond leases from 100 ms to five minutes and
a drain limit of up to one day. It admits at most 16 connections including
TLS handshakes, eight concurrent HTTP/2 streams per connection, 16 queued
commands and 16 KiB per request. Replies allow another 2 MiB for a
provisional measurement on a step poll. A new connection has one second or half
the lease, whichever is shorter, to finish TLS and present an authenticated
RPC. An idle connection closes after one lease. A successful open, fresh heartbeat or
newly queued step command extends the session. The listener retries transient
errors while established sessions remain active. A persistent listener
failure can appear as an opening timeout. Idle timeouts recover slots
from stalled connections, but a local process continually opening new
connections can still prevent admission. The worker exits without
starting work if the controller cannot open the session in time.

Connection shutdown runs alongside drain
and allows up to 300 ms for pending replies.

### Step admission

`Worker::serve` only handles session liveness. A caller using
`Worker::serve_with_steps` supplies a handler through `Steps::run`.
`Worker::serve_until` also accepts an interrupt future. Keep the step
receiver alive until cancellation. Dropping it stops the session.
The session supervisor checks authentication, sequence and lease
before enqueueing a command. The handler owns one transfer at a time
and runs separately from the watchdogs. Step numbers start at one.

1. `Controller::prepare` sends bounded resolved settings, optionally
   followed by inventory bytes, in chunks of at most 12 KiB. The
   receiver requires contiguous offsets. The settings of each load come
   before its inventories, one load after the other. Sealing starts validation.
   It never starts the engine.
2. Poll each participant until it reports `Prepared`. During slow
   validation, polls and heartbeats continue to renew the lease. A
   rejected preparation requires a fresh session.
3. For S3, the coordinator calls `setup` on the Entry Node after all
   participants prepare. Only this worker can provision the bucket.
   After it succeeds, the others check access without provisioning.
   All participants must report `Prepared` again before the coordinator
   sends `start` to each. Each worker consumes its prepared step once. A
   coordinator that loses a reply must stop the fleet. It cannot assume
   a worker is idle or claim terminal counts for it.
   A delete step with pre-validation has one more phase before that.
   `validate` starts the looks of all participants at once. They have no
   common deadline, as each look has its own limit. If one participant misses
   an object, all get `withhold` instead of `start`, and report without doing
   any work.
4. Poll for completion. To stop a running step while retaining its
   evidence, call `Controller::halt` and keep polling until it finishes.
   Fetch the files and release the step before preparing the next one.
   A phase alone does not establish terminal custody.
   If the script of the controller stops the step, `Controller::enough` with
   `scenario` ends it as at a limit of its own instead, which is no failure.
   Cancellation, pipe loss and expiry stop the whole session. The
   handler waits for preparation or execution to drain. It checks
   cancellation between inventory rows while indexing the received file.
   Handler panics
   end the session, even during cancellation. Dispatch runs outside
   Tokio’s blocking pool so an unresponsive step cannot hold runtime
   shutdown open. After a drain timeout the dedicated process must
   exit with an error. Never reuse it.

### Terminal files

`Controller::fetch` reads a finished step's registered file by
`Artifact` type before release. The client supplies a byte budget. Both
ends use consecutive offsets, an exact length and a final SHA-256 digest.
The client receives a rewound private file only after verification.
Exceeding the budget, failing a local copy or rejecting the digest
closes the command sequence, even after a valid RPC acknowledgement.
An idle slice returns reconciled zero custody with stop reason `Idle`
and an empty item list if requested. It has no engine metrics or logs.
A missing optional file is distinct from an empty file. Treat missing
required files, a failed transfer or an unconfirmed participant as
incomplete evidence. Never retry an interrupted exchange on the session.
The coordinator must check custody and contributor identity before merging
results. No request carries a host output path.

### Live progress

`Fleet::observed` supplies one receiver per participant for the current
step. The worker manager samples at most every 500 ms during execution
and marks its last sample finished after drain. That sample still adds
to counts while other workers run. Its current rate is zero.
Each poll takes the most recent
available sample. Every reply also has the number of corrupt objects that
the worker has found, which `session::corrupt()` adds up for the controller
process. That count survives a lost worker and a full disk, unlike the
evidence files. Neither side queues a history. Losing a session
clears its sample. The controller combines histogram buckets under
the planner's node labels. Missing or invalid samples leave the row
partial. An idle slice has no live sample.

A delete step also answers each poll with up to 8 KiB about its requests and
objects, and with its final numbers after its end. `Observer::details` has the
last ones of each participant. The controller adds them up every 100 ms. Once
the failure budget is used up, an answer cannot be right or a worker of a timed
step has no object left, `Observer::end` sends `enough` to all workers. They end
as at a limit of their own.

Counters and timings can cross a cut at different instants. These
observations never establish terminal custody or produce summary files.

The controller records full observations at the configured average
period. It uses the dispatch clock and the longest elapsed time in each
observation. A private temporary file holds the rows until receipt
validation succeeds. Missing receipts suppress the fleet `metrics.csv`.
If no complete live observation arrived, a verified final row supplies
the sample. A zero period, disabled average persistence or a
preconditioning step suppresses this output. The entry slice still
disables its own periodic file.

### Terminal metrics

An active participant exports a private `Statistics` file after drain.
It contains counts, rates, whole-step timings and the steady window.
A timing distribution carries occupied buckets in increasing order.
The reader uses the engine's fixed histogram layout. A peer cannot
choose the layout or the size of a decompression buffer.

Use [Measurement::read](../spt-metrics/src/native/merge.rs) with the
participant's accepted and failed operation counts. Pass the results
to `FleetRows::aggregate` in plan order, with the Entry Node first.
It checks the run, step and operation. The controller derives each
worker's mean rates from its counts and elapsed time and applies the
configured steady thresholds to each worker before combining windows. Supply `Idle` only for a verified
empty participant and `Missing` for a lost or unusable result.

The aggregate sums counts and rates and computes percentiles from the
combined histogram. The steady result uses the shortest window, latest
start, least turnovers and worst status across contributors.
`nodes_present` lists the planned nodes. `contributors_present` lists
only the slots with evidence. A missing contributor sets `partial`,
removes the terminal assertion and prevents publication of complete
CSV and XML summaries. An entirely missing fleet has no metrics row.

### Fleet coordination

Wrap each authenticated session in a [Member](src/fleet.rs) immediately
after launch. It sends heartbeats at one third of the lease while idle.
The controller runs the members in plan order, with separate step numbers
for each session. A shorter prefix can run an exact-count step while
the remaining sessions stay alive.

`Fleet::run` waits for every preparation vote, then polls all participants
again and checks idle members before sending any start. A rejected vote,
timeout or cancellation stops new preparation commands. The coordinator
allows each pending request to finish within its RPC timeout, then closes
every session. Failure to confirm shutdown is an error.

One fleet runs one step at a time. For a step that starts while others run, the
controller takes a fleet of the same hosts that has become idle, or launches
another one. `StepInput::taken` tells its workers how many
threads the others have, so that theirs go to the next processors.

The aggregate start timestamp is captured after the final vote, just
before the concurrent Start commands. Inventory transfer and bucket
checks are outside the reported execution interval. Losing a participant after the final
vote can still leave other engines running. On loss or operator stop,
the controller requests cooperative step drain on each running peer.
The controller waits for the larger of 35 seconds and
`load.op.wait.limit` plus ten seconds before declaring a drain timeout.
This covers engine shutdown, cleanup and a final poll.
An error in a contributor slot means its evidence is unavailable.
A failed step can still return verified files. The caller checks the
terminal counts before combining files or starting the next phase.

Ordinary preparation and evidence retrieval each allow 30 minutes.
For a NIC Set, pass the absolute deadline to `Fleet::observed_until`
so inventory distribution consumes the same preparation budget. Check
the deadline before each transfer command, throughout setup and at the
final vote. An expired step cannot release a late vote. An idle selected
worker resolves and probes all its paths, and returns a zero-attempt CSV.
The session protocol has a typed `NicPaths` artifact with a context for each load of the worker.
The controller checks identities, endpoints, counts, bytes and completeness,
then writes each admitted worker's ordinal into its own path file. Per worker,
the item list, periodic samples, corrupt objects and the files about deletes and
uploads each allow 64 GiB. Statistics use
at most 2 MiB per load. Other files each
allow 16 MiB. Provide temporary storage on both ends for the active step.
Call `Fleet::close` even after errors to confirm shutdown of surviving
workers. Set the cancellation flag and await the run to preserve evidence.
Dropping an in-flight run abandons its sessions. Keep blocking disk work
off the control runtime so idle workers continue to receive heartbeats.

### Collecting a distributed step

The controller's [distributed step](../spt-bin/src/scenario/distributed.rs)
validates all slices before opening the input. It strips the script and
inventory paths from the private settings and reserves a fresh output
file. The step directory records the authenticated engine build.

Collection checks each active slot's engine, run, step and operation
against the plan. The lifecycle row, custody counts, terminal metrics,
histograms and successful item count must agree. A planned empty slice
needs an explicit idle receipt with zero counts. The controller writes
per-node evidence using the slot number and appends verified item lists
in participant order. After an interrupted step, check the custody file
for unresolved operations before using the list for cleanup.

Operations can stay unresolved in a step that has succeeded: a stop cuts off
[objects in parts](../../README.md#store-and-read-objects-in-parts). Each slot then
has to say how many it has `cut` and that it knows the outcome of all others. The
controller merges the logs of uploads, which may be missing if a slot has started
none.

If any slot is missing or invalid, the step fails. Verified peers retain
their evidence and successful item rows. The controller withholds the
combined custody and lifecycle files and the legacy totals. An early
setup failure can still leave a per-node error log.

Normal builds consume [checked-in Rust bindings](src/session/wire.rs)
and work offline with cached dependencies. After editing the protocol,
run [proto/generate.sh](proto/generate.sh) from this directory with
`protoc`, Cargo and rustfmt installed. Review and commit the regenerated
file. Run `cargo test --locked -p spt-cluster` to exercise real loopback
TLS and gRPC without a separate daemon.
