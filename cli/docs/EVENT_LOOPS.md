# Event Loops

Every engine reports, for each step, the Netty event loops its storage drivers own and what
sized them. The CLI fetches each report with the step's other files, stores them in
`spt_run_params.json` and names the count in the run summary. A run with a
[NIC set](NETWORK_INTERFACES.md#results) shows its NIC-set report's line instead.

## Default

Without `storage.driver.threads`, every Netty-based driver on the default route, such as `s3`,
and `s3-rdma` without a NIC set, owns `max(4, hardware threads / 24)` event loops: 4 up to 119
hardware threads, and 8 at 192. Before 5.17 the divisor was 8, so 192 hardware threads had 24.
`--engine-override storage.driver.threads=N` sets the count. A NIC set sizes its loops per NIC
instead; see [Concurrency and event loops](NETWORK_INTERFACES.md#concurrency-and-event-loops).

### When to set it

The divisor was chosen with 10 KiB GETs over HTTP on a client with 192 hardware threads. The
default is likeliest to limit a run in these cases: large objects, HTTPS (TLS runs on the loops),
and clients under 120 hardware threads, which get 4 loops.

- **Each loop is one thread.** An engine's network work tops out at about one core per loop, so a
  higher `--threads` does not raise that cap.
- **Saturation shows in per-thread CPU.** The count and its source are in `event.loops.json` and
  the summary's `Event loops` line, not how busy the loops are. During the step, run `top -H` on
  the client: `ioWorker#N` (or `ioWorker-<nic>#N` with a NIC set) near 100% each, while the host
  still has idle cores, means the loops are saturated. A host short of CPU shows less.
- **How to choose.** Try values above the default and raise the count while throughput rises. Keep
  the smallest count that carries the load: more loops can cost more client CPU per operation and
  can reduce small-object throughput.
- **Bounds on the default route.** No more loops than `--threads` per engine, and loops × engines
  per host below the hardware threads.
- **Bounds on a NIC set.** The setting is per NIC. Keep it at or below `ceil(--threads / NICs)`
  per NIC, and keep (N × NICs + 2) × engines below the hardware threads; the 2 is the base group of
  control loops. See [Concurrency and event loops](NETWORK_INTERFACES.md#concurrency-and-event-loops).
- **Connections and loops differ.** `--threads` sets the connections per engine, and
  `storage.driver.threads` sets the threads that serve them. For example,
  `--threads 64 --engine-override storage.driver.threads=8` gives about 8 connections per loop.
- **Several engines per host.** Each engine counts all the CPUs it can see, so each one sizes its
  loops from the whole host. A container CPU limit (`--cpus` or cpuset) lowers the count.
- **Non-Netty drivers.** `fs` and `s3-aws` do not use these loops. See the
  [configuration reference](../../engine/core/spt-base/doc/usage/input/configuration/README.md)
  for what the setting does there.
- **Record the override.** Record it with the results, and compare results only at the same loop
  count.

## Report

- **Single engine:** each step writes `<step>.event.loops.json`, with or without a NIC set. See
  the engine's [event-loop report](../../engine/core/spt-base/README.md#event-loop-report) for
  its fields.
- **Distributed steps:** the Entry Node keeps each node's report as
  `<step>.event.loops.node-NNN.json`, numbered as the
  [NIC files](NETWORK_INTERFACES.md#results) are: `node-000` is the Entry Node, followed by the
  workers that started, in `--test-hosts` order.
- **Missing reports:** once a step's index lists one node's report, even one whose download
  failed, a node copy that is absent is recorded as `missing` in `index.json`, such as
  `expected from node-001 (worker-b.example); not listed in index.json`, and Artifact Health
  names every copy that was not fetched. When only the Entry Node's own
  `<step>.event.loops.json` is listed, the copies were never made, and every node copy is
  missing. The run does not fail. Engines that predate the report write none, so a step
  without any report records nothing missing.
- **Steps without metrics totals,** such as a read's seed step, keep the reports they have:
  the single engine's report, or the node copies that arrived.

## Run metadata

`spt_run_params.json` stores the reports under `eventLoopEngines`, per step in node order:

- `node` and `host`: the engine's slice and, when it is known, its host;
- `hardwareThreads`: the engine's hardware threads;
- `eventLoops`: the engine's total over its contexts;
- `contexts`: each driver context that owns event loops, with its `contextIndex`, `route`
  (`default` or `nic_set`), `driverThreads` (the configured `storage.driver.threads`, 0 for
  the default), `source` (`storage.driver.threads` when that setting is above 0, otherwise
  `default`) and `eventLoops`. It is left out when the step's drivers own none.

`eventLoopEnginesError` names each report that could not be read, and why, including one whose
`engine_run_id` is not the run's: a report an earlier run left under the same step id. The run
does not fail.

```json
"eventLoopEngines": {
  "read1": [
    {"node": 0, "host": "client-a.example", "hardwareThreads": 192, "eventLoops": 8,
     "contexts": [{"contextIndex": 0, "route": "default", "driverThreads": 0,
                   "source": "default", "eventLoops": 8}]}
  ]
}
```

## Run summary

A run without a NIC set adds an `Event loops` line to Workload Configuration, after
`Endpoints`:

```text
  • Event loops        8 per engine (default, 192 hardware threads)
```

- `--engine-override storage.driver.threads=12` reads `12 per engine (storage.driver.threads)`.
- Several drivers that agree, such as a `pipeline` or `weighted` step's, read
  `16 per engine (2 drivers × 8, default, 192 hardware threads)`; drivers that differ read
  `20 per engine (2 drivers; see eventLoopEngines in spt_run_params.json)`.
- When engines differ, the line gives each node's value, such as
  `node-000 8 (default, 192 hardware threads); node-001 4 (default, 6 hardware threads)`.
- When an engine changed between steps, it reads
  `vary by step; see eventLoopEngines in spt_run_params.json`.
- When an expected report is missing or could not be read, the line gives each node that
  reported and ends `no readable report from the other engines`, since those engines may
  differ. Artifact Health names a missing report, and Warnings one that could not be read, as
  `Event-loop reports not read: <file>: <reason>`.

A step whose drivers own no event loops, such as a driver that is not Netty-based, adds
nothing to the line. Results from engines that predate the report have no line.
