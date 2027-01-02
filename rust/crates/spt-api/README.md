# Native REST API

Run the listener on a Tokio control-plane runtime with I/O and timers enabled.
The application supplies the engine, build record, merged schema, **already
redacted** startup configuration and a dedicated log root. Use `<home>/log`
as the root when files live at `<home>/log/<step_id>/<filename>`.

```rust,no_run
use serde_json::json;
use spt_api::{ApiConfig, Server};
use spt_build_info::EngineBuildInfo;
use std::sync::atomic::Ordering;

# async fn example() -> std::io::Result<()> {
let mut cfg = ApiConfig::new(
    EngineBuildInfo::current(vec![]), json!({}), json!({}), "log"
);
cfg.bind.set_port(0); // Ask the OS for a free port.
let server = Server::bind(cfg, |request, cancelled, publish| {
    if !cancelled.load(Ordering::Acquire) {
        // Replace this example with the engine and its periodic snapshots.
        publish(json!({"step_id":"sample", "op_type":"READ", "count_succ":1}));
    }
    Ok(())
}).await?;
let address = server.local_addr()?;
server.serve(async { let _ = tokio::signal::ctrl_c().await; }).await
# }
```

`Server::bind` accepts a synchronous
`Fn(RunRequest, Arc<AtomicBool>, Publisher) -> Result<(), String> + Send + Sync + 'static`.
Each accepted invocation runs on Tokio's blocking pool. Apply
`request.config` (JSON object) and then `request.args` (vector of engine flags)
over fresh defaults. Project `request.run_id` (i64) and the immutable build version.
Use `request.scenario` (optional UTF-8 JavaScript) or the engine default.
The engine validates settings and scripts, handles cancellation, joins its
threads, flushes files and returns. The server discards the error string and
reports a generic failure. Avoid logging input and never panic on bad input.

`Publisher` is an `Arc<dyn Fn(serde_json::Value) + Send + Sync>`. Send a public
metrics object or an array containing the entire current snapshot, including
any terminal rows to retain. The server adds identity metadata and accepts
Java metrics blocks or the native fields `step_id`, `op_type`, `count_succ`,
`count_fail`, `bytes`, `elapsed_s` and `concurrency_curr`. Each update replaces
the previous snapshot. Updates from old workers are ignored.

Publish a fleet sample with `scope` set to `"fleet"` alongside the entry sample in
the same array. The server keeps them separate and labels the combined
sample with the `aggregate` role. The two fleet URLs read the same snapshot.
A partial row cannot be terminal. Ending a run without verified results
marks the last fleet observation partial. Starting a run clears both views.

For a locally managed engine, use
`let (server, publish) = Server::bind_metrics(cfg, run_id).await?;` and pass a
shutdown future to `server.serve(...)`. This mode omits `/run` and `/shutdown`.
The caller owns cancellation and cleanup, and makes `cfg.log_root` when the run
has files. The last published row supplies the step ID. `/status` says RUNNING
for as long as the server exists, as only the caller knows whether another step
follows.

## Access and shutdown

The default is `127.0.0.1:9999`. Set `cfg.bind` to a socket address.
For any non-loopback bind supply `cfg.bearer_token = Some(token)` with a
fresh high-entropy session token. A configured token requires a single
`Authorization: Bearer <token>` on **every** route, including probes.
Missing, empty or malformed required credentials prevent startup. Use an
encrypted transport such as an SSH tunnel for remote access. This listener
speaks HTTP/1.1 without TLS. Unauthenticated loopback accepts local Host
values and rejects requests with an Origin header. Trust all local users
when enabling this mode. Submitted scripts can run with the engine's privileges.

Await `serve` through completion. Its shutdown future or `POST /shutdown`
closes admission, signals cancellation, drains HTTP connections for up to
two seconds and waits for the active worker to return. A worker that ignores
cancellation can block shutdown. There are at most 64 simultaneous HTTP
connections, each with a 60-second lifetime. For HTTP-only shutdown pass
`std::future::pending()`.

## HTTP contract

| Method and path | Result |
| --- | --- |
| `POST /run` | Up to 2 MiB. Returns 202 and a decimal `ETag` or 409 while busy, including cleanup. Malformed input gives 400, unsupported media 415 and oversized input 413. |
| `HEAD /run` | 200 and the active `ETag`, or 204 if idle. |
| `GET /run` | With `If-Match: <decimal run ID>`, 200 for a match and 204 otherwise. |
| `DELETE /run` | With the same header, 200 requests cancellation, 404 means a different run and 204 means idle. Missing or malformed IDs give 400 for GET and DELETE. |
| `GET /status` | JSON `state`, `since`, and when available `run_id`, `step_id`, `category` and `message`. States are IDLE, RUNNING, COMPLETED, STOPPED and FAILED. |
| `GET /version` | The supplied EngineBuildInfo JSON. |
| `GET /health`, `GET /ready` | Node identity and probe state. Readiness returns 503 during shutdown. |
| `GET /config`, `GET /config/schema` | Startup values or schema as YAML. Request JSON with `Accept: application/json` or `text/json`. |
| `GET /metrics`, `GET /metrics/json?verbose=1` | Prometheus text for core counters and gauges, or a JSON array of node rows. If a step has the same operation twice, `load` in the text has the position of the repeated load. Verbose diagnostics are optional. |
| `GET /metrics/fleet/json`, `GET /metrics/cluster/json` | The same JSON array of aggregate rows. Both return 404 when no fleet sample is available. |
| `GET /logs/`, `GET /logs/<step>/index.json` | Registry of logger names to filenames, or available files with href, size, modification date and content type. |
| `GET /logs/<step>/<logger-or-filename>` | Registered regular file. HEAD returns full size. One byte range per request. Pages up to 1 MiB, 206 with Content-Range for partial reads, 416 for invalid ranges. Missing or unsafe files give 404. |
| `POST /shutdown` | 202 with `{"accepted":true}`. |

The step index also lists worker files such as `custody.node-001.json`.
The number is the zero-based slot in the admitted fleet, padded to at
least three digits. Use these files to inspect survivors when a failed
step has no aggregate custody record. Only registered worker artifacts
are available. The server skips symbolic links and multiply linked files.

The Java submission format is multipart/form-data with optional `scenario`
and `defaults` parts. Defaults accept JSON or YAML mappings. Use JSON for
documents containing both `&` and `*` as YAML alias expansion is disabled.
An empty POST without a media type selects engine defaults.
Raw JavaScript uses `application/javascript` or `text/javascript`.
For `application/json` use this envelope, with all fields optional.

```json
{"scenario":"Load().run()","args":["--run-id=42"],"config":{"load":{"step":{"id":"sample"}}}}
```

`js` and `defaults` are aliases for `scenario` and `config`. A positive
`--run-id=` overrides `config.run.id`. Zero or absence generates an ID.

Log access is read-only. Use a trusted, dedicated root. Files are served
byte for byte, so the engine must redact artifacts before writing them.
Do not place unredacted scripts, credentials or private logs in registered
files. The API never saves the submitted payload itself.
