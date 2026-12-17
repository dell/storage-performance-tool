# Local live metrics

Construct `spt_tui::Display::new(headless: bool, minimal: bool)` once per run.
Share it through `Arc` if needed. Call `display.update(&snapshot)` from the
metrics callback with a single `serde_json::Value` row, including the terminal
sample. After execution call `display.finish(success: bool, output: &Path)`.
Both methods take `&self` and return `()`. The binary handles Ctrl+C.

The display accepts a serialized native `NodeMetricsJson` or one v5
`/metrics/json` row with nested operations, bandwidth, concurrency and timing
fields. It uses cumulative counts, average throughput and binary MiB/s.
Rows missing success or failure counters are skipped. The dashboard retains
at most 120 throughput samples and resets the chart when the step changes.

A terminal shows live stats with a throughput chart unless `--minimal` hides
the chart. Redirected output, `TERM=dumb`, `--headless` and terminal setup
failures use plain text. Native headless mode prints each delivered snapshot
with or without `--verbose`. Supply periodic snapshots, never individual
operations. The display only reports the results path. The engine owns the
result files.
