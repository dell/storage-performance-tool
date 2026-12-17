use super::{Rates, Snapshot, Steady, StepMetrics, meter::Timing};
use serde_json::{Value, json};
use spt_core::format_spt_iso8601_utc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn timing(t: &Timing) -> Value {
    json!({
        "count": t.hist.len(), "mean_us": t.mean, "min_us": t.min,
        "p50_us": t.percentile(0.5), "p90_us": t.percentile(0.9),
        "p99_us": t.percentile(0.99), "p999_us": t.percentile(0.999),
        "max_us": t.max, "overflow_count": t.overflow,
    })
}

fn add_metrics(row: &mut Value, stats: &Snapshot, terminal: bool) {
    let counts = stats.sample.counts;
    let rate = if terminal {
        Rates::default()
    } else {
        stats.last
    };
    row["operations"] = json!({
        "success_count": counts.success, "failed_count": counts.failed, "corrupt_count": counts.corrupt,
        "success_rate_last": rate.success, "failed_rate_last": rate.failed,
    });
    row["bandwidth"] = json!({"bytes_total": counts.bytes, "bytes_rate_last": rate.bytes});
    let t = &stats.timings;
    row["timing"] = json!({
        "duration_mean_us": t.duration.mean, "latency_mean_us": t.latency.mean,
        "duration": timing(&t.duration), "latency": timing(&t.latency),
        "ttfb": (!t.ttfb.hist.is_empty()).then(|| timing(&t.ttfb)),
    });
    row["concurrency"] = json!({"current": stats.flight, "mean": stats.mean_flight});
}

fn seconds(duration: Duration) -> f64 {
    duration.as_millis() as f64 / 1_000.
}

fn steady_json(steady: &Steady) -> Value {
    let mut row = json!({
        "status": steady.status.as_str(), "cause": steady.cause,
        "start_seconds": steady.start.map(seconds),
        "duration_seconds": steady.stats.as_ref().map_or(0., |s| s.sample.time.as_secs_f64()),
        "turnovers": steady.turnovers, "trend_percent": steady.trend, "cv": steady.cv,
        "start_cut_acquisition_ns": steady.start_cost.map(|d| d.as_nanos() as u64),
        "end_cut_acquisition_ns": steady.end_cost.as_nanos() as u64,
    });
    if let Some(stats) = &steady.stats {
        add_metrics(&mut row, stats, false);
        row["operations"]["success_rate_mean"] = json!(stats.mean.success);
        row["bandwidth"]["bytes_rate_mean"] = json!(stats.mean.bytes);
    }
    row
}

/// Schema 5 idle node row for the period before the first step.
pub fn idle_json(node_id: &str) -> Value {
    let metrics =
        StepMetrics::new(&Value::Null, "", spt_core::OpType::Noop, 0, 1).expect("default settings");
    let mut row = metrics.with_node_id(node_id).json();
    row["role"] = json!("worker");
    row["op_type"] = json!("none");
    row["run_id"] = json!("");
    row["test_state"] = json!(0);
    row["elapsed_time_seconds"] = json!(0.0);
    row["unbounded"] = json!(false);
    row["overall_unbounded"] = json!(false);
    row.as_object_mut()
        .unwrap()
        .remove("delete_detail_expected");
    row
}

impl StepMetrics {
    /// One node row. The HTTP responder wraps rows in an array.
    pub fn json(&self) -> Value {
        let (stats, steady, terminal) = self.snapshot();
        let s = &self.settings;
        let elapsed = seconds(stats.sample.time);
        let done = stats.sample.counts.done();
        let (limit, fraction) = if s.count_limit > 0 {
            (
                json!({"type": "op_count", "op_count": s.count_limit}),
                done as f64 / s.count_limit as f64,
            )
        } else if s.time_limit > 0 {
            (
                json!({"type": "time", "time_sec": s.time_limit}),
                elapsed / s.time_limit as f64,
            )
        } else {
            (json!({"type": "none"}), 0.)
        };
        let pct = (fraction.min(1.) * 100.).round() as u8;
        let unbounded = s.count_limit == 0 && s.time_limit == 0;
        let completed = terminal
            || (!unbounded
                && stats.flight == 0
                && done > 0
                && done >= s.count_limit
                && stats.sample.time.as_secs() >= s.time_limit);
        let now = SystemTime::now();
        let timestamp = if terminal {
            self.wall_time(stats.sample.time)
        } else {
            now
        };
        let mut row = json!({
            "metrics_schema": 5, "scope": "node", "role": "entry",
            "node_id": self.node_id, "run_id": s.run_id, "step_id": self.step_id,
            "op_type": self.op_type.as_str(),
            "sample_ts": format!("{}Z", format_spt_iso8601_utc(now).replace(',', ".")),
            "timestamp": timestamp.duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64,
            "elapsed_time_seconds": elapsed, "test_state": if completed { 2 } else { 1 },
            "completion_percent": pct, "overall_completion_percent": pct, "limit": limit,
            "unbounded": unbounded, "overall_unbounded": unbounded, "delete_detail_expected": false,
        });
        if !s.cluster_id.trim().is_empty() {
            row["cluster_id"] = json!(s.cluster_id);
        }
        add_metrics(&mut row, &stats, terminal);
        if let Some(steady) = steady {
            row["steady"] = steady_json(&steady);
        }
        if terminal {
            row["terminal"] = json!(true);
        }
        row
    }

    /// One aggregate row for a fleet with this node as its sole contributor.
    pub fn fleet_json(&self) -> Value {
        let mut row = self.json();
        row["scope"] = json!("fleet");
        row["role"] = json!("aggregate");
        row["nodes_count"] = json!(1);
        row["nodes_present"] = json!([self.node_id]);
        row["contributors_present"] = json!([self.node_id]);
        row["partial"] = json!(false);
        row
    }
}
