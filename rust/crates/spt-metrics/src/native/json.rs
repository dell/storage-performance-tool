use super::{Rates, Rows, Snapshot, Steady, StepMetrics, meter::Timing};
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

fn percent(fraction: f64) -> u8 {
    (fraction.min(1.) * 100.).round() as u8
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

impl Rows<'_> {
    /// One node row, or an array with each row of a step that has several.
    /// The HTTP responder wraps a single row in an array.
    pub fn json(&self) -> Value {
        let now = self.first().started.elapsed();
        self.render(|metrics| {
            let (stats, steady, terminal) = metrics.snapshot(now);
            Some(metrics.render(&stats, steady.as_deref(), terminal))
        })
        .expect("every operation has a row")
    }

    /// What `render` makes of each row. Together they show the progress of
    /// the step.
    pub(super) fn render(
        &self,
        mut render: impl FnMut(&StepMetrics) -> Option<Value>,
    ) -> Option<Value> {
        if let [one] = self.all[..]
            && !self.apart
        {
            return render(one);
        }
        let mut rows = self
            .all
            .iter()
            .map(|metrics| render(metrics))
            .collect::<Option<Vec<_>>>()?;
        let done = rows
            .iter()
            .flat_map(|row| {
                let counts = &row["operations"];
                [&counts["success_count"], &counts["failed_count"]]
            })
            .filter_map(Value::as_u64)
            .sum::<u64>();
        if !self.apart {
            // The operations of a mixed step share one limit.
            let limit = self.first().settings.count_limit;
            if limit > 0 {
                let overall = percent(done as f64 / limit as f64);
                for row in &mut rows {
                    row["overall_completion_percent"] = json!(overall);
                }
            }
            return Some(Value::Array(rows));
        }
        // As in v5: the counts are only the progress of the step if every
        // load has one. Otherwise its time is.
        let settings = self.all.iter().map(|metrics| &metrics.settings);
        let taking_part = settings.zip(&rows).filter(|(load, _)| !load.left_out);
        let mut open = taking_part.clone().map(|(_, row)| row["unbounded"] == true);
        let unbounded = open
            .next()
            .is_some_and(|first| first && open.all(|open| open));
        let overall = if taking_part.clone().all(|(load, _)| load.count_limit > 0) {
            let limits = taking_part.map(|(load, _)| load.count_limit as f64);
            done as f64 / limits.sum::<f64>().max(1.)
        } else {
            let limited = taking_part.filter(|(load, _)| load.time_limit > 0);
            let passed = limited.map(|(load, row)| {
                row["elapsed_time_seconds"].as_f64().unwrap_or_default() / load.time_limit as f64
            });
            passed.fold(0., f64::max)
        };
        for row in &mut rows {
            row["overall_completion_percent"] = json!(percent(overall));
            row["overall_unbounded"] = json!(unbounded);
        }
        Some(Value::Array(rows))
    }
}

impl StepMetrics {
    /// Like [Rows::json] for a step on its own.
    pub fn json(&self) -> Value {
        self.together().json()
    }

    pub(super) fn render(
        &self,
        stats: &Snapshot,
        steady: Option<&Steady>,
        terminal: bool,
    ) -> Value {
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
        let pct = percent(fraction);
        let unbounded = s.count_limit == 0 && s.time_limit == 0;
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
            "elapsed_time_seconds": elapsed, "test_state": if terminal { 2 } else { 1 },
            "completion_percent": pct, "overall_completion_percent": pct, "limit": limit,
            "unbounded": unbounded, "overall_unbounded": unbounded, "delete_detail_expected": false,
        });
        if !s.cluster_id.trim().is_empty() {
            row["cluster_id"] = json!(s.cluster_id);
        }
        add_metrics(&mut row, stats, terminal);
        if let Some(steady) = steady {
            row["steady"] = steady_json(steady);
        }
        if terminal {
            row["terminal"] = json!(true);
        }
        row
    }

    /// The aggregate rows for a fleet with this node as its sole contributor.
    pub fn fleet_json(&self) -> Value {
        let nodes = [self.node_id.clone()];
        super::merge::coverage(self.json(), &nodes, &nodes)
    }
}
