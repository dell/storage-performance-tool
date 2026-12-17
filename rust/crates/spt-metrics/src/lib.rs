//! Sharded HdrHistogram metrics, 10 ms observation sweep (ADR 0007 Steady-State Cuts),
//! SPT-compatible CSV emitters (`metrics.csv`, `metrics.total.csv`, `metrics.steady.total.csv`),
//! and lightweight HTTP `/metrics/json` + `/status` + `/version` endpoint for 2 Hz polling.

pub mod native;

use axum::{Json, Router, extract::State, routing::get};
use hdrhistogram::Histogram;
use serde::Serialize;
use spt_build_info::EngineBuildInfo;
use spt_core::{OpType, SteadyWindowStatus, format_spt_iso8601_utc};
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

pub const HIST_MIN_US: u64 = 1;
pub const HIST_MAX_US: u64 = 3_600_000_000;
pub const HIST_SIGFIG: u8 = 2;

pub const METRICS_CSV_HEADER: &str = "DateTimeISO8601,OpType,Concurrency,NodeCount,ConcurrencyCurr,ConcurrencyMean,CountSucc,CountFail,Size,StepDuration[s],DurationSum[s],TPAvg[op/s],TPLast[op/s],BWAvg[MiB/s],BWLast[MiB/s],DurationAvg[us],DurationMin[us],DurationLoQ[us],DurationMed[us],DurationHiQ[us],DurationMax[us],LatencyAvg[us],LatencyMin[us],LatencyLoQ[us],LatencyMed[us],LatencyHiQ[us],LatencyMax[us]";

/// Per-shard timing and counter state updated on the hot path with minimal contention.
pub struct ShardMetrics {
    pub succ: AtomicU64,
    pub fail: AtomicU64,
    pub bytes: AtomicU64,
    pub in_flight: AtomicU64,
    pub duration_sum_us: AtomicU64,
    histograms: Mutex<ShardHistograms>,
}

struct ShardHistograms {
    duration: Histogram<u64>,
    latency: Histogram<u64>,
    ttfb: Histogram<u64>,
}

impl ShardMetrics {
    pub fn new() -> Self {
        Self {
            succ: AtomicU64::new(0),
            fail: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            in_flight: AtomicU64::new(0),
            duration_sum_us: AtomicU64::new(0),
            histograms: Mutex::new(ShardHistograms {
                duration: Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG)
                    .expect("valid hdr bounds"),
                latency: Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG)
                    .expect("valid hdr bounds"),
                ttfb: Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG)
                    .expect("valid hdr bounds"),
            }),
        }
    }

    #[inline]
    pub fn inc_in_flight(&self) {
        self.in_flight.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn dec_in_flight(&self) {
        self.in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    /// Records a completed operation; keeps hot-path counter increments lock-free and
    /// acquires only the uncontended per-shard histogram lock (read off-hot-path at 1 Hz).
    #[inline]
    pub fn record_success(&self, bytes: u64, duration_us: u64, latency_us: u64, ttfb_us: u64) {
        self.succ.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.duration_sum_us
            .fetch_add(duration_us, Ordering::Relaxed);
        if let Ok(mut h) = self.histograms.lock() {
            let _ = h
                .duration
                .record(duration_us.clamp(HIST_MIN_US, HIST_MAX_US));
            let _ = h.latency.record(latency_us.clamp(HIST_MIN_US, HIST_MAX_US));
            let _ = h.ttfb.record(ttfb_us.clamp(HIST_MIN_US, HIST_MAX_US));
        }
    }

    #[inline]
    pub fn record_failure(&self) {
        self.fail.fetch_add(1, Ordering::Relaxed);
    }

    pub fn merge_histograms_into(
        &self,
        dur: &mut Histogram<u64>,
        lat: &mut Histogram<u64>,
        ttfb: &mut Histogram<u64>,
    ) {
        if let Ok(h) = self.histograms.lock() {
            let _ = dur.add(&h.duration);
            let _ = lat.add(&h.latency);
            let _ = ttfb.add(&h.ttfb);
        }
    }
}

impl Default for ShardMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Aggregated snapshot across all shards at an observation instant.
#[derive(Clone)]
pub struct MetricsSnapshot {
    pub elapsed_s: f64,
    pub succ: u64,
    pub fail: u64,
    pub bytes: u64,
    pub in_flight: u64,
    pub duration_sum_us: u64,
    pub duration: Histogram<u64>,
    pub latency: Histogram<u64>,
    pub ttfb: Histogram<u64>,
}

/// Event-driven Steady-State Window tracker (ADR 0007).
pub struct SteadyStateTracker {
    warmup_turnovers: f64,
    min_turnovers: f64,
    min_duration_s: f64,
    start_cut: Option<MetricsSnapshot>,
    end_cut: Option<MetricsSnapshot>,
}

impl SteadyStateTracker {
    pub fn new(warmup_turnovers: f64, min_turnovers: f64, min_duration_s: f64) -> Self {
        Self {
            warmup_turnovers,
            min_turnovers,
            min_duration_s,
            start_cut: None,
            end_cut: None,
        }
    }

    /// 10 ms observation check (ADR 0007 start rule: `succ + fail >= max(1, w * in_flight)`).
    pub fn observe(
        &mut self,
        succ: u64,
        fail: u64,
        in_flight: u64,
        snap_fn: impl FnOnce() -> MetricsSnapshot,
    ) {
        if self.start_cut.is_some() || self.end_cut.is_some() {
            return;
        }
        let completed = succ + fail;
        let threshold = (self.warmup_turnovers * in_flight as f64).max(1.0);
        if completed >= 1 && (completed as f64) >= threshold {
            self.start_cut = Some(snap_fn());
        }
    }

    /// Event-driven end cut taken before admission closes.
    pub fn close_window(&mut self, snap: MetricsSnapshot) {
        if self.end_cut.is_none() {
            self.end_cut = Some(snap);
        }
    }

    pub fn summary(&self, mean_in_flight: f64) -> (SteadyWindowStatus, f64, u64, u64, u64) {
        let (Some(start), Some(end)) = (&self.start_cut, &self.end_cut) else {
            return (SteadyWindowStatus::NotReached, 0.0, 0, 0, 0);
        };
        let dur_s = (end.elapsed_s - start.elapsed_s).max(0.0);
        let d_succ = end.succ.saturating_sub(start.succ);
        let d_fail = end.fail.saturating_sub(start.fail);
        let d_bytes = end.bytes.saturating_sub(start.bytes);
        let turnovers = if mean_in_flight > 0.0 {
            (d_succ + d_fail) as f64 / mean_in_flight
        } else {
            0.0
        };
        let status = if dur_s >= self.min_duration_s && turnovers >= self.min_turnovers {
            SteadyWindowStatus::Valid
        } else {
            SteadyWindowStatus::Short
        };
        (status, dur_s, d_succ, d_fail, d_bytes)
    }
}

/// Shared metrics registry polled by the 10 ms sweeper and the 2 Hz HTTP status/metrics API.
pub struct StepMetricsRegistry {
    pub step_id: String,
    pub op_type: OpType,
    pub concurrency_limit: usize,
    pub started_at: Instant,
    pub shards: Vec<Arc<ShardMetrics>>,
    pub build_info: EngineBuildInfo,
    pub running: AtomicBool,
    pub steady: Mutex<SteadyStateTracker>,
    in_flight_samples_sum: AtomicU64,
    in_flight_samples_cnt: AtomicU64,
    last_json: Mutex<NodeMetricsJson>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NodeMetricsJson {
    pub step_id: String,
    pub op_type: String,
    pub state: String,
    pub elapsed_s: f64,
    pub count_succ: u64,
    pub count_fail: u64,
    pub bytes: u64,
    pub concurrency_curr: u64,
    pub tp_avg: f64,
    pub bw_avg_mib_s: f64,
}

impl StepMetricsRegistry {
    pub fn new(
        step_id: String,
        op_type: OpType,
        concurrency_limit: usize,
        shard_count: usize,
        build_info: EngineBuildInfo,
    ) -> Arc<Self> {
        let shards = (0..shard_count.max(1))
            .map(|_| Arc::new(ShardMetrics::new()))
            .collect();
        Arc::new(Self {
            step_id: step_id.clone(),
            op_type,
            concurrency_limit,
            started_at: Instant::now(),
            shards,
            build_info,
            running: AtomicBool::new(true),
            steady: Mutex::new(SteadyStateTracker::new(1.0, 20.0, 20.0)),
            in_flight_samples_sum: AtomicU64::new(0),
            in_flight_samples_cnt: AtomicU64::new(0),
            last_json: Mutex::new(NodeMetricsJson {
                step_id,
                op_type: op_type.as_str().to_string(),
                state: "RUNNING".to_string(),
                elapsed_s: 0.0,
                count_succ: 0,
                count_fail: 0,
                bytes: 0,
                concurrency_curr: 0,
                tp_avg: 0.0,
                bw_avg_mib_s: 0.0,
            }),
        })
    }

    pub fn raw_totals(&self) -> (u64, u64, u64, u64, u64) {
        let mut succ = 0u64;
        let mut fail = 0u64;
        let mut bytes = 0u64;
        let mut in_flight = 0u64;
        let mut dur_sum = 0u64;
        for s in &self.shards {
            succ += s.succ.load(Ordering::Relaxed);
            fail += s.fail.load(Ordering::Relaxed);
            bytes += s.bytes.load(Ordering::Relaxed);
            in_flight += s.in_flight.load(Ordering::Relaxed);
            dur_sum += s.duration_sum_us.load(Ordering::Relaxed);
        }
        (succ, fail, bytes, in_flight, dur_sum)
    }

    pub fn sample_in_flight_gauge(&self) -> u64 {
        let (_, _, _, in_flight, _) = self.raw_totals();
        self.in_flight_samples_sum
            .fetch_add(in_flight, Ordering::Relaxed);
        self.in_flight_samples_cnt.fetch_add(1, Ordering::Relaxed);
        in_flight
    }

    pub fn mean_in_flight(&self) -> f64 {
        let cnt = self.in_flight_samples_cnt.load(Ordering::Relaxed);
        if cnt == 0 {
            return 0.0;
        }
        self.in_flight_samples_sum.load(Ordering::Relaxed) as f64 / cnt as f64
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let (succ, fail, bytes, in_flight, duration_sum_us) = self.raw_totals();
        let mut duration =
            Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG).expect("valid hdr");
        let mut latency =
            Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG).expect("valid hdr");
        let mut ttfb =
            Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG).expect("valid hdr");
        for s in &self.shards {
            s.merge_histograms_into(&mut duration, &mut latency, &mut ttfb);
        }
        MetricsSnapshot {
            elapsed_s: self.started_at.elapsed().as_secs_f64(),
            succ,
            fail,
            bytes,
            in_flight,
            duration_sum_us,
            duration,
            latency,
            ttfb,
        }
    }

    pub fn update_live_json(&self, state: &str) {
        let (succ, fail, bytes, in_flight, _) = self.raw_totals();
        let elapsed = self.started_at.elapsed().as_secs_f64().max(1e-6);
        let tp_avg = succ as f64 / elapsed;
        let bw_avg = (bytes as f64 / (1024.0 * 1024.0)) / elapsed;
        if let Ok(mut j) = self.last_json.lock() {
            j.state = state.to_string();
            j.elapsed_s = elapsed;
            j.count_succ = succ;
            j.count_fail = fail;
            j.bytes = bytes;
            j.concurrency_curr = in_flight;
            j.tp_avg = tp_avg;
            j.bw_avg_mib_s = bw_avg;
        }
    }
}

/// Streaming writer for `metrics.csv`, `metrics.total.csv`, and `metrics.steady.total.csv`.
pub struct CsvMetricsWriter {
    periodic: BufWriter<File>,
    prev_succ: u64,
    prev_bytes: u64,
    prev_elapsed_s: f64,
}

impl CsvMetricsWriter {
    pub fn create(step_dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(step_dir)?;
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(step_dir.join("metrics.csv"))?;
        let mut periodic = BufWriter::new(file);
        writeln!(periodic, "{METRICS_CSV_HEADER}")?;
        periodic.flush()?;
        Ok(Self {
            periodic,
            prev_succ: 0,
            prev_bytes: 0,
            prev_elapsed_s: 0.0,
        })
    }

    pub fn write_periodic_row(
        &mut self,
        reg: &StepMetricsRegistry,
        snap: &MetricsSnapshot,
    ) -> std::io::Result<()> {
        let elapsed = snap.elapsed_s.max(1e-6);
        let dt = (snap.elapsed_s - self.prev_elapsed_s).max(1e-6);
        let d_succ = snap.succ.saturating_sub(self.prev_succ);
        let d_bytes = snap.bytes.saturating_sub(self.prev_bytes);

        let tp_avg = snap.succ as f64 / elapsed;
        let tp_last = d_succ as f64 / dt;
        let bw_avg = (snap.bytes as f64 / 1_048_576.0) / elapsed;
        let bw_last = (d_bytes as f64 / 1_048_576.0) / dt;
        let dur_sum_s = snap.duration_sum_us as f64 / 1_000_000.0;
        let conc_mean = reg.mean_in_flight();

        let (d_mean, d_min, d_q25, d_q50, d_q75, d_max) = hist_summary(&snap.duration);
        let (l_mean, l_min, l_q25, l_q50, l_q75, l_max) = hist_summary(&snap.latency);

        writeln!(
            self.periodic,
            "\"{}\",{},{},1,{},{:.3},{},{},{},{:.6},{:.6},{:.3},{:.3},{:.3},{:.3},{:.3},{},{},{},{},{},{:.3},{},{},{},{},{}",
            format_spt_iso8601_utc(SystemTime::now()),
            reg.op_type.as_str(),
            reg.concurrency_limit,
            snap.in_flight,
            conc_mean,
            snap.succ,
            snap.fail,
            snap.bytes,
            snap.elapsed_s,
            dur_sum_s,
            tp_avg,
            tp_last,
            bw_avg,
            bw_last,
            d_mean,
            d_min,
            d_q25,
            d_q50,
            d_q75,
            d_max,
            l_mean,
            l_min,
            l_q25,
            l_q50,
            l_q75,
            l_max,
        )?;
        self.periodic.flush()?;

        self.prev_succ = snap.succ;
        self.prev_bytes = snap.bytes;
        self.prev_elapsed_s = snap.elapsed_s;
        Ok(())
    }

    pub fn write_terminal_files(
        step_dir: &Path,
        reg: &StepMetricsRegistry,
        final_snap: &MetricsSnapshot,
    ) -> std::io::Result<()> {
        let elapsed = final_snap.elapsed_s.max(1e-6);
        let tp_avg = final_snap.succ as f64 / elapsed;
        let bw_avg = (final_snap.bytes as f64 / 1_048_576.0) / elapsed;
        let dur_sum_s = final_snap.duration_sum_us as f64 / 1_000_000.0;
        let conc_mean = reg.mean_in_flight();

        let (d_mean, d_min, _, d_q50, _, d_max) = hist_summary(&final_snap.duration);
        let d_q95 = final_snap.duration.value_at_quantile(0.95);
        let d_q99 = final_snap.duration.value_at_quantile(0.99);
        let d_q999 = final_snap.duration.value_at_quantile(0.999);
        let (l_mean, l_min, _, l_q50, _, l_max) = hist_summary(&final_snap.latency);
        let l_q95 = final_snap.latency.value_at_quantile(0.95);
        let l_q99 = final_snap.latency.value_at_quantile(0.99);
        let l_q999 = final_snap.latency.value_at_quantile(0.999);
        let (t_mean, t_min, _, t_q50, _, t_max) = hist_summary(&final_snap.ttfb);
        let t_q95 = final_snap.ttfb.value_at_quantile(0.95);
        let t_q99 = final_snap.ttfb.value_at_quantile(0.99);
        let t_q999 = final_snap.ttfb.value_at_quantile(0.999);

        let header = "DateTimeISO8601,OpType,Concurrency,NodeCount,ConcurrencyCurr,ConcurrencyMean,CountSucc,CountFail,CountCorrupt,Size,StepDuration[s],DurationSum[s],TPAvg[op/s],TPLast[op/s],BWAvg[MiB/s],BWLast[MiB/s],DurationAvg[us],DurationMin[us],DurationQ_0.5[us],DurationQ_0.95[us],DurationQ_0.99[us],DurationQ_0.999[us],DurationMax[us],LatencyAvg[us],LatencyMin[us],LatencyQ_0.5[us],LatencyQ_0.95[us],LatencyQ_0.99[us],LatencyQ_0.999[us],LatencyMax[us],TtfbAvg[us],TtfbMin[us],TtfbQ_0.5[us],TtfbQ_0.95[us],TtfbQ_0.99[us],TtfbQ_0.999[us],TtfbMax[us]";
        let ts = format_spt_iso8601_utc(SystemTime::now());
        let row = format!(
            "\"{ts}\",{},{},1,{},{:.3},{},{},0,{},{:.6},{:.6},{:.3},{:.3},{:.3},{:.3},{:.3},{},{},{},{},{},{},{:.3},{},{},{},{},{},{},{:.3},{},{},{},{},{},{}",
            reg.op_type.as_str(),
            reg.concurrency_limit,
            final_snap.in_flight,
            conc_mean,
            final_snap.succ,
            final_snap.fail,
            final_snap.bytes,
            final_snap.elapsed_s,
            dur_sum_s,
            tp_avg,
            tp_avg,
            bw_avg,
            bw_avg,
            d_mean,
            d_min,
            d_q50,
            d_q95,
            d_q99,
            d_q999,
            d_max,
            l_mean,
            l_min,
            l_q50,
            l_q95,
            l_q99,
            l_q999,
            l_max,
            t_mean,
            t_min,
            t_q50,
            t_q95,
            t_q99,
            t_q999,
            t_max,
        );
        std::fs::write(
            step_dir.join("metrics.total.csv"),
            format!("{header}\n{row}\n"),
        )?;

        let (status, s_dur, s_succ, s_fail, s_bytes) =
            reg.steady.lock().expect("steady lock").summary(conc_mean);
        let s_tp = if s_dur > 0.0 {
            s_succ as f64 / s_dur
        } else {
            0.0
        };
        let s_bw = if s_dur > 0.0 {
            (s_bytes as f64 / 1_048_576.0) / s_dur
        } else {
            0.0
        };
        let steady_csv = format!(
            "DateTimeISO8601,OpType,SteadyStatus,SteadyDuration[s],CountSucc,CountFail,Size,TPSteady[op/s],BWSteady[MiB/s]\n\"{ts}\",{},{},{:.6},{},{},{},{:.3},{:.3}\n",
            reg.op_type.as_str(),
            status.as_str(),
            s_dur,
            s_succ,
            s_fail,
            s_bytes,
            s_tp,
            s_bw
        );
        std::fs::write(step_dir.join("metrics.steady.total.csv"), steady_csv)?;
        Ok(())
    }
}

fn hist_summary(h: &Histogram<u64>) -> (f64, u64, u64, u64, u64, u64) {
    if h.is_empty() {
        return (0.0, 0, 0, 0, 0, 0);
    }
    (
        h.mean(),
        h.min(),
        h.value_at_quantile(0.25),
        h.value_at_quantile(0.50),
        h.value_at_quantile(0.75),
        h.max(),
    )
}

/// Builds the lightweight axum control/metrics HTTP router polled at 2 Hz during measured runs.
pub fn control_router(registry: Arc<StepMetricsRegistry>) -> Router {
    Router::new()
        .route("/metrics/json", get(get_metrics_json))
        .route("/status", get(get_status))
        .route("/version", get(get_version))
        .route("/health", get(get_health))
        .route("/ready", get(get_ready))
        .with_state(registry)
}

async fn get_metrics_json(
    State(reg): State<Arc<StepMetricsRegistry>>,
) -> Json<Vec<NodeMetricsJson>> {
    let snap = reg.last_json.lock().expect("json lock").clone();
    Json(vec![snap])
}

async fn get_status(State(reg): State<Arc<StepMetricsRegistry>>) -> Json<serde_json::Value> {
    let state = if reg.running.load(Ordering::Relaxed) {
        "RUNNING"
    } else {
        "COMPLETED"
    };
    Json(serde_json::json!({
        "state": state,
        "step_id": reg.step_id,
    }))
}

async fn get_version(State(reg): State<Arc<StepMetricsRegistry>>) -> Json<EngineBuildInfo> {
    Json(reg.build_info.clone())
}

async fn get_health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok", "scope": "node"}))
}

async fn get_ready() -> Json<serde_json::Value> {
    Json(serde_json::json!({"ready": true, "status": "ok"}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_exact_27_column_metrics_csv() {
        let dir = std::env::temp_dir().join(format!("spt-metrics-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let reg = StepMetricsRegistry::new(
            "step-1".into(),
            OpType::Create,
            64,
            4,
            EngineBuildInfo::current(vec!["s3".into()]),
        );
        reg.shards[0].record_success(4096, 120, 100, 90);
        let snap = reg.snapshot();
        let mut writer = CsvMetricsWriter::create(&dir).unwrap();
        writer.write_periodic_row(&reg, &snap).unwrap();
        CsvMetricsWriter::write_terminal_files(&dir, &reg, &snap).unwrap();

        let csv = std::fs::read_to_string(dir.join("metrics.csv")).unwrap();
        let lines: Vec<&str> = csv.lines().collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].split(',').count(), 27);
        // Quoted timestamp contains one comma inside quotes, so raw comma count is 27 -> 28 splits.
        assert_eq!(lines[1].split(',').count(), 28);
        assert!(dir.join("metrics.total.csv").exists());
        assert!(dir.join("metrics.steady.total.csv").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
