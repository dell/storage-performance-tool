use super::*;

impl StepMetrics {
    /// The worker manager takes a provisional cut at display cadence.
    /// Concurrent bucket and counter reads can straddle an operation.
    pub fn progress(&self) -> Option<Vec<u8>> {
        let (stats, _, _) = self.snapshot();
        let cut = Record {
            run: self.settings.run_id.clone(),
            step: self.step_id.clone(),
            op: self.op_type,
            total: &*stats,
            steady: (),
        };
        serde_json::to_vec(&cut)
            .ok()
            .filter(|b| b.len() as u64 <= WORKER_STATISTICS_LIMIT)
    }

    fn decode_progress(&self, bytes: &[u8]) -> Option<Snapshot> {
        if bytes.len() as u64 > WORKER_STATISTICS_LIMIT {
            return None;
        }
        let record: Record<Snapshot, ()> = serde_json::from_slice(bytes).ok()?;
        let mut stats = record.total;
        let c = stats.sample.counts;
        if record.run != self.settings.run_id
            || record.step != self.step_id
            || record.op != self.op_type
            || c.success.checked_add(c.failed).is_none()
            || stats.sample.time.as_nanos() > u64::MAX as u128
            || stats.mean_flight < 0.
            || stats.last.success < 0.
            || stats.last.failed < 0.
            || stats.last.bytes < 0.
        {
            return None;
        }
        // Do not use the stricter post-join checks on a concurrent cut.
        for t in [
            &mut stats.timings.duration,
            &mut stats.timings.latency,
            &mut stats.timings.ttfb,
        ] {
            if t.max > HIST_MAX_US || t.min > t.max {
                return None;
            }
            t.mean = t.sum as f64 / t.hist.len().max(1) as f64;
        }
        Some(stats)
    }

    /// Render an observation only. Never release files or mark a step
    /// complete on the strength of these replaceable samples.
    pub fn live_fleet(&self, nodes: &[String], cuts: &[Option<Arc<[u8]>>]) -> Option<Value> {
        if cuts.len() != nodes.len() {
            return None;
        }
        let mut combined: Option<Snapshot> = None;
        let mut present = Vec::new();
        for (node, cut) in nodes.iter().zip(cuts) {
            let Some(stats) = cut.as_deref().and_then(|v| self.decode_progress(v)) else {
                continue;
            };
            if let Some(total) = &mut combined {
                total.combine(&stats, false).ok()?;
            } else {
                combined = Some(stats);
            }
            present.push(node.clone());
        }
        Some(coverage(
            self.render(&combined?, None, false),
            nodes,
            &present,
        ))
    }
}
