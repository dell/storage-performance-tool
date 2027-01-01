use super::*;

// Report completion separately from verified terminal measurements.
// A finished peer still contributes counts while its peers run.
#[derive(Serialize, Deserialize)]
struct Progress<S> {
    run: String,
    step: String,
    op: OpType,
    total: S,
    finished: bool,
}

impl Rows<'_> {
    /// The worker manager takes a provisional cut at display cadence.
    /// Concurrent bucket and counter reads can straddle an operation.
    pub fn progress(&self) -> Option<Vec<u8>> {
        let cuts: Vec<_> = self.snapshots().collect();
        let progress: Vec<_> = cuts
            .iter()
            .map(|(metrics, (stats, _, finished))| Progress {
                run: metrics.settings.run_id.clone(),
                step: metrics.step_id.clone(),
                op: metrics.op_type,
                total: &**stats,
                finished: *finished,
            })
            .collect();
        encode(&progress).filter(|bytes| bytes.len() as u64 <= WORKER_STATISTICS_LIMIT)
    }
}

impl StepMetrics {
    /// Like [Rows::progress] for a step on its own.
    pub fn progress(&self) -> Option<Vec<u8>> {
        self.together().progress()
    }

    /// One cut of each operation, or nothing at all.
    fn decode_progress(&self, bytes: &[u8]) -> Option<Vec<Snapshot>> {
        if bytes.len() as u64 > WORKER_STATISTICS_LIMIT {
            return None;
        }
        let records: Vec<Progress<Snapshot>> = decode(bytes)?;
        if records.len() != self.operations().count() {
            return None;
        }
        self.operations()
            .zip(records)
            .map(|(metrics, record)| metrics.check_progress(record))
            .collect()
    }

    fn check_progress(&self, record: Progress<Snapshot>) -> Option<Snapshot> {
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
        stats.mean = Rates::over(c, stats.sample.time.as_millis() as f64 / 1000.);
        if record.finished {
            stats.last = Rates::default();
        }
        // Do not use the stricter post-join checks on a concurrent cut.
        for t in [
            &mut stats.timings.duration,
            &mut stats.timings.latency,
            &mut stats.timings.ttfb,
        ] {
            if t.max > HIST_MAX_US
                || t.min > t.max
                || (t.hist.is_empty() && (t.sum != 0 || t.max != 0))
            {
                return None;
            }
            t.mean = t.sum as f64 / t.hist.len().max(1) as f64;
        }
        Some(stats)
    }

    /// Render one contributor with its own limits and controller identity.
    pub fn live_node(&self, cut: &[u8]) -> Option<Value> {
        self.render_live(&self.decode_progress(cut)?)
    }

    fn render_live(&self, stats: &[Snapshot]) -> Option<Value> {
        let mut stats = stats.iter();
        self.together()
            .render(|metrics| Some(metrics.render(stats.next()?, None, false)))
    }

    /// The controller's time for a step that its workers have started.
    pub(super) fn begin(&mut self, started: SystemTime) {
        for metrics in &mut self.rest {
            metrics.start_wall = started;
        }
        self.start_wall = started;
    }

    /// Render an observation only. Never release files or mark a step
    /// complete on the strength of these replaceable samples.
    pub fn live_fleet(&self, nodes: &[String], cuts: &[Option<Arc<[u8]>>]) -> Option<Value> {
        let (stats, present) = self.combine_progress(nodes, cuts)?;
        Some(coverage(self.render_live(&stats)?, nodes, &present))
    }

    /// Render the REST observation and any due full-coverage CSV row from
    /// exactly the same snapshots. Never fill observation gaps with repeats.
    pub fn observe_fleet(
        &mut self,
        nodes: &[String],
        cuts: &[Option<Arc<[u8]>>],
        started: SystemTime,
    ) -> Option<(Value, Option<String>)> {
        self.begin(started);
        let (stats, present) = self.combine_progress(nodes, cuts)?;
        let json = coverage(self.render_live(&stats)?, nodes, &present);
        let row = if present.len() == nodes.len() {
            self.fleet_periodic(&stats, nodes.len())
        } else {
            None
        };
        Some((json, row))
    }

    fn fleet_periodic(&mut self, stats: &[Snapshot], nodes: usize) -> Option<String> {
        // The first load with such a file sets its pace for all of them.
        let period = self.operations().find_map(|m| m.settings.period)?;
        let now = stats[0].sample.time;
        let last = self.last_output.get_mut().unwrap();
        *last = Some(match *last {
            Some(previous) => {
                let periods = now.checked_sub(previous)?.as_secs() / period.as_secs();
                if periods == 0 {
                    return None;
                }
                previous + Duration::from_secs(periods * period.as_secs())
            }
            None => now,
        });
        let rows = self.operations().zip(stats);
        let rows = rows.filter(|(metrics, _)| metrics.settings.period.is_some());
        let rows = rows.map(|(metrics, stats)| metrics.csv_row(Some(stats), None, true, nodes));
        Some(rows.collect::<Vec<_>>().join("\n"))
    }

    fn combine_progress(
        &self,
        nodes: &[String],
        cuts: &[Option<Arc<[u8]>>],
    ) -> Option<(Vec<Snapshot>, Vec<String>)> {
        if cuts.len() != nodes.len() {
            return None;
        }
        let mut combined: Option<Vec<Snapshot>> = None;
        let mut present = Vec::new();
        for (node, cut) in nodes.iter().zip(cuts) {
            let Some(stats) = cut.as_deref().and_then(|v| self.decode_progress(v)) else {
                continue;
            };
            if let Some(totals) = &mut combined {
                for (total, stats) in totals.iter_mut().zip(&stats) {
                    total.combine(stats, false).ok()?;
                }
            } else {
                combined = Some(stats);
            }
            present.push(node.clone());
        }
        Some((combined?, present))
    }
}
