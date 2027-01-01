//! Measurements for authenticated, ordered contributors. Provisional
//! snapshots do not participate in receipt validation or terminal output.
mod live;
use super::{
    BucketNotes, BucketSource, Counts, MetricsConfig, Rates, Rows, Snapshot, Steady, StepMetrics,
    Timings, meter::Timing,
};
use crate::{HIST_MAX_US, HIST_MIN_US, HIST_SIGFIG};
use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use spt_core::{MOST_LOADS, OpType, SteadyWindowStatus as Status, WORKER_STATISTICS_LIMIT};
use std::{
    collections::HashSet,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid worker measurement";
const OVERFLOW: &str = "fleet measurement overflow";

// Do not accept histogram geometry or a decompressor allocation from a
// peer. Only occupied buckets, in order, with the shared fixed geometry.
pub(super) mod buckets {
    use super::*;
    use serde::{Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(
        hist: &Histogram<u64>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(hist.iter_recorded().map(|bin| {
            (
                hist.lowest_equivalent(bin.value_iterated_to()),
                bin.count_at_value(),
            )
        }))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        decoder: D,
    ) -> std::result::Result<Histogram<u64>, D::Error> {
        let mut hist = Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG).unwrap();
        let mut previous = 0;
        for (value, count) in Vec::<(u64, u64)>::deserialize(decoder)? {
            if count == 0
                || value <= previous
                || value > HIST_MAX_US
                || value != hist.lowest_equivalent(value)
                || hist.len().checked_add(count).is_none()
            {
                return Err(D::Error::custom(INVALID));
            }
            hist.record_n(value, count).map_err(D::Error::custom)?;
            previous = value;
        }
        Ok(hist)
    }
}

#[derive(Serialize, Deserialize)]
struct Record<S, T> {
    run: String,
    step: String,
    op: OpType,
    total: S,
    steady: T,
}

/// One document, or an array with one for each row of a step.
fn encode<T: Serialize>(documents: &[T]) -> Option<Vec<u8>> {
    match documents {
        [one] => serde_json::to_vec(one),
        all => serde_json::to_vec(all),
    }
    .ok()
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Option<Vec<T>> {
    if bytes.first() == Some(&b'[') {
        serde_json::from_slice(bytes).ok()
    } else {
        serde_json::from_slice(bytes).ok().map(|one| vec![one])
    }
}

impl StepMetrics {
    /// Like [Rows::export] for a step on its own.
    pub fn export(&self, writer: impl Write) -> Result<()> {
        self.together().export(writer)
    }
}

impl Rows<'_> {
    /// Export the frozen histogram populations, including the cut difference.
    pub fn export(&self, mut writer: impl Write) -> Result<()> {
        let cuts: Vec<_> = self.snapshots().collect();
        if cuts.iter().any(|(_, (_, _, terminal))| !terminal) {
            return Err("step metrics still active");
        }
        let records = cuts
            .iter()
            .map(|(metrics, (stats, steady, _))| {
                Ok(Record {
                    run: metrics.settings.run_id.clone(),
                    step: metrics.step_id.clone(),
                    op: metrics.op_type,
                    total: &**stats,
                    steady: steady.as_deref().ok_or(INVALID)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let bytes = encode(&records)
            .filter(|bytes| bytes.len() as u64 <= limit(records.len()))
            .ok_or("cannot export worker measurement")?;
        writer
            .write_all(&bytes)
            .map_err(|_| "cannot write worker measurement")
    }
}

/// The size of the final measurement of a step with so many rows.
fn limit(rows: usize) -> u64 {
    WORKER_STATISTICS_LIMIT * rows.clamp(1, MOST_LOADS) as u64
}

fn add(a: &mut u64, b: u64) -> Result<()> {
    *a = a.checked_add(b).ok_or(OVERFLOW)?;
    Ok(())
}

fn sum(a: &mut f64, b: f64) -> Result<()> {
    *a += b;
    if !a.is_finite() {
        return Err(OVERFLOW);
    }
    Ok(())
}

impl Counts {
    pub(super) fn add(&mut self, other: Self) -> Result<()> {
        add(&mut self.success, other.success)?;
        add(&mut self.failed, other.failed)?;
        self.success.checked_add(self.failed).ok_or(OVERFLOW)?;
        add(&mut self.corrupt, other.corrupt)?;
        add(&mut self.parts, other.parts)?;
        add(&mut self.bytes, other.bytes)
    }
}

impl Timings {
    pub(super) fn validate(&mut self, window: bool) -> Result<()> {
        self.duration.validate(window)?;
        self.latency.validate(window)?;
        self.ttfb.validate(window)
    }

    pub(super) fn add(&mut self, other: &Self, window: bool) -> Result<()> {
        self.duration.combine(&other.duration, window)?;
        self.latency.combine(&other.latency, window)?;
        self.ttfb.combine(&other.ttfb, window)
    }
}

impl Timing {
    fn validate(&mut self, window: bool) -> Result<()> {
        let n = self.hist.len();
        if window {
            // As in Timing::subtract, the window is completely defined
            // by its histogram, even if an operation straddled a cut.
            self.refresh_from_population();
            return Ok(());
        }
        let (mut low, mut high) = (0u128, 0u128);
        for bin in self.hist.iter_recorded() {
            let value = bin.value_iterated_to();
            let count = u128::from(bin.count_at_value());
            low += u128::from(self.hist.lowest_equivalent(value).max(self.min)) * count;
            high += u128::from(value.min(self.max)) * count;
        }
        self.mean = self.sum as f64 / n.max(1) as f64;
        if (self.overflow > 0 && self.max != HIST_MAX_US)
            || self.overflow > self.hist.count_at(HIST_MAX_US)
            || self.min > self.max
            || self.max > HIST_MAX_US
            || (n == 0 && (self.max != 0 || self.sum != 0))
            || (n > 0
                && (self.hist.min() != self.hist.lowest_equivalent(self.min)
                    || self.hist.max() != self.hist.highest_equivalent(self.max)))
            || (self.sum as u128) < low
            || self.sum as u128 > high
        {
            return Err(INVALID);
        }
        Ok(())
    }

    fn subset_of(&self, total: &Self) -> bool {
        self.hist
            .iter_recorded()
            .all(|bin| bin.count_at_value() <= total.hist.count_at(bin.value_iterated_to()))
    }

    fn combine(&mut self, other: &Self, window: bool) -> Result<()> {
        if !other.hist.is_empty() {
            self.min = if self.hist.is_empty() {
                other.min
            } else {
                self.min.min(other.min)
            };
            self.max = self.max.max(other.max);
        }
        add(&mut self.sum, other.sum)?;
        add(&mut self.overflow, other.overflow)?;
        self.hist
            .len()
            .checked_add(other.hist.len())
            .ok_or(OVERFLOW)?;
        self.hist.add(&other.hist).map_err(|_| INVALID)?;
        self.mean = self.sum as f64 / self.hist.len().max(1) as f64;
        if window {
            self.refresh_from_population();
        }
        Ok(())
    }
}

impl Rates {
    fn combine(&mut self, other: Self) -> Result<()> {
        sum(&mut self.success, other.success)?;
        sum(&mut self.failed, other.failed)?;
        sum(&mut self.bytes, other.bytes)
    }
}

impl Snapshot {
    fn validate(&mut self, window: bool) -> Result<()> {
        let c = self.sample.counts;
        if c.success.checked_add(c.failed).is_none()
            // A live cut can split the separate failure and corruption increments.
            || (!window && c.corrupt > c.failed)
            || self.sample.time.as_nanos() > u64::MAX as u128
            || self.mean_flight < 0.
            || [self.last, self.mean]
                .iter()
                .any(|r| r.success < 0. || r.failed < 0. || r.bytes < 0.)
        {
            return Err(INVALID);
        }
        // Whole-step rates use millisecond resolution. A steady cut uses
        // the full duration, as on the recording worker.
        self.mean = Rates::over(
            c,
            if window {
                self.sample.time.as_secs_f64()
            } else {
                self.sample.time.as_millis() as f64 / 1000.
            },
        );
        self.timings.validate(window)
    }

    fn combine(&mut self, other: &Self, window: bool) -> Result<()> {
        self.sample.counts.add(other.sample.counts)?;
        let elapsed = &mut self.sample.time;
        *elapsed = if window {
            (*elapsed).min(other.sample.time)
        } else {
            (*elapsed).max(other.sample.time)
        };
        add(&mut self.flight, other.flight)?;
        sum(&mut self.mean_flight, other.mean_flight)?;
        self.mean.combine(other.mean)?;
        self.last.combine(other.last)?;
        self.timings.add(&other.timings, window)
    }
}

fn worst(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    a.zip(b)
        .map(|(a, b)| if a.abs() >= b.abs() { a } else { b })
}

impl Steady {
    fn validate(&mut self) -> Result<()> {
        let known = spt_core::Stop::ALL.iter().any(|s| s.cause() == self.cause)
            || matches!(
                self.cause.as_str(),
                "scheduling exhaustion" | "step finish" | "deadline"
            );
        if !known
            || [self.start, self.start_cost, Some(self.end_cost)]
                .into_iter()
                .flatten()
                .any(|t| t.as_nanos() > u64::MAX as u128)
        {
            return Err(INVALID);
        }
        match (self.status, &mut self.stats) {
            (Status::NotReached, None)
                if self.start.is_none()
                    && self.start_cost.is_none()
                    && self.turnovers.is_none()
                    && self.cv.is_none()
                    && self.trend.is_none() =>
            {
                Ok(())
            }
            (Status::Valid | Status::Short, Some(stats))
                if self.start.is_some()
                    && self.start_cost.is_some()
                    && self.turnovers.is_some_and(|n| n >= 0.)
                    && self.cv.is_none_or(|n| n >= 0.) =>
            {
                stats.validate(true)
            }
            _ => Err(INVALID),
        }
    }

    fn clear(&mut self, status: Status) {
        self.status = status;
        self.start = None;
        self.turnovers = None;
        self.cv = None;
        self.trend = None;
        self.stats = None;
    }

    fn combine(&mut self, other: &Self) -> Result<()> {
        self.start_cost = self.start_cost.max(other.start_cost);
        self.end_cost = self.end_cost.max(other.end_cost);
        match (&mut self.stats, &other.stats) {
            (Some(a), Some(b)) => {
                if other.status == Status::Short {
                    self.status = Status::Short;
                }
                self.start = self.start.max(other.start);
                self.turnovers = self.turnovers.zip(other.turnovers).map(|(a, b)| a.min(b));
                self.cv = worst(self.cv, other.cv);
                self.trend = worst(self.trend, other.trend);
                a.combine(b, true)
            }
            _ => {
                self.clear(Status::NotReached);
                Ok(())
            }
        }
    }
}

/// Decode against the plan identity and independent custody counters.
/// Slot names come from the authenticated launch order, never the wire.
pub struct Measurement(Vec<Record<Snapshot, Steady>>);

impl Measurement {
    /// `metrics` has the operations that [Self::check_terminal] accepted.
    pub fn node_json(&mut self, metrics: &mut StepMetrics, started: SystemTime) -> Value {
        metrics.begin(started);
        let mut records = self.0.iter_mut();
        metrics
            .together()
            .render(|metrics| {
                let record = records.next()?;
                record.grade(&metrics.settings);
                Some(metrics.render(&record.total, Some(&record.steady), true))
            })
            .unwrap_or_default()
    }

    /// Cross-check the frozen records before accepting any other files from
    /// this slot. A step can have several, each with its own operation.
    pub fn check_terminal(&self, rows: &[Value], ops: &[OpType]) -> Result<()> {
        if rows.len() != ops.len() || self.0.len() != ops.len() {
            return Err(INVALID);
        }
        for ((record, row), op) in self.0.iter().zip(rows).zip(ops) {
            let counts = record.total.sample.counts;
            if record.op != *op
                || row["run_id"] != record.run
                || row["step_id"] != record.step
                || row["op_type"] != op.as_str()
                || row["operations"]["success_count"] != counts.success
                || row["operations"]["failed_count"] != counts.failed
                || row["operations"]["corrupt_count"] != counts.corrupt
                || row["bandwidth"]["bytes_total"] != counts.bytes
            {
                return Err(INVALID);
            }
        }
        Ok(())
    }

    pub fn read(source: impl Read, accepted: u64, failed: u64) -> Result<Self> {
        let mut bytes = Vec::new();
        source
            .take(limit(MOST_LOADS) + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| INVALID)?;
        let mut records: Vec<Record<Snapshot, Steady>> = decode(&bytes).ok_or(INVALID)?;
        if bytes.len() as u64 > limit(records.len()) {
            return Err(INVALID);
        }
        let (mut success, mut failures) = (0, 0);
        for record in &mut records {
            record.check()?;
            add(&mut success, record.total.sample.counts.success)?;
            add(&mut failures, record.total.sample.counts.failed)?;
        }
        if (success, failures) != (accepted, failed) {
            return Err(INVALID);
        }
        Ok(Self(records))
    }
}

/// One slot per planned participant. Idle requires verified zero custody.
pub enum Contribution {
    Measured(Measurement),
    Idle,
    Missing,
}

/// A frozen view, without any live recording API.
pub struct FleetMetrics {
    metrics: StepMetrics,
    nodes: Vec<String>,
    present: Vec<String>,
}

impl Record<Snapshot, Steady> {
    fn check(&mut self) -> Result<()> {
        let record = self;
        record.total.validate(false)?;
        record.steady.validate()?;
        let c = record.total.sample.counts;
        let timing = &record.total.timings;
        // A failed request for several objects can have its times too.
        let timed = match record.op {
            OpType::Delete => c.success.saturating_add(c.failed),
            _ => c.success.saturating_add(c.parts),
        };
        if timing.duration.hist.len() > timed
            || timing.latency.hist.len() > timing.duration.hist.len()
            || timing.ttfb.hist.len() > timing.duration.hist.len()
            || record.total.flight != 0
        {
            return Err(INVALID);
        }
        // Concurrent cut acquisition can put a timing and its count on
        // opposite sides of a cut. Compare each population to its own total.
        if let Some(stats) = &record.steady.stats {
            let subset = stats.sample.counts;
            if subset.success > c.success
                || subset.failed > c.failed
                || subset.bytes > c.bytes
                || subset.corrupt > c.corrupt
                || subset.parts > c.parts
                || record.steady.start.unwrap_or_default() + stats.sample.time
                    > record.total.sample.time
                || !stats.timings.duration.subset_of(&timing.duration)
                || !stats.timings.latency.subset_of(&timing.latency)
                || !stats.timings.ttfb.subset_of(&timing.ttfb)
            {
                return Err(INVALID);
            }
        }
        Ok(())
    }

    fn grade(&mut self, settings: &super::Settings) {
        if let Some(stats) = &self.steady.stats {
            let (status, turnovers) = stats.classify(settings);
            self.steady.status = status;
            self.steady.turnovers = Some(turnovers);
        }
    }
}

/// What a row of a step shows that several nodes run.
#[derive(Clone)]
pub struct FleetRow {
    pub config: MetricsConfig,
    /// Of the step, unless the load has its own.
    pub step: String,
    pub op: OpType,
    /// On each node.
    pub concurrency: usize,
}

impl FleetRow {
    fn start(&self) -> StepMetrics {
        // The nodes measure its buckets.
        self.config
            .clone()
            .create(&self.step, self.op, self.concurrency, 1)
    }
}

/// The rows of such a step.
#[derive(Clone)]
pub struct FleetRows {
    rows: Vec<FleetRow>,
    /// They are loads with limits of their own.
    apart: bool,
}

impl FleetRows {
    /// Those of a step that does not have several loads.
    pub fn of_step(config: &MetricsConfig, step: &str, ops: &[OpType], concurrency: usize) -> Self {
        let rows = ops.iter().map(|&op| FleetRow {
            config: config.clone(),
            step: step.to_owned(),
            op,
            concurrency,
        });
        Self {
            rows: rows.collect(),
            apart: false,
        }
    }

    /// One for each load of a step. Their files have the quantiles of the
    /// first one.
    pub fn of_loads(mut rows: Vec<FleetRow>) -> Self {
        if let Some((first, others)) = rows.split_first_mut() {
            for row in others {
                row.config.0.quantiles = first.config.0.quantiles.clone();
            }
        }
        Self { rows, apart: true }
    }

    fn nest(&self, all: impl IntoIterator<Item = StepMetrics>) -> StepMetrics {
        let mut all = all.into_iter();
        let mut metrics = all.next().expect("a step has a row");
        metrics.rest = all.collect();
        for other in &mut metrics.rest {
            other.started = metrics.started;
            other.start_wall = metrics.start_wall;
        }
        metrics.apart = self.apart;
        metrics
    }

    /// To show what the nodes observe.
    pub fn start(&self) -> StepMetrics {
        self.nest(self.rows.iter().map(FleetRow::start))
    }

    /// Combine contributors in plan order, using controller labels and time.
    /// Every contributor measured each row.
    pub fn aggregate(
        &self,
        started: SystemTime,
        inputs: Vec<(String, Contribution)>,
    ) -> Result<FleetMetrics> {
        let mut names = HashSet::new();
        let mut nodes = Vec::new();
        let mut present = Vec::new();
        // For each row, the records of the contributors.
        let mut records: Vec<_> = self.rows.iter().map(|_| Vec::new()).collect();
        for (name, input) in inputs {
            if name.trim().is_empty()
                || name.chars().any(char::is_control)
                || !names.insert(name.clone())
            {
                return Err("invalid worker identity");
            }
            if !matches!(input, Contribution::Missing) {
                present.push(name.clone());
            }
            nodes.push(name);
            match input {
                Contribution::Missing => {}
                Contribution::Idle => {
                    for list in &mut records {
                        list.push(None);
                    }
                }
                Contribution::Measured(Measurement(measured)) => {
                    if measured.len() != self.rows.len() {
                        return Err("wrong worker measurement identity");
                    }
                    for (list, record) in records.iter_mut().zip(measured) {
                        list.push(Some(record));
                    }
                }
            }
        }
        if present.is_empty() {
            return Err("no worker measurements");
        }
        let complete = present.len() == nodes.len();
        let all = self.rows.iter().zip(records);
        let all = all.map(|(row, records)| {
            let metrics = row.combine(started, records, complete)?;
            Ok(metrics.with_node_id(&nodes[0]))
        });
        let all = all.collect::<Result<Vec<_>>>()?;
        Ok(FleetMetrics {
            metrics: self.nest(all),
            nodes,
            present,
        })
    }
}

impl FleetRow {
    /// Combine the records of this row. `None` is a verified idle
    /// contributor.
    fn combine(
        &self,
        started: SystemTime,
        records: Vec<Option<Record<Snapshot, Steady>>>,
        complete: bool,
    ) -> Result<StepMetrics> {
        let mut causes = Vec::new();
        let mut idle = false;
        let mut combined: Option<Record<Snapshot, Steady>> = None;
        for record in records {
            let Some(mut record) = record else {
                if !idle {
                    causes.push("idle".to_owned());
                }
                idle = true;
                continue;
            };
            let settings = &self.config.0;
            if record.run != settings.run_id || record.step != self.step || record.op != self.op {
                return Err("wrong worker measurement identity");
            }
            record.grade(settings);
            if !causes.contains(&record.steady.cause) {
                causes.push(record.steady.cause.clone());
            }
            if let Some(aggregate) = &mut combined {
                aggregate.total.combine(&record.total, false)?;
                aggregate.steady.combine(&record.steady)?;
            } else {
                combined = Some(record);
            }
        }
        let mut metrics = self.start();
        metrics.start_wall = started;
        let (total, mut steady) = if let Some(record) = combined {
            (record.total, record.steady)
        } else {
            // Only verified idle participants can reach this branch.
            (
                metrics.read(Duration::ZERO, Default::default(), Default::default()),
                Steady {
                    status: Status::NotReached,
                    cause: String::new(),
                    start: None,
                    start_cost: None,
                    end_cost: Duration::ZERO,
                    turnovers: None,
                    trend: None,
                    cv: None,
                    stats: None,
                },
            )
        };
        if idle {
            steady.clear(Status::NotReached);
        }
        if !complete {
            steady.clear(Status::Incomplete);
        }
        steady.cause = causes.join(", ");
        let state = metrics.state.get_mut().unwrap();
        state.terminal = Some(Arc::new(total));
        state.window.result = Some(Arc::new(steady));
        Ok(metrics)
    }
}

impl FleetMetrics {
    pub fn json(&self) -> Value {
        coverage(self.metrics.json(), &self.nodes, &self.present)
    }

    /// One verified sample of each operation, for a short step with no
    /// complete live cut.
    pub fn periodic_fallback(&self) -> Option<String> {
        if self.present.len() != self.nodes.len() {
            return None;
        }
        let all = self.metrics.together();
        let rows = all.snapshots().filter(|(m, _)| m.settings.period.is_some());
        let rows = rows.map(|(metrics, (stats, _, _))| {
            metrics.csv_row(Some(&stats), None, true, self.nodes.len())
        });
        let rows: Vec<_> = rows.collect();
        (!rows.is_empty()).then(|| rows.join("\n"))
    }

    /// Write the rows with this step ID of the observations over time. Each of
    /// them, like [Self::periodic_fallback], has a line for every row.
    pub fn write_series(
        &self,
        dir: &Path,
        step: &str,
        series: impl std::io::BufRead,
    ) -> std::io::Result<()> {
        let rows = self.metrics.operations();
        let rows = rows.filter(|m| m.settings.period.is_some());
        let wanted: Vec<_> = rows.map(|m| m.step_id == step).collect();
        if !wanted.contains(&true) {
            return Ok(());
        }
        let file = std::fs::File::create_new(dir.join("metrics.csv"))?;
        let mut file = std::io::BufWriter::new(file);
        writeln!(file, "{}", crate::METRICS_CSV_HEADER)?;
        for (line, wanted) in series.lines().zip(wanted.iter().cycle()) {
            let line = line?;
            if *wanted {
                writeln!(file, "{line}")?;
            }
        }
        file.flush()
    }

    /// Like [Rows::have_buckets].
    pub fn have_buckets(&self) -> bool {
        self.metrics.together().have_buckets()
    }

    /// Write what the nodes did in each bucket, like [Rows::write_buckets].
    /// Every node has a source.
    pub fn write_buckets(
        &self,
        step_dir: &Path,
        beside: &[(String, PathBuf)],
        sources: Vec<BucketSource<'_>>,
    ) -> Result<Vec<BucketNotes>> {
        let rows = self.metrics.together();
        rows.write_buckets(step_dir, beside, &self.nodes, sources)
    }

    /// Write the summary files of the rows with this step ID. They cannot
    /// express incomplete coverage.
    pub fn write_rows(&self, dir: &Path, step: &str) -> std::io::Result<()> {
        if self.present.len() != self.nodes.len() {
            return Err(std::io::Error::other("incomplete fleet measurements"));
        }
        let rows = self.metrics.operations().filter(|m| m.step_id == step);
        Rows::of(rows).write_summary(dir, self.nodes.len())
    }
}

/// Say which nodes the rows of a fleet stand for.
pub(super) fn coverage(mut row: Value, nodes: &[String], present: &[String]) -> Value {
    if let Value::Array(rows) = row {
        let rows = rows.into_iter().map(|row| coverage(row, nodes, present));
        return Value::Array(rows.collect());
    }
    row["scope"] = json!("fleet");
    row["role"] = json!("aggregate");
    row["nodes_count"] = json!(nodes.len());
    row["nodes_present"] = json!(nodes);
    row["contributors_present"] = json!(present);
    let partial = present.len() != nodes.len();
    row["partial"] = json!(partial);
    if partial {
        row.as_object_mut().unwrap().remove("terminal");
    }
    row
}

#[cfg(test)]
mod tests;
