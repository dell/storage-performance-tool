//! Single-node step metrics. Create at admission, share via `Arc`, and call
//! [StepMetrics::tick] on the 10 ms manager sweep. Call [StepMetrics::close_window]
//! **before** stopping admission or draining and [StepMetrics::finish] after
//! workers join. Only accepted and failed logical operations enter these meters.
//! Compare [StepMetrics::totals] with terminal custody totals at that point.
mod artifacts;
mod buckets;
pub use buckets::{
    BucketMeters, BucketNotes, BucketSource, STEADY as BUCKETS_STEADY, TOTAL as BUCKETS_TOTAL,
};
mod config;
mod json;
pub use json::idle_json;
mod merge;
mod meter;
pub use merge::{Contribution, FleetMetrics, FleetRow, FleetRows, Measurement};
pub use meter::Meters;
mod steady;
#[cfg(test)]
mod tests;

use config::Settings;
use meter::{Counts, Timings};
use serde_json::Value;
use spt_core::OpType;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use steady::{Cut, Sample, Steady, Window};

pub struct StepMetrics {
    settings: Settings,
    step_id: String,
    op_type: OpType,
    concurrency: usize,
    node_id: String,
    started: Instant,
    start_wall: SystemTime,
    meters: Meters,
    /// The same by bucket, if the step spreads its objects over several.
    buckets: Option<BucketMeters>,
    state: Mutex<State>,
    last_output: Mutex<Option<Duration>>,
    /// The other operations of a mixed step, each with its own meters,
    /// window and rows.
    rest: Vec<StepMetrics>,
    /// They are loads with limits of their own.
    apart: bool,
}

/// What a step shows together, in the order of its rows.
pub struct Rows<'a> {
    all: Vec<&'a StepMetrics>,
    apart: bool,
}

#[derive(Default)]
struct State {
    window: Window,
    gauge: Gauge,
    rates: RateMeter,
    terminal: Option<Arc<Snapshot>>,
}

#[derive(Default, Clone, Copy)]
struct Gauge {
    current: u64,
    sum: u64,
    count: u64,
    last: Option<Duration>,
}

impl Gauge {
    fn update(&mut self, now: Duration, current: u64, force: bool) {
        self.current = current;
        if force
            || self
                .last
                .is_none_or(|last| now - last >= Duration::from_millis(100))
        {
            self.last = Some(now);
            self.sum += current;
            self.count += 1;
        }
    }

    fn mean(self) -> f64 {
        self.sum as f64 / self.count.max(1) as f64
    }
}

#[derive(Default, Clone, Copy, serde::Serialize, serde::Deserialize)]
struct Rates {
    success: f64,
    failed: f64,
    bytes: f64,
}

impl Rates {
    fn over(counts: Counts, seconds: f64) -> Self {
        if seconds == 0. {
            return Self::default();
        }
        Self {
            success: counts.success as f64 / seconds,
            failed: counts.failed as f64 / seconds,
            bytes: counts.bytes as f64 / seconds,
        }
    }
}

// Java RateMeterImpl uses one-second EWMA ticks. Sample cumulative counters
// on the manager sweep to avoid reading a clock on every operation.
#[derive(Default)]
struct RateMeter {
    second: u64,
    previous: Counts,
    last: Rates,
}

impl RateMeter {
    fn update(&mut self, sample: Sample) {
        let second = sample.time.as_secs();
        if second <= self.second {
            return;
        }
        let delta = sample.counts.since(self.previous);
        let decay = if self.second == 0 { 0. } else { (-1_f64).exp() };
        let missed = (-((second - self.second - 1) as f64)).exp();
        let smooth = |old, n: u64| (decay * old + (1. - decay) * n as f64) * missed;
        self.last = Rates {
            success: smooth(self.last.success, delta.success),
            failed: smooth(self.last.failed, delta.failed),
            bytes: smooth(self.last.bytes, delta.bytes),
        };
        self.previous = sample.counts;
        self.second = second;
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Snapshot {
    sample: Sample,
    flight: u64,
    mean_flight: f64,
    last: Rates,
    mean: Rates,
    timings: Timings,
}

/// A cut, the steady window once it is closed, and whether the step is over.
type View = (Arc<Snapshot>, Option<Arc<Steady>>, bool);

/// Parsed before output or provisioning. Start the measurement clock only
/// after the driver is ready, just before admission.
#[derive(Clone)]
pub struct MetricsConfig(Settings);

impl MetricsConfig {
    pub fn parse(config: &Value) -> io::Result<Self> {
        Settings::read(config).map(Self)
    }

    /// A load that works on these `objects` has no more operations, unless it
    /// `repeats` them. Returns how many it finishes at most, if that is known.
    pub fn bound(&mut self, objects: Option<u64>, repeats: bool) -> Option<u64> {
        let own = &mut self.0.count_limit;
        let most = objects.into_iter().chain((*own > 0).then_some(*own)).min();
        if objects == Some(0) {
            self.leave_out();
        } else if !repeats {
            *own = most.unwrap_or(0);
        }
        most
    }

    /// Together the participants finish at most what each of them does.
    pub fn bound_by(&mut self, participants: &[&Self]) {
        let mut active = participants.iter().filter(|node| !node.0.left_out);
        if active.clone().next().is_none() {
            return self.leave_out();
        }
        let sum = active.try_fold(0u64, |sum, node| {
            let limit = (node.0.count_limit > 0).then_some(node.0.count_limit)?;
            sum.checked_add(limit)
        });
        self.0.count_limit = sum.unwrap_or(0);
    }

    /// The load never does anything, so the progress of the step is that of the
    /// others.
    pub fn leave_out(&mut self) {
        self.0.left_out = true;
    }

    /// Measure each of the buckets with these names too, and the operations in
    /// all others together.
    pub fn with_buckets(mut self, names: Option<Vec<String>>) -> Self {
        let names = names.filter(|_| self.0.summary);
        self.0.buckets = names.map(|names| Arc::new(buckets::Members::new(names)));
        self
    }

    /// The memory that the metrics of the buckets need for a load on so many
    /// shards, and how many sets of meters that is.
    pub fn bucket_memory(&self, shard_count: usize) -> (usize, usize) {
        let places = self.0.buckets.as_ref().map(|members| members.places());
        let meters = places.map_or(0, |n| n * buckets::stripes(n, shard_count));
        (meters * meter::Shard::SIZE, meters)
    }

    pub fn start(
        self,
        step_id: &str,
        op_type: OpType,
        concurrency: usize,
        shard_count: usize,
    ) -> StepMetrics {
        let mut metrics = self.create(step_id, op_type, concurrency, shard_count);
        metrics.measure_buckets();
        metrics.restart([]);
        metrics
    }

    fn create(
        self,
        step_id: &str,
        op_type: OpType,
        concurrency: usize,
        shard_count: usize,
    ) -> StepMetrics {
        StepMetrics {
            settings: self.0,
            step_id: step_id.to_owned(),
            op_type,
            concurrency,
            node_id: "localhost".into(),
            started: Instant::now(),
            start_wall: SystemTime::now(),
            meters: Meters::new(shard_count.max(1)),
            buckets: None,
            state: Mutex::default(),
            last_output: Mutex::default(),
            rest: Vec::new(),
            apart: false,
        }
    }

    /// The metrics of several loads that run as one step, all from the same
    /// moment. Each has a step id, an operation, a concurrency and shards.
    /// Their files have the quantiles of the first one.
    pub fn start_loads<'a>(
        loads: impl IntoIterator<Item = (Self, &'a str, OpType, usize, usize)>,
    ) -> Vec<StepMetrics> {
        let mut all: Vec<StepMetrics> = Vec::new();
        for (mut config, id, op, concurrency, shards) in loads {
            if let Some(first) = all.first() {
                config.0.quantiles = first.settings.quantiles.clone();
            }
            all.push(config.start(id, op, concurrency, shards));
        }
        if let Some((first, others)) = all.split_first_mut() {
            first.restart(others);
        }
        all
    }

    /// The metrics of a step that mixes `ops`, in the order of their rows.
    pub fn start_mixed(
        self,
        step_id: &str,
        ops: &[OpType],
        concurrency: usize,
        shard_count: usize,
    ) -> StepMetrics {
        let mut all = ops
            .iter()
            .map(|&op| self.clone().start(step_id, op, concurrency, shard_count));
        let mut metrics = all.next().expect("a step has an operation");
        let mut rest: Vec<_> = all.collect();
        metrics.restart(&mut rest);
        metrics.rest = rest;
        metrics
    }
}

impl StepMetrics {
    /// Read only the relevant settings from the merged configuration. No raw
    /// configuration or storage credentials are retained.
    pub fn new(
        config: &Value,
        step_id: &str,
        op_type: OpType,
        concurrency: usize,
        shard_count: usize,
    ) -> io::Result<Self> {
        Ok(MetricsConfig::parse(config)?.start(step_id, op_type, concurrency, shard_count))
    }

    fn measure_buckets(&mut self) {
        let members = self.settings.buckets.clone();
        let shards = self.meters.shards().len();
        self.buckets = members.map(|members| BucketMeters::new(members, shards));
    }

    /// The measured time begins, and that of the `others` at the same moment.
    /// Their memory is there by now.
    fn restart<'a>(&mut self, others: impl IntoIterator<Item = &'a mut Self>) {
        (self.started, self.start_wall) = (Instant::now(), SystemTime::now());
        for other in others {
            (other.started, other.start_wall) = (self.started, self.start_wall);
        }
    }

    /// Where the threads of the step record what they do.
    #[inline]
    pub fn meters(&self) -> &Meters {
        &self.meters
    }

    /// And where they record it again, by the bucket of each object.
    #[inline]
    pub fn buckets(&self) -> Option<&BucketMeters> {
        self.buckets.as_ref()
    }

    pub fn with_node_id(mut self, node_id: &str) -> Self {
        for other in &mut self.rest {
            other.node_id = node_id.to_owned();
        }
        self.node_id = node_id.to_owned();
        self
    }

    /// The metrics of each operation type. A step has one, unless it mixes
    /// several.
    pub fn operations(&self) -> impl Iterator<Item = &StepMetrics> {
        std::iter::once(self).chain(&self.rest)
    }

    /// The metrics at `slot` in the order of [Self::operations].
    #[inline]
    pub fn operation(&self, slot: usize) -> &StepMetrics {
        match slot {
            0 => self,
            _ => &self.rest[slot - 1],
        }
    }

    /// The rows of this step.
    pub fn together(&self) -> Rows<'_> {
        Rows {
            all: self.operations().collect(),
            apart: self.apart,
        }
    }

    /// Record exactly one logical result. Do not record retries, unattempted
    /// or unresolved operations here. Zero means a timing was not observed.
    #[inline]
    pub fn record(
        &self,
        shard: usize,
        success: bool,
        bytes: u64,
        duration_us: u64,
        latency_us: u64,
    ) {
        self.record_with_ttfb(shard, success, bytes, duration_us, latency_us, 0);
    }

    #[inline]
    pub fn record_with_ttfb(
        &self,
        shard: usize,
        success: bool,
        bytes: u64,
        duration_us: u64,
        latency_us: u64,
        ttfb_us: u64,
    ) {
        (self.meters).record_with_ttfb(shard, success, bytes, duration_us, latency_us, ttfb_us);
    }

    /// Successful operations, failed operations, and successful bytes of the
    /// whole step.
    pub fn totals(&self) -> (u64, u64, u64) {
        self.operations().fold((0, 0, 0), |(ok, failed, bytes), m| {
            let c = Counts::read(m.meters.shards());
            (ok + c.success, failed + c.failed, bytes + c.bytes)
        })
    }

    /// How many operations of the whole step succeed, and how many fail, in a
    /// second, as the rows of the step have it for the last one.
    pub fn last_rates(&self) -> [f64; 2] {
        self.operations().fold([0.; 2], |[success, failed], m| {
            let last = m.state.lock().unwrap().rates.last;
            [success + last.success, failed + last.failed]
        })
    }

    /// The successful operations of some types.
    pub fn successes(&self, of: impl Fn(OpType) -> bool) -> u64 {
        let wanted = self.operations().filter(|m| of(m.op_type));
        wanted
            .map(|m| Counts::read(m.meters.shards()).success)
            .sum()
    }

    /// Arm at count limit or input exhaustion. Keep sweeping during drain.
    pub fn mark_scheduling_ended(&self) {
        for metrics in self.operations() {
            metrics.state.lock().unwrap().window.arm();
        }
    }

    /// Pass a fresh permits-in-use gauge and the number of logical operations
    /// awaiting dispatch. A queue zero must be confirmed by lifecycle state.
    /// A mixed step has a gauge for each of [Self::operations].
    pub fn tick(&self, in_flight: u64, queued: u64) {
        let mut state = self.state.lock().unwrap();
        self.observe(&mut state, self.started.elapsed(), in_flight, queued);
    }

    fn observe(&self, state: &mut State, now: Duration, flight: u64, queued: u64) {
        if state.terminal.is_some() {
            return;
        }
        let sample = Sample {
            time: now,
            counts: Counts::read(self.meters.shards()),
        };
        state.gauge.update(now, flight, false);
        state.rates.update(sample);
        state
            .window
            .observe(&self.settings, sample, state.gauge, queued, || {
                self.cut(now, state.gauge, state.rates.last)
            });
        if let Some(buckets) = &self.buckets {
            buckets.follow(&state.window, self.started);
        }
    }

    /// First closer wins, even if warm-up was never reached. This does not
    /// freeze the whole step, which includes later drain completions.
    pub fn close_window(&self, cause: &str, in_flight: u64) {
        let mut state = self.state.lock().unwrap();
        self.close(&mut state, self.started.elapsed(), cause, in_flight);
    }

    fn close(&self, state: &mut State, now: Duration, cause: &str, flight: u64) {
        if state.window.result.is_some() {
            return;
        }
        state.gauge.current = flight;
        state.rates.update(Sample {
            time: now,
            counts: Counts::read(self.meters.shards()),
        });
        state.window.close(&self.settings, cause, || {
            self.cut(now, state.gauge, state.rates.last)
        });
        if let Some(buckets) = &self.buckets {
            buckets.follow(&state.window, self.started);
        }
    }

    fn cut(&self, time: Duration, gauge: Gauge, last: Rates) -> Cut {
        let before = Instant::now();
        let snapshot = self.read(time, gauge, last);
        Cut {
            snapshot,
            gauge,
            acquisition: before.elapsed(),
        }
    }

    fn read(&self, time: Duration, gauge: Gauge, last: Rates) -> Snapshot {
        let counts = Counts::read(self.meters.shards());
        Snapshot {
            sample: Sample { time, counts },
            flight: gauge.current,
            mean_flight: gauge.mean(),
            last,
            mean: Rates::over(counts, time.as_millis() as f64 / 1000.),
            timings: Timings::read(self.meters.shards()),
        }
    }

    /// Freeze the whole step once, after all workers have settled.
    pub fn finish(&self) {
        self.together().finish();
    }

    fn freeze(&self, now: Duration) {
        let mut state = self.state.lock().unwrap();
        if state.terminal.is_some() {
            return;
        }
        self.close(&mut state, now, "step finish", 0);
        state.gauge.update(now, 0, true);
        state.rates.update(Sample {
            time: now,
            counts: Counts::read(self.meters.shards()),
        });
        state.terminal = Some(Arc::new(self.read(now, state.gauge, state.rates.last)));
        drop(state);
        if let Some(buckets) = &self.buckets {
            buckets.settle();
        }
    }

    fn wall_time(&self, elapsed: Duration) -> SystemTime {
        self.start_wall + Duration::from_millis(elapsed.as_millis() as u64)
    }

    // The manager lock never covers live histogram reads, formatting or I/O.
    fn snapshot(&self, now: Duration) -> View {
        let state = self.state.lock().unwrap();
        let result = state.window.result.clone();
        if let Some(snapshot) = &state.terminal {
            return (snapshot.clone(), result, true);
        }
        let (gauge, last) = (state.gauge, state.rates.last);
        drop(state);
        (Arc::new(self.read(now, gauge, last)), result, false)
    }
}

impl<'a> Rows<'a> {
    /// Those of several loads, which [MetricsConfig::start_loads] started.
    pub fn of(loads: impl IntoIterator<Item = &'a StepMetrics>) -> Self {
        Self {
            all: loads.into_iter().collect(),
            apart: true,
        }
    }

    /// Every row started when this one did.
    fn first(&self) -> &'a StepMetrics {
        self.all.first().expect("a step has an operation")
    }

    /// Every row at the same time, which the rates of each divide by.
    fn snapshots(&self) -> impl Iterator<Item = (&'a StepMetrics, View)> {
        let now = self.first().started.elapsed();
        self.all.iter().map(move |m| (*m, m.snapshot(now)))
    }

    /// Freeze the whole step once, after all workers have settled.
    pub fn finish(&self) {
        let now = self.first().started.elapsed();
        for metrics in &self.all {
            metrics.freeze(now);
        }
    }
}
