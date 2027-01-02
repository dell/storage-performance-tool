//! Steps that measure each of several buckets too. Every operation is recorded
//! twice then, and all others do nothing for it. The same goes for steps that
//! write down their operations.
use super::{Step, listed_name, record};
use spt_core::OpType;
use spt_engine::{
    ByteProgress, Connection, Control, Failure, Limits, Report, Sample, Stop, Workload,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::time::Instant;

/// A lane that knows its object.
pub(crate) trait Located: Connection {
    /// The request path of the object of the last operation.
    fn path(&self) -> &str;
}

/// The place of the bucket of what settled last on a shard.
#[derive(Default)]
#[repr(align(128))]
struct Last(AtomicUsize);

struct Sorting<W> {
    work: Arc<W>,
    step: Arc<Step>,
    last: Arc<[Last]>,
    writes: bool,
}

struct Lane<C> {
    lane: C,
    step: Arc<Step>,
    last: Arc<[Last]>,
    shard: usize,
    /// Nobody else has a row for the trace of the step, as there is no request.
    writes: bool,
}

impl<C: Located> Lane<C> {
    fn write(&self, began: Instant, result: Option<&Sample>) {
        let plan = &self.step.plan;
        let mixed = plan.mix.as_ref();
        let op = mixed.map_or(plan.op, |mix| mix.operations()[mix.settled(self.shard)]);
        let path = listed_name(self.lane.path(), plan.mock_root.as_deref());
        let size = result.map(|sample| sample.bytes);
        plan.traces.local(op, path, Some(began), size);
    }

    /// The engine records the operation next, on the same thread.
    fn sort(&self) {
        if let Some(buckets) = self.step.metrics.buckets() {
            let place = buckets.place(self.lane.path());
            self.last[self.shard].0.store(place, Relaxed);
        }
    }
}

impl<C: Located> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = C::WAITS;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        self.lane.admit(index).await
    }

    fn ready(&mut self) -> bool {
        self.lane.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.lane.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        let result = self.lane.prepare(index).await;
        if result.is_err() {
            self.sort();
        }
        result
    }

    fn claimed(&mut self) {
        self.lane.claimed();
    }

    fn settled(&mut self, result: Option<&Sample>) {
        self.lane.settled(result);
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let began = self.writes.then(Instant::now);
        let result = self.lane.issue(index).await;
        self.sort();
        if let Some(began) = began {
            self.write(began, result.as_ref().ok());
        }
        result
    }

    fn has_failed(&mut self) -> bool {
        let failed = self.lane.has_failed();
        if failed {
            self.sort();
        }
        failed
    }

    fn began(&self) -> Option<Instant> {
        self.lane.began()
    }
}

impl<W: Workload<Client: Located>> Workload for Sorting<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            lane: self.work.connect(shard, lane)?,
            step: self.step.clone(),
            last: self.last.clone(),
            shard,
            writes: self.writes,
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.work.record(shard, duration, result);
        self.step.plan.traces.time(duration, result);
        if let Some(buckets) = self.step.settled_operation(shard).buckets() {
            let place = self.last[shard].0.load(Relaxed);
            let result = result.copied();
            buckets.add(place, shard, move |meters, shard| {
                record(meters, shard, duration, result.as_ref());
            });
        }
    }
    fn byte_progress(&self) -> Option<ByteProgress> {
        self.work.byte_progress()
    }
    fn gives_up(&self) -> bool {
        self.work.gives_up()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.work.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.work.close_window(stop, in_flight);
    }
}

/// Do the `work` of `step`.
pub(crate) fn run<W: Workload<Client: Located>>(
    step: &Arc<Step>,
    work: Arc<W>,
    limits: Limits,
    control: Control,
) -> Result<Report, String> {
    let plan = &step.plan;
    if step.metrics.buckets().is_none() && plan.traces.is_empty() {
        return spt_engine::run(work, limits, control);
    }
    let asks = step.client.is_some() || step.paths.is_some() || plan.files.is_some();
    let work = Sorting {
        writes: plan.traces.operations.is_some() && (plan.op == OpType::Noop || !asks),
        work,
        step: step.clone(),
        last: (0..limits.shards).map(|_| Last::default()).collect(),
    };
    spt_engine::run(Arc::new(work), limits, control)
}
