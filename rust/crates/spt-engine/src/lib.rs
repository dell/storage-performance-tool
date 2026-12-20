//! Single-node step executor. Each I/O thread owns its reactor, a fixed
//! number of connections and its own Operation Custody slab.
mod affinity;

use spt_core::AccountedState;
use spt_lifecycle::{CustodyTotals, ShardCustodySlab};
use std::{
    cell::RefCell,
    future::Future,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{
    runtime::Builder,
    sync::watch,
    task::{JoinSet, LocalSet},
};

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub concurrency: usize,
    pub shards: usize,
    pub count: Option<u64>,
    pub duration: Option<Duration>,
    pub rate: f64,
    pub fail_limit: Option<u64>,
    pub drain: Duration,
}

impl Limits {
    /// Normalize and check the same bounds at preflight and at engine admission.
    pub fn validate(&mut self) -> Result<(), String> {
        if self.concurrency == 0
            || self.concurrency > 65536
            || self.shards == 0
            || self.shards > 256
            || !self.rate.is_finite()
            || self.rate < 0.0
            || self.count == Some(0)
            || self.drain > Duration::from_secs(86400)
        {
            return Err("invalid concurrency, worker, count, rate or drain limit".into());
        }
        self.shards = self.shards.min(self.concurrency);
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Stop {
    Exhausted,
    Deadline,
    ByteLimit,
    NoByteProgress,
    FailureLimit,
    Cancelled,
    Error,
}

#[derive(Debug)]
pub struct Report {
    pub stop: Stop,
    pub totals: CustodyTotals,
    pub error: Option<String>,
}

#[derive(Debug)]
pub struct Sample {
    pub bytes: u64,
    pub latency_us: u64,
    pub first_byte_us: Option<u64>,
}

/// A storage error is an attempted operation. A fatal error also stops admission.
pub enum Failure {
    Storage,
    Fatal(String),
}

pub trait Connection {
    fn issue(&mut self, index: u64) -> impl Future<Output = Result<Sample, Failure>>;
}

/// One control-thread observation of successful payload bytes and all
/// completed operations. The latter includes zero-byte and failed operations.
#[derive(Clone, Copy, Debug)]
pub struct ByteProgress {
    pub limit: u64,
    pub bytes: u64,
    pub completed: u64,
}

#[derive(Default)]
struct ProgressGuard {
    bytes: u64,
    completed: u64,
    stalled_since: Option<(Duration, u64)>,
    confirm: bool,
}

impl ProgressGuard {
    // Do not mistake two isolated failures or one torn snapshot for a
    // stream of completions. Wait for more than one full set of lanes
    // after the first observation, then check bytes again on the next sweep.
    fn stalled(&mut self, sample: ByteProgress, now: Duration, lanes: usize) -> bool {
        if sample.bytes != self.bytes {
            *self = Self {
                bytes: sample.bytes,
                completed: sample.completed,
                ..Self::default()
            };
            return false;
        }
        if self.confirm {
            return true;
        }
        if self.completed == sample.completed {
            return false;
        }
        self.completed = sample.completed;
        let (start, first) = *self.stalled_since.get_or_insert((now, sample.completed));
        self.confirm = now - start >= Duration::from_secs(30)
            && sample.completed.saturating_sub(first) > lanes as u64;
        false
    }
}

/// Worker callbacks are monomorphized. The controller alone samples and
/// closes the window. A connection may hold thread-local, non-Send state.
pub trait Workload: Send + Sync + 'static {
    type Client: Connection;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String>;
    fn record(&self, shard: usize, duration_us: u64, sample: Option<&Sample>);
    /// Consult existing counters only for workloads with a byte limit.
    fn byte_progress(&self) -> Option<ByteProgress> {
        None
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String>;
    fn close_window(&self, stop: Stop, in_flight: u64);
}

// Keep updates local to one cache line per worker. A reserved rate permit
// is not yet dispatched and must not arm the scheduling-exhaustion cut.
#[repr(align(128))]
#[derive(Default)]
struct Gauge {
    active: AtomicU64,
    dispatched: AtomicU64,
}

struct State<W> {
    work: Arc<W>,
    limits: Limits,
    next: AtomicU64,
    failures: AtomicU64,
    stopping: AtomicBool,
    gauges: Vec<Gauge>,
    abort: watch::Sender<bool>,
    error: std::sync::Mutex<Option<String>>,
    fatal: AtomicBool,
}

impl<W> State<W> {
    fn fail(&self, message: String) {
        self.error.lock().unwrap().get_or_insert(message);
        self.fatal.store(true, Relaxed);
    }

    fn in_flight(&self) -> u64 {
        self.gauges.iter().map(|s| s.active.load(Relaxed)).sum()
    }

    fn limit_reached(&self) -> bool {
        self.limits
            .fail_limit
            .is_some_and(|limit| self.failures.load(Relaxed) >= limit)
    }
}

async fn lane<W: Workload>(
    state: Arc<State<W>>,
    slab: Rc<RefCell<ShardCustodySlab>>,
    shard: usize,
    mut client: W::Client,
    start: Instant,
) {
    let mut batch = 0u8;
    while !state.stopping.load(Relaxed) && !state.fatal.load(Relaxed) && !state.limit_reached() {
        let index = state.next.fetch_add(1, Relaxed);
        if state.limits.count.is_some_and(|n| index >= n) {
            break;
        }
        if state.limits.rate > 0.0 {
            let seconds = index as f64 / state.limits.rate;
            while seconds > start.elapsed().as_secs_f64() {
                if state.stopping.load(Relaxed)
                    || state.fatal.load(Relaxed)
                    || state.limit_reached()
                {
                    return;
                }
                let wait = (seconds - start.elapsed().as_secs_f64()).clamp(0., 0.02);
                tokio::time::sleep(Duration::from_secs_f64(wait)).await;
            }
        }
        if state.stopping.load(Relaxed) {
            break;
        }
        let handle = {
            let mut tracker = slab.borrow_mut();
            let h = tracker.admit_generated().expect("one slot per lane");
            assert!(tracker.mark_dispatched(h));
            state.gauges[shard]
                .active
                .store(tracker.totals().in_custody, Relaxed);
            state.gauges[shard]
                .dispatched
                .store(tracker.totals().selected, Relaxed);
            h
        };
        let before = Instant::now();
        let result = client.issue(index).await;
        // Zero is reserved for missing timings. Preserve successful
        // sub-microsecond requests in the first histogram bucket.
        let us = before.elapsed().as_micros().max(1) as u64;
        let terminal = if result.is_ok() {
            AccountedState::Accepted
        } else {
            AccountedState::Failed
        };
        {
            let mut tracker = slab.borrow_mut();
            assert!(tracker.complete(handle, terminal));
            state.gauges[shard]
                .active
                .store(tracker.totals().in_custody, Relaxed);
        }
        state.work.record(shard, us, result.as_ref().ok());
        if let Err(cause) = result {
            state.failures.fetch_add(1, Relaxed);
            if let Failure::Fatal(msg) = cause {
                state.fail(msg);
                break;
            }
        }
        // The mock driver and immediately failing connections may never yield.
        batch = batch.wrapping_add(1);
        if batch == 0 {
            tokio::task::yield_now().await;
        }
    }
}

async fn shard<W: Workload>(state: Arc<State<W>>, id: usize, start: Instant) -> CustodyTotals {
    let mut abort = state.abort.subscribe();
    let limits = state.limits;
    let count =
        limits.concurrency / limits.shards + usize::from(id < limits.concurrency % limits.shards);
    let slab = Rc::new(RefCell::new(ShardCustodySlab::with_capacity(count)));
    let mut jobs = JoinSet::new();
    for i in 0..count {
        if state.stopping.load(Relaxed) {
            break;
        }
        match state.work.connect(id, i) {
            Ok(client) => {
                jobs.spawn_local(lane(state.clone(), slab.clone(), id, client, start));
            }
            Err(msg) => {
                state.fail(msg);
                break;
            }
        }
    }
    while !jobs.is_empty() {
        tokio::select! {
            biased;
            _=abort.wait_for(|flag| *flag)=>{jobs.shutdown().await;break;}
            Some(result)=jobs.join_next()=>if result.is_err() { state.fail("I/O task failed".into()); }
        }
    }
    state.gauges[id].active.store(0, Relaxed);
    slab.borrow_mut().finalize_stop()
}

/// Runs a synchronous control loop outside all worker reactors. No stop request
/// clears the slab. An expired drain leaves dispatched work explicitly unresolved.
pub fn run<W: Workload>(
    work: Arc<W>,
    mut limits: Limits,
    cancel: &AtomicBool,
) -> Result<Report, String> {
    limits.validate()?;
    let state = Arc::new(State {
        work,
        limits,
        next: AtomicU64::new(0),
        failures: AtomicU64::new(0),
        stopping: AtomicBool::new(false),
        gauges: (0..limits.shards).map(|_| Gauge::default()).collect(),
        abort: watch::channel(false).0,
        error: std::sync::Mutex::new(None),
        fatal: AtomicBool::new(false),
    });
    let cpus = affinity::allowed_cpus();
    let (tx, rx) = mpsc::channel();
    let start = Instant::now();
    let mut workers = Vec::new();
    for id in 0..limits.shards {
        if cancel.load(Relaxed) {
            break;
        }
        let worker = state.clone();
        let cpu = cpus.get(id % cpus.len().max(1)).copied();
        let tx = tx.clone();
        let result = thread::Builder::new()
            .name(format!("spt-io-{id}"))
            .spawn(move || {
                if let Some(cpu) = cpu {
                    let _ = affinity::pin_current_thread(cpu);
                }
                let runtime = match Builder::new_current_thread().enable_all().build() {
                    Ok(rt) => rt,
                    Err(_) => {
                        worker.fail("cannot create I/O runtime".into());
                        return;
                    }
                };
                let totals = runtime.block_on(LocalSet::new().run_until(shard(worker, id, start)));
                runtime.shutdown_background();
                let _ = tx.send(totals);
            });
        match result {
            Ok(h) => workers.push(h),
            Err(_) => {
                state.fail("cannot start I/O thread".into());
                break;
            }
        }
    }
    drop(tx);
    let mut total = CustodyTotals::default();
    let mut done = 0;
    let mut progress = ProgressGuard::default();
    let mut next_tick = Duration::from_millis(10);
    let stop = loop {
        let elapsed = start.elapsed();
        if state.fatal.load(Relaxed) {
            break Stop::Error;
        }
        if cancel.load(Relaxed) {
            break Stop::Cancelled;
        }
        if state.limit_reached() {
            break Stop::FailureLimit;
        }
        if done == workers.len() {
            break Stop::Exhausted;
        }
        if limits.duration.is_some_and(|d| elapsed >= d) {
            break Stop::Deadline;
        }
        if elapsed >= next_tick {
            if let Some(sample) = state.work.byte_progress() {
                if sample.bytes >= sample.limit {
                    break Stop::ByteLimit;
                }
                if limits.count.is_none()
                    && limits.duration.is_none()
                    && progress.stalled(sample, elapsed, limits.concurrency)
                {
                    // A measured stop condition does not imply lost custody.
                    break Stop::NoByteProgress;
                }
            }
            let exhausted = limits.count.is_some_and(|n| {
                state
                    .gauges
                    .iter()
                    .map(|s| s.dispatched.load(Relaxed))
                    .sum::<u64>()
                    >= n
            });
            if let Err(msg) = state.work.tick(state.in_flight(), exhausted) {
                state.fail(msg);
                break Stop::Error;
            }
            next_tick = elapsed + Duration::from_millis(10);
        }
        let timeout = limits
            .duration
            .map_or(Duration::MAX, |d| d.saturating_sub(elapsed))
            .min(next_tick.saturating_sub(start.elapsed()));
        match rx.recv_timeout(timeout) {
            Ok(part) => {
                total.add_assign(part);
                done += 1;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                state.fail("I/O shard failed".into());
                break Stop::Error;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    };
    state.work.close_window(stop, state.in_flight());
    state.stopping.store(true, Relaxed);
    let until = Instant::now() + limits.drain;
    while done < workers.len() {
        match rx.recv_timeout(until.saturating_duration_since(Instant::now())) {
            Ok(part) => {
                total.add_assign(part);
                done += 1;
            }
            Err(_) => {
                state.abort.send_replace(true);
                break;
            }
        }
    }
    for worker in workers {
        if worker.join().is_err() {
            state.fail("I/O thread panicked".into());
        }
    }
    for part in rx {
        total.add_assign(part);
    }
    let error = state.error.lock().unwrap().take();
    Ok(Report {
        stop,
        totals: total,
        error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_requires_completed_work_and_resets_on_progress() {
        let mut guard = ProgressGuard::default();
        let mut stalled = |completed, bytes, at| {
            guard.stalled(
                ByteProgress {
                    limit: 1024,
                    bytes,
                    completed,
                },
                Duration::from_secs(at),
                1,
            )
        };
        assert!(!stalled(1, 0, 1));
        assert!(!stalled(1, 0, 35));
        assert!(!stalled(2, 100, 40));
        assert!(!stalled(3, 100, 41));
        assert!(!stalled(4, 100, 70));
        assert!(!stalled(5, 100, 71));
        // A byte increase on the confirmation sweep cancels the stop.
        assert!(!stalled(5, 120, 72));
        assert!(!stalled(6, 120, 73));
        assert!(!stalled(7, 120, 110));
        assert!(!stalled(7, 120, 111));
        assert!(!stalled(8, 120, 112));
        assert!(stalled(8, 120, 113));
    }
}
