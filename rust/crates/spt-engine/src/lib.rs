//! Single-node step executor. Each I/O thread owns its reactor, a fixed
//! number of connections and its own Operation Custody slab.
mod affinity;

use spt_core::{AccountedState, Signals};
use spt_lifecycle::{OpHandle, ShardCustodySlab};
use std::{
    cell::RefCell,
    future::Future,
    rc::Rc,
    sync::{
        Arc, LazyLock, OnceLock,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed},
        },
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
    /// Number of failures permitted before the next failure requests a stop.
    pub fail_limit: Option<u64>,
    pub drain: Duration,
    /// Whether the step may end with operations that are not over after that.
    pub leaves: bool,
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

pub use spt_core::Stop;
pub use spt_lifecycle::CustodyTotals;

#[derive(Debug)]
pub struct Report {
    pub stop: Stop,
    pub totals: CustodyTotals,
    /// How many of the unresolved operations the stop has ended between two
    /// requests, so that none is without an answer. All of them if the step
    /// [leaves](Limits::leaves) them.
    pub cut: u64,
    pub error: Option<String>,
}

impl Report {
    /// Of a load without any work.
    pub fn idle() -> Self {
        Self {
            stop: Stop::Exhausted,
            totals: CustodyTotals::default(),
            cut: 0,
            error: None,
        }
    }

    /// Whether every operation has ended, as far as it could.
    pub fn is_reconciled(&self) -> bool {
        self.totals.is_losslessly_accounted() && self.totals.unresolved == self.cut
    }

    /// Whether nothing has gone wrong until the scenario stopped it, so that
    /// it may have done nothing.
    pub fn is_cut_short(&self) -> bool {
        self.stop == Stop::Script && self.totals.failed == 0
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub bytes: u64,
    pub latency_us: u64,
    pub first_byte_us: Option<u64>,
}

/// A storage error is an attempted operation. A fatal error also stops admission.
pub enum Failure {
    Storage,
    /// Likewise, for a reason that may not last. A client that tries it again
    /// asks for this. To the engine, it is the same.
    Passing(String),
    Fatal(String),
}

pub trait Connection {
    /// Only objects that take several requests each have their operations
    /// shared by all lanes of a step. This and [Self::work] take the place of
    /// the whole loop of a lane, and are compiled out of all others.
    const SHARES: bool = false;

    /// Do a lane's part of the work until the step stops or nothing is left.
    /// Neither the time nor the result of an operation is recorded for it, and
    /// it has to keep to the rate limit itself.
    fn work(&mut self, _desk: Desk<'_>) -> impl Future<Output = ()> {
        std::future::ready(())
    }

    /// Only the NIC-set route and the selection of an endpoint for each request
    /// defer the claim until acquisition. These hooks are compiled out of the
    /// ordinary driver loop.
    const DEFER_CLAIM: bool = false;

    /// With a deferred claim, whether the time of an operation begins with it,
    /// and not already with [Self::prepare].
    const TIME_FROM_CLAIM: bool = false;

    /// Only the sub-loads of a step, which wait for each other, and ranged
    /// reads use [Self::admit]. This too is compiled out of the other loops.
    const WAITS: bool = false;

    /// Wait until the next operation may start, for as long as the step is
    /// not stopping. The result takes the place of `index`, and None ends the
    /// lane. The operation is not selected yet, and the rate limit counts from
    /// the first one that is admitted.
    fn admit(&mut self, index: u64) -> impl Future<Output = Option<u64>> {
        std::future::ready(Some(index))
    }

    /// Secure the work of the next operation before it is claimed. `false`
    /// ends the lane. Only for steps that do not know in advance how many
    /// operations they have. This can be called several times for one.
    #[inline(always)]
    fn ready(&mut self) -> bool {
        true
    }

    /// Check route availability before reserving an item or starting its
    /// duration clock. A reservation can be dropped without an attempt.
    fn try_acquire(&mut self) -> bool {
        true
    }

    /// May wait for preparation and a connection. Must not send the request.
    fn prepare(&mut self, _index: u64) -> impl Future<Output = Result<(), Failure>> {
        std::future::ready(Ok(()))
    }
    /// The captured operation was claimed, including a setup failure.
    fn claimed(&mut self) {}
    /// Called for completed claims. Dropped clients own their pending attempt.
    fn settled(&mut self, _result: Option<&Sample>) {}

    fn issue(&mut self, index: u64) -> impl Future<Output = Result<Sample, Failure>>;

    /// Whether the operation that was dropped in [Self::issue] had failed
    /// before that, and only waited. Otherwise nobody knows how it ended. Only
    /// used with [Self::WAITS], but without a default, which a client around
    /// another one could take for its own.
    fn has_failed(&mut self) -> bool;

    /// When the operation that has just ended began, if that was later than
    /// the engine thinks. Only used with [Self::WAITS].
    fn began(&self) -> Option<Instant> {
        None
    }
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
    /// A wrapper must forward this, or it silently disables the limit.
    fn byte_progress(&self) -> Option<ByteProgress>;
    /// Whether too much has failed by a rule of its own, beside the limit of
    /// failed operations. A wrapper must forward this too.
    fn gives_up(&self) -> bool;
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String>;
    fn close_window(&self, stop: Stop, in_flight: u64);
}

// Keep updates local to one cache line per worker. A reserved rate permit
// is not yet dispatched and must not arm the scheduling-exhaustion cut.
#[repr(align(128))]
#[derive(Default)]
struct Gauge {
    // Only this shard and the manager ever contend. Ordinary lanes never
    // take the guard. Keep it in the shard's existing padded cache line.
    admission: std::sync::Mutex<()>,
    active: AtomicU64,
    dispatched: AtomicU64,
    /// Only for [Connection::SHARES], instead of a slab.
    shared: Shared,
}

/// Operations of which no lane has the custody alone.
#[derive(Default)]
struct Shared {
    selected: AtomicU64,
    accepted: AtomicU64,
    failed: AtomicU64,
    cut: AtomicU64,
}

/// Longer than any step.
const NEVER: Duration = Duration::from_secs(1 << 32);

/// What the lanes of [Connection::SHARES] need from the engine. Each shard has
/// its own counters, whichever lane started an operation.
#[derive(Clone, Copy)]
pub struct Desk<'a> {
    limits: &'a Limits,
    start: Instant,
    paced: &'a (OnceLock<Instant>, AtomicU64),
    next: &'a AtomicU64,
    failures: &'a AtomicU64,
    stopping: &'a AtomicBool,
    fatal: &'a AtomicBool,
    error: &'a std::sync::Mutex<Option<String>>,
    wake: &'a watch::Sender<bool>,
    gauge: &'a Gauge,
}

impl Desk<'_> {
    /// The index of another operation, if the step has one.
    pub fn next(&self) -> Option<u64> {
        let index = self.next.fetch_add(1, Relaxed);
        self.limits.count.is_none_or(|n| index < n).then_some(index)
    }

    /// When the operation with this index may start, if the step has a rate. It
    /// counts from the first one that `waited` for another load, if they do.
    pub fn due(&self, index: u64, waited: bool) -> Option<Instant> {
        if self.limits.rate <= 0. {
            return None;
        }
        let (since, turn) = match waited {
            true => (
                *self.paced.0.get_or_init(Instant::now),
                self.paced.1.fetch_add(1, Relaxed),
            ),
            false => (self.start, index),
        };
        let wait = (turn as f64 / self.limits.rate).min(NEVER.as_secs_f64());
        Some(since + Duration::from_secs_f64(wait))
    }

    /// Whether nothing new may start.
    pub fn is_closing(&self) -> bool {
        self.stopping.load(Relaxed)
            || self.fatal.load(Relaxed)
            || exceeds(self.limits, self.failures)
    }

    /// Wait until the step stops.
    pub async fn closing(&self) {
        let mut wake = self.wake.subscribe();
        let _ = wake.wait_for(|stops| *stops).await;
    }

    /// Start an operation with its first request. `false` if the step stops.
    pub fn begin(&self) -> bool {
        let begun = self.enter();
        if begun {
            self.gauge.shared.selected.fetch_add(1, Relaxed);
        }
        begun
    }

    /// Send another request. `false` if the step stops.
    pub fn enter(&self) -> bool {
        // As for other deferred claims, none is missing in the last look at
        // those in flight.
        let _gate = self.gauge.admission.lock().unwrap();
        let goes_on = !self.stopping.load(Relaxed);
        if goes_on {
            self.enter_late();
        }
        goes_on
    }

    /// Send one that ends an operation, also if the step stops.
    pub fn enter_late(&self) {
        self.gauge.active.fetch_add(1, Relaxed);
    }

    /// The request has ended.
    pub fn leave(&self) {
        self.gauge.active.fetch_sub(1, Relaxed);
    }

    /// The last request with data of an operation goes out. The step has
    /// nothing more to send once all its operations got there.
    pub fn exhaust(&self) {
        self.gauge.dispatched.fetch_add(1, Relaxed);
    }

    /// An operation has ended.
    pub fn end(&self, succeeded: bool) {
        let shared = &self.gauge.shared;
        if succeeded {
            shared.accepted.fetch_add(1, Relaxed);
        } else {
            shared.failed.fetch_add(1, Relaxed);
            self.failures.fetch_add(1, Relaxed);
        }
    }

    /// The step stops in the middle of an operation, of which no request is
    /// without an answer.
    pub fn cut(&self) {
        self.gauge.shared.cut.fetch_add(1, Relaxed);
    }

    /// Stop the step because of an error.
    pub fn fail(&self, message: String) {
        self.error.lock().unwrap().get_or_insert(message);
        self.fatal.store(true, Relaxed);
    }
}

fn exceeds(limits: &Limits, failures: &AtomicU64) -> bool {
    limits
        .fail_limit
        .is_some_and(|limit| failures.load(Relaxed) > limit)
}

struct State<W> {
    work: Arc<W>,
    limits: Limits,
    next: AtomicU64,
    /// When an operation was first admitted, and how many have been since.
    /// Only for clients that wait.
    paced: (OnceLock<Instant>, AtomicU64),
    failures: AtomicU64,
    stopping: AtomicBool,
    gauges: Vec<Gauge>,
    admission: Option<watch::Sender<bool>>,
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
        exceeds(&self.limits, &self.failures)
    }

    fn desk(&self, shard: usize, start: Instant) -> Desk<'_> {
        Desk {
            limits: &self.limits,
            start,
            paced: &self.paced,
            next: &self.next,
            failures: &self.failures,
            stopping: &self.stopping,
            fatal: &self.fatal,
            error: &self.error,
            wake: self.admission.as_ref().expect("deferred admission"),
            gauge: &self.gauges[shard],
        }
    }

    /// What became of the operations that the lanes shared, and how many of
    /// them the stop has cut. Only once all lanes have ended.
    fn shared(&self) -> (CustodyTotals, u64) {
        let sum = |count: fn(&Shared) -> &AtomicU64| {
            let counts = self.gauges.iter().map(|g| count(&g.shared).load(Relaxed));
            counts.sum::<u64>()
        };
        let (selected, accepted) = (sum(|s| &s.selected), sum(|s| &s.accepted));
        let failed = sum(|s| &s.failed);
        let totals = CustodyTotals {
            selected,
            accepted,
            failed,
            unresolved: selected - accepted - failed,
            ..CustodyTotals::default()
        };
        (totals, sum(|s| &s.cut))
    }
}

/// The client of a lane and its current operation. If the drain ends while
/// that only waits, this still says that it has failed.
struct Held<W: Workload> {
    client: W::Client,
    state: Arc<State<W>>,
    slab: Rc<RefCell<ShardCustodySlab>>,
    shard: usize,
    /// Only with [Connection::WAITS].
    current: Option<(OpHandle, Instant)>,
}

impl<W: Workload> Drop for Held<W> {
    fn drop(&mut self) {
        if let Some((handle, before)) = self.current.take()
            && self.client.has_failed()
        {
            let mut tracker = self.slab.borrow_mut();
            assert!(tracker.complete(handle, AccountedState::Failed));
            self.state.work.record(self.shard, elapsed_us(before), None);
        }
    }
}

/// Zero is reserved for missing timings. Preserve successful sub-microsecond
/// requests in the first histogram bucket.
#[inline(always)]
fn elapsed_us(since: Instant) -> u64 {
    since.elapsed().as_micros().max(1) as u64
}

async fn lane<W: Workload>(
    state: Arc<State<W>>,
    slab: Rc<RefCell<ShardCustodySlab>>,
    shard: usize,
    client: W::Client,
    start: Instant,
) {
    let mut held = Held {
        client,
        state: state.clone(),
        slab: slab.clone(),
        shard,
        current: None,
    };
    let Held {
        client, current, ..
    } = &mut held;
    if W::Client::SHARES {
        client.work(state.desk(shard, start)).await;
        return;
    }
    let mut batch = 0u8;
    // Register at most one waiter per lane, only if something blocks.
    // The receiver must subscribe before the first admission check.
    let mut receiver = state.admission.as_ref().map(watch::Sender::subscribe);
    let mut closing = std::pin::pin!(async {
        let _ = receiver
            .as_mut()
            .expect("deferred admission")
            .changed()
            .await;
    });
    while !state.stopping.load(Relaxed) && !state.fatal.load(Relaxed) && !state.limit_reached() {
        if !client.ready() {
            break;
        }
        if W::Client::DEFER_CLAIM && !client.try_acquire() {
            // Other lanes can still consume the remaining count. Recheck
            // the entire share and stop conditions at the manager cadence.
            if state
                .limits
                .count
                .is_some_and(|n| state.next.load(Relaxed) >= n)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        }
        let mut index = state.next.fetch_add(1, Relaxed);
        if state.limits.count.is_some_and(|n| index >= n) {
            break;
        }
        let (mut turn, mut since) = (index, start);
        if W::Client::WAITS {
            let admitted = tokio::select! {
                biased;
                _=&mut closing=>None,
                admitted=client.admit(index)=>admitted,
            };
            let Some(admitted) = admitted else {
                break;
            };
            index = admitted;
            since = *state.paced.0.get_or_init(Instant::now);
            turn = state.paced.1.fetch_add(1, Relaxed);
        }
        if state.limits.rate > 0.0 {
            let seconds = turn as f64 / state.limits.rate;
            while seconds > since.elapsed().as_secs_f64() {
                // Others can also have found out that nothing is left.
                if state.stopping.load(Relaxed)
                    || state.fatal.load(Relaxed)
                    || state.limit_reached()
                    || !client.ready()
                {
                    return;
                }
                let wait = (seconds - since.elapsed().as_secs_f64()).clamp(0., 0.02);
                tokio::time::sleep(Duration::from_secs_f64(wait)).await;
            }
        }
        if state.stopping.load(Relaxed) {
            break;
        }
        let (handle, prepared, mut before) = if W::Client::DEFER_CLAIM {
            let gauge = &state.gauges[shard];
            let handle = {
                let _gate = gauge.admission.lock().unwrap();
                if state.stopping.load(Relaxed) {
                    break;
                }
                let mut tracker = slab.borrow_mut();
                let h = tracker.admit_generated().expect("one slot per lane");
                assert!(tracker.mark_driver_queued(h));
                h
            };
            let mut before = Instant::now();
            let prepared = tokio::select! {
                biased;
                ready=client.prepare(index)=>ready,
                _=&mut closing=>break,
            };
            // Fence the generation and in-flight publication together.
            // Never hold the guard over payload work, signing or I/O.
            {
                let _gate = gauge.admission.lock().unwrap();
                if state.stopping.load(Relaxed) {
                    break;
                }
                assert!(slab.borrow_mut().mark_dispatched(handle));
                // Publish the claim before stop can take its in-flight cut.
                // Only this shard writes these counters.
                gauge.active.store(gauge.active.load(Relaxed) + 1, Relaxed);
                gauge
                    .dispatched
                    .store(gauge.dispatched.load(Relaxed) + 1, Relaxed);
            }
            client.claimed();
            if W::Client::TIME_FROM_CLAIM {
                before = Instant::now();
            }
            (handle, prepared, before)
        } else {
            // The close of the window may have woken a lane before the step
            // says that it stops.
            let gate = &state.gauges[shard].admission;
            let _gate = W::Client::WAITS.then(|| gate.lock().unwrap());
            if W::Client::WAITS && state.stopping.load(Relaxed) {
                break;
            }
            let mut tracker = slab.borrow_mut();
            let h = tracker.admit_generated().expect("one slot per lane");
            assert!(tracker.mark_dispatched(h));
            state.gauges[shard]
                .active
                .store(tracker.totals().in_custody, Relaxed);
            state.gauges[shard]
                .dispatched
                .store(tracker.totals().selected, Relaxed);
            (h, Ok(()), Instant::now())
        };
        if W::Client::WAITS {
            *current = Some((handle, before));
        }
        let result = match prepared {
            Ok(()) => client.issue(index).await,
            Err(error) => Err(error),
        };
        if W::Client::WAITS {
            *current = None;
            before = client.began().unwrap_or(before);
        }
        let us = elapsed_us(before);
        let terminal = if result.is_ok() {
            AccountedState::Accepted
        } else {
            AccountedState::Failed
        };
        {
            let mut tracker = slab.borrow_mut();
            assert!(tracker.complete(handle, terminal));
            let active = &state.gauges[shard].active;
            if W::Client::DEFER_CLAIM {
                active.store(active.load(Relaxed) - 1, Relaxed);
            } else {
                active.store(tracker.totals().in_custody, Relaxed);
            }
        }
        if W::Client::DEFER_CLAIM {
            client.settled(result.as_ref().ok());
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
            _=abort.wait_for(|flag| *flag)=>{
                jobs.shutdown().await;
                break;
            }
            Some(result)=jobs.join_next()=>if result.is_err() { state.fail("I/O task failed".into()); }
        }
    }
    state.gauges[id].active.store(0, Relaxed);
    slab.borrow_mut().finalize_stop()
}

/// How others can end a load, and what it has to know of them.
#[derive(Clone, Copy)]
pub struct Control<'a> {
    /// Ends it as a failure.
    pub cancel: &'a AtomicBool,
    /// End it like its time limit.
    pub signals: &'a Signals,
    /// How many threads the other loads have on the first processors.
    pub taken: usize,
}

impl<'a> Control<'a> {
    /// Of a load at the same time as others with `more` threads.
    pub fn beside(self, more: usize) -> Self {
        let taken = self.taken + more;
        Self { taken, ..self }
    }
}

impl<'a> From<&'a AtomicBool> for Control<'a> {
    fn from(cancel: &'a AtomicBool) -> Self {
        static NOBODY: LazyLock<Signals> = LazyLock::new(Signals::default);
        Self {
            cancel,
            signals: &NOBODY,
            taken: 0,
        }
    }
}

impl<'a> From<&'a Arc<AtomicBool>> for Control<'a> {
    fn from(cancel: &'a Arc<AtomicBool>) -> Self {
        Self::from(&**cancel)
    }
}

/// Runs a synchronous control loop outside all worker reactors. No stop request
/// clears the slab. An expired drain leaves dispatched work explicitly unresolved.
pub fn run<'a, W: Workload>(
    work: Arc<W>,
    mut limits: Limits,
    control: impl Into<Control<'a>>,
) -> Result<Report, String> {
    let Control {
        cancel,
        signals,
        taken,
    } = control.into();
    limits.validate()?;
    let state = Arc::new(State {
        work,
        limits,
        next: AtomicU64::new(0),
        paced: Default::default(),
        failures: AtomicU64::new(0),
        stopping: AtomicBool::new(false),
        gauges: (0..limits.shards).map(|_| Gauge::default()).collect(),
        admission: (W::Client::DEFER_CLAIM || W::Client::WAITS || W::Client::SHARES)
            .then(|| watch::channel(false).0),
        abort: watch::channel(false).0,
        error: std::sync::Mutex::new(None),
        fatal: AtomicBool::new(false),
    });
    let cpus: Arc<[usize]> = affinity::allowed_cpus().into();
    let (tx, rx) = mpsc::channel();
    let start = Instant::now();
    let mut workers = Vec::new();
    for id in 0..limits.shards {
        if cancel.load(Relaxed) {
            break;
        }
        let worker = state.clone();
        let cpu = cpus.get((taken + id) % cpus.len().max(1)).copied();
        let tx = tx.clone();
        let cpus = cpus.clone();
        let result = thread::Builder::new()
            .name(format!("spt-io-{id}"))
            .spawn(move || {
                if let Some(cpu) = cpu {
                    let _ = affinity::pin_current_thread(cpu);
                }
                let mut runtime = Builder::new_current_thread();
                // Calls that block have threads of their own, as many as there
                // can be operations. They start with the CPU of this one.
                runtime
                    .enable_all()
                    .max_blocking_threads(worker.limits.concurrency.max(512))
                    .on_thread_start(move || {
                        let _ = affinity::keep_current_thread(&cpus);
                    });
                let runtime = match runtime.build() {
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
    signals.begin();
    let mut total = CustodyTotals::default();
    let mut done = 0;
    let mut progress = ProgressGuard::default();
    let mut next_tick = Duration::from_millis(10);
    let stop = loop {
        let elapsed = start.elapsed();
        if state.fatal.load(Relaxed) {
            break Stop::Error;
        }
        // Whoever sets it can say why before that.
        if cancel.load(Acquire) {
            break Stop::Cancelled;
        }
        if state.limit_reached() || state.work.gives_up() {
            break Stop::FailureLimit;
        }
        if done == workers.len() {
            break Stop::Exhausted;
        }
        if limits.duration.is_some_and(|d| elapsed >= d) {
            break Stop::Deadline;
        }
        if signals.leave().is_some() {
            break Stop::Script;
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
    if let Some(wake) = &state.admission {
        // Keep the steady cut before admission closes. A lane finishing
        // during the cut cannot admit a fresh operation or claim a wait.
        let guards: Vec<_> = state
            .gauges
            .iter()
            .map(|g| g.admission.lock().unwrap())
            .collect();
        state.work.close_window(stop, state.in_flight());
        state.stopping.store(true, Relaxed);
        drop(guards);
        wake.send_replace(true);
    } else {
        state.work.close_window(stop, state.in_flight());
        state.stopping.store(true, Relaxed);
    }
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
    let (shared, cut) = state.shared();
    total.add_assign(shared);
    let cut = match limits.leaves {
        true => total.unresolved,
        false => cut,
    };
    let error = state.error.lock().unwrap().take();
    Ok(Report {
        stop,
        totals: total,
        cut,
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
        // Enough completions, but only 29 seconds. Must not confirm.
        assert!(!stalled(5, 100, 70));
        assert!(!stalled(6, 100, 71));
        // A byte increase on the confirmation sweep cancels the stop.
        assert!(!stalled(6, 120, 72));
        assert!(!stalled(7, 120, 73));
        assert!(!stalled(8, 120, 110));
        assert!(!stalled(8, 120, 111));
        assert!(!stalled(9, 120, 112));
        assert!(stalled(9, 120, 113));
    }
}
