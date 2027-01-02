//! One ordered step at a time per worker. Only the session supervisor can
//! enqueue calls. The transfer, preparation and engine never run on it.
mod files;
mod transfer;
pub use files::Finished;

use super::wire::{Enough, Phase, StepReply, StepRequest, step_request::Action};
use crate::inventory::Inventory;
use spt_core::{Leave, Signals, StepKind};
use std::time::{Duration, Instant};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{Builder, JoinHandle},
};
use tokio::sync::{mpsc, oneshot};
use tonic::Status;
use transfer::Transfer;

pub(super) type Call = (StepRequest, oneshot::Sender<Result<StepReply, Status>>);

/// Private, resolved settings and held data. No path or script is accepted.
pub struct LoadInput {
    pub config: spt_config::Config,
    pub inventory: Option<Inventory>,
    /// The objects that a mixed step deletes before those it creates.
    pub deletes: Option<Inventory>,
    /// Whether the controller wants a list of the finished objects.
    pub output: bool,
}

impl LoadInput {
    pub fn new(config: spt_config::Config) -> Self {
        Self {
            config,
            inventory: None,
            deletes: None,
            output: false,
        }
    }

    /// Whether no object was left for this load.
    pub fn is_empty(&self) -> bool {
        let empty = |list: &Inventory| list.description().rows == 0;
        self.inventory.as_ref().is_some_and(empty)
    }
}

/// What a participant gets of a step.
pub struct StepInput {
    pub kind: StepKind,
    /// One, unless the step has several.
    pub loads: Vec<LoadInput>,
    /// How many threads the steps at the same time have on the first
    /// processors of each participant.
    pub taken: usize,
}

impl StepInput {
    /// Whether the participant has nothing to do, since no object was left
    /// for it. A mixed step has its operations in any case, and the later
    /// loads of a pipeline live on the first.
    pub fn idle(&self) -> bool {
        match self.kind {
            StepKind::Mixed => false,
            StepKind::Pipeline => self.loads.first().is_some_and(LoadInput::is_empty),
            _ => self.loads.iter().all(LoadInput::is_empty),
        }
    }
}

/// One replaceable, provisional cut for a single step. Polling never
/// blocks the engine on a slow controller and consumes each cut once.
#[derive(Clone, Default)]
pub struct Progress(Arc<Report>);

type Details = dyn Fn() -> Vec<u8> + Send + Sync;

#[derive(Default)]
struct Report {
    cut: std::sync::Mutex<Vec<u8>>,
    details: std::sync::Mutex<Option<Box<Details>>>,
    enough: AtomicBool,
    signals: Signals,
}

impl Progress {
    pub fn publish(&self, bytes: Vec<u8>) {
        if bytes.len() as u64 <= spt_core::WORKER_STATISTICS_LIMIT {
            *self.0.cut.lock().unwrap() = bytes;
        }
    }

    /// Have every poll from now on ask for these `details`, which must not
    /// block. The one after the end of the step does too.
    pub fn explain(&self, details: impl Fn() -> Vec<u8> + Send + Sync + 'static) {
        *self.0.details.lock().unwrap() = Some(Box::new(details));
    }

    /// Whether the controller wants the step to end like at its own limit.
    pub fn is_enough(&self) -> bool {
        self.0.enough.load(Ordering::Relaxed)
    }

    /// What the scenario of the controller wants.
    pub fn signals(&self) -> &Signals {
        &self.0.signals
    }

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.cut.lock().unwrap())
    }

    fn details(&self) -> Vec<u8> {
        let details = self.0.details.lock().unwrap();
        let mut details = details
            .as_ref()
            .map(|details| details())
            .unwrap_or_default();
        if details.len() > super::DETAILS_LIMIT {
            details.clear();
        }
        details
    }
}

/// Running a prepared step consumes it. Implementations must observe stop
/// during both preparation and execution, and return only after drain.
pub trait Prepared: Send + 'static {
    /// Whole seconds the engine can spend resolving in-flight operations.
    /// Steps without an engine use the supervisor's original deadline.
    fn operation_wait(&self) -> Option<u64> {
        None
    }

    /// Optional setup after the fleet validates all inputs. Only the
    /// first participant may provision a missing target. Its controller gets
    /// the `report` in any case, unless that is too long.
    fn setup(self, _provision: bool, _stop: &AtomicBool, _report: &mut Vec<u8>) -> Option<Self>
    where
        Self: Sized,
    {
        Some(self)
    }

    /// Change what the step may change on its targets, once the setup of every
    /// participant has found them. The `report` is as before.
    fn adjust(self, _stop: &AtomicBool, _report: &mut Vec<u8>) -> Option<Self>
    where
        Self: Sized,
    {
        Some(self)
    }

    /// Look for what the step needs. All participants do this at once, after
    /// the setup of each.
    fn validate(self, _stop: &AtomicBool) -> Option<Self>
    where
        Self: Sized,
    {
        Some(self)
    }

    /// How much of that is missing. Then no participant does its work.
    fn missing(&self) -> u64 {
        0
    }

    fn progress(&self) -> Option<Progress> {
        None
    }

    fn execute(self, stop: &AtomicBool) -> Finished;

    /// Do no work, since a participant misses something, and only report.
    fn withhold(self, _stop: &AtomicBool) -> Finished
    where
        Self: Sized,
    {
        Finished::new(false)
    }
}

// Allow time to observe the stop, join shards and close terminal files.
pub(crate) fn engine_drain(seconds: u64) -> Duration {
    Duration::from_secs(seconds.min(86400) + 5)
}

type Inspector = fn(super::InspectNics) -> Option<Vec<u8>>;

pub struct Steps {
    inspector: Option<Inspector>,
    corrupt: fn() -> u64,
    report: Arc<Mutex<Vec<u8>>>,
    drain_seconds: Arc<AtomicU64>,
    requests: mpsc::Receiver<Call>,
    stop: Arc<AtomicBool>,
}

enum State<T> {
    Empty,
    Receiving(Box<Transfer>),
    Preparing(JoinHandle<Option<T>>, Ready, Arc<AtomicBool>),
    Prepared(T, Ready),
    Running(JoinHandle<Option<Finished>>, Arc<AtomicBool>),
    Finished(Box<Finished>),
    Rejected,
}

/// What a prepared step has behind it, in this order.
#[derive(Clone, Copy, PartialEq, PartialOrd)]
enum Ready {
    Admitted,
    SetUp,
    Adjusted,
    Validated,
}

impl Steps {
    #[cfg(test)]
    pub(super) fn has_request(&self) -> bool {
        !self.requests.is_empty()
    }

    pub(super) fn new(
        requests: mpsc::Receiver<Call>,
        stop: Arc<AtomicBool>,
        drain_seconds: Arc<AtomicU64>,
    ) -> Self {
        Self {
            inspector: None,
            corrupt: || 0,
            report: Arc::default(),
            requests,
            stop,
            drain_seconds,
        }
    }

    /// Allow a single read-only inventory request instead of a workload.
    /// Runs on the dispatch thread so a stalled lookup cannot stall the lease.
    pub fn with_inspector(mut self, inspector: Inspector) -> Self {
        self.inspector = Some(inspector);
        self
    }

    /// Every reply has the number of corrupt objects found so far. The
    /// controller then knows it even if no evidence file can follow.
    pub fn with_corrupt(mut self, count: fn() -> u64) -> Self {
        self.corrupt = count;
        self
    }

    /// What the controller gets with the next setup, or if there is no step.
    /// Preparation can say here why it fails.
    pub fn report(&self) -> Arc<Mutex<Vec<u8>>> {
        self.report.clone()
    }

    /// Serve until the session ends, including the time between steps.
    /// A rejected transfer or preparation requires a new session.
    pub async fn run<T: Prepared>(
        self,
        inventory_budget: u64,
        prepare: impl Fn(StepInput, &AtomicBool) -> Option<T> + Send + Sync + 'static,
    ) {
        // The runtime waits for its blocking pool on drop. A stuck driver must
        // not keep the process alive beyond the supervisor's drain deadline.
        let (done, drained) = oneshot::channel();
        Builder::new()
            .name("spt-dispatch".into())
            .spawn(move || {
                self.dispatch(inventory_budget, Arc::new(prepare));
                let _ = done.send(());
            })
            .expect("cannot start worker dispatcher");
        drained.await.expect("worker dispatcher failed");
    }

    fn dispatch<T: Prepared>(
        mut self,
        budget: u64,
        prepare: Arc<impl Fn(StepInput, &AtomicBool) -> Option<T> + Send + Sync + 'static>,
    ) {
        let mut inspected = false;
        let mut ordinal = 1u64;
        let mut state: State<T> = State::Empty;
        let mut progress = None;
        let report = self.report.clone();
        while let Some((request, reply)) = self.requests.blocking_recv() {
            if self.stop.load(Ordering::Acquire) || reply.is_closed() {
                break;
            }
            let step = request.step;
            let poll = matches!(request.action, Some(Action::Poll(_)));
            if matches!(request.action, Some(Action::Start(_) | Action::Withhold(_)))
                && let State::Prepared(step, _) = &state
            {
                progress = step.progress();
            }
            let mut nic_report = Vec::new();
            let phase = match request.action {
                Some(Action::InspectNics(input))
                    if !inspected && step == 1 && ordinal == 1 && matches!(state, State::Empty) =>
                {
                    inspected = true;
                    self.inspector.map(|inspect| {
                        nic_report = inspect(input)
                            .filter(|data| (1..=super::NIC_REPORT_LIMIT).contains(&data.len()))
                            .unwrap_or_else(|| super::NIC_REPORT_UNAVAILABLE.to_vec());
                        (Phase::Inspected, None)
                    })
                }
                Some(Action::Enough(Enough { scenario })) if step == ordinal => {
                    match &progress {
                        Some(progress) if scenario => progress.signals().end(Leave::Stopped),
                        Some(progress) => progress.0.enough.store(true, Ordering::Relaxed),
                        None => {}
                    }
                    state.is_started().then(|| (state.phase(), None))
                }
                Some(action) if !inspected && step == ordinal => {
                    state.apply(action, budget, &self.stop, &prepare, &report)
                }
                _ => None,
            };
            let Some((phase, part)) = phase else {
                let _ = reply.send(Err(Status::failed_precondition(
                    "unexpected worker step command",
                )));
                // Never abandon running work on a protocol error.
                self.stop.store(true, Ordering::Release);
                break;
            };
            // Publish before acknowledging preparation. A stop racing
            // Start must allow for the engine wait. Release clears it.
            if let State::Prepared(step, _) = &state
                && let Some(wait) = step.operation_wait()
            {
                self.drain_seconds
                    .store(engine_drain(wait).as_secs(), Ordering::Release);
            }
            if phase == Phase::Released {
                progress = None;
                self.drain_seconds.store(0, Ordering::Release);
                let Some(next) = ordinal.checked_add(1) else {
                    break;
                };
                ordinal = next;
            }
            let setup = match &state {
                State::Prepared(..) | State::Rejected if poll => {
                    std::mem::take(&mut *report.lock().unwrap())
                }
                _ => Vec::new(),
            };
            let polled = progress.as_ref().filter(|_| poll);
            let missing = match &state {
                State::Prepared(step, Ready::Validated) => step.missing(),
                _ => 0,
            };
            let _ = reply.send(Ok(StepReply {
                sequence: request.sequence,
                step,
                phase: phase.into(),
                nic_report,
                part,
                // After the phase, so a finished step has counted them all.
                corrupt: (self.corrupt)(),
                progress: polled.map(Progress::take).unwrap_or_default(),
                missing,
                details: polled.map(Progress::details).unwrap_or_default(),
                clock: super::clock(Instant::now()).as_micros() as u64,
                setup,
            }));
        }
        // Wake the supervisor before joining a possibly blocked step.
        drop(self.requests);
        self.stop.store(true, Ordering::Release);
        match state {
            State::Preparing(task, _, halt) => {
                halt.store(true, Ordering::Release);
                join(task);
            }
            State::Running(task, halt) => {
                halt.store(true, Ordering::Release);
                join(task);
            }
            _ => (),
        }
    }
}

// A panic invalidates the whole session, including during cancellation.
fn join<T>(task: JoinHandle<T>) -> T {
    match task.join() {
        Ok(value) => value,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

impl<T: Prepared> State<T> {
    fn apply(
        &mut self,
        action: Action,
        budget: u64,
        stop: &Arc<AtomicBool>,
        prepare: &Arc<impl Fn(StepInput, &AtomicBool) -> Option<T> + Send + Sync + 'static>,
        report: &Arc<Mutex<Vec<u8>>>,
    ) -> Option<(Phase, Option<super::wire::Part>)> {
        let mut part = None;
        match action {
            Action::Begin(begin) if matches!(self, Self::Empty) => {
                *self = Self::Receiving(Box::new(Transfer::new(begin, budget)?));
            }
            Action::Chunk(chunk) => {
                let Self::Receiving(data) = self else {
                    return None;
                };
                data.append(chunk)?;
            }
            Action::Seal(_) if matches!(self, Self::Receiving(_)) => {
                let Self::Receiving(data) = std::mem::replace(self, Self::Rejected) else {
                    unreachable!()
                };
                let (stop, halt) = (stop.clone(), stop.clone());
                let prepare = prepare.clone();
                *self = Self::Preparing(
                    Builder::new()
                        .spawn(move || {
                            let input = data.finish()?;
                            if stop.load(Ordering::Acquire) {
                                return None;
                            }
                            prepare(input, &stop)
                        })
                        .ok()?,
                    Ready::Admitted,
                    halt,
                );
            }
            Action::Setup(_) | Action::Adjust(_) => {
                let (ready, provision) = match action {
                    Action::Setup(setup) => (Ready::SetUp, Some(setup.provision)),
                    _ => (Ready::Adjusted, None),
                };
                let report = report.clone();
                // Ending this does not end the session, which has to say what
                // was changed.
                let stop = match provision {
                    Some(_) => stop,
                    None => &Arc::default(),
                };
                self.advance(stop, ready, move |step, stop| {
                    let mut found = Vec::new();
                    let step = match provision {
                        Some(provision) => step.setup(provision, stop, &mut found),
                        None => step.adjust(stop, &mut found),
                    };
                    if found.len() <= super::SETUP_LIMIT {
                        *report.lock().unwrap() = found;
                    }
                    step
                })?;
            }
            Action::Validate(_) => self.advance(stop, Ready::Validated, T::validate)?,
            Action::Poll(_) => match self {
                Self::Preparing(task, ..) if task.is_finished() => {
                    let Self::Preparing(task, checked, _) = std::mem::replace(self, Self::Rejected)
                    else {
                        unreachable!()
                    };
                    if let Some(step) = join(task) {
                        *self = Self::Prepared(step, checked);
                    }
                }
                Self::Running(task, _) if task.is_finished() => {
                    let Self::Running(task, _) = std::mem::replace(self, Self::Rejected) else {
                        unreachable!()
                    };
                    if let Some(files) = join(task) {
                        *self = Self::Finished(Box::new(files));
                    }
                }
                Self::Empty | Self::Receiving(_) => return None,
                _ => (),
            },
            Action::Start(_) | Action::Withhold(_) if matches!(self, Self::Prepared(..)) => {
                let Self::Prepared(step, _) = std::mem::replace(self, Self::Rejected) else {
                    unreachable!()
                };
                let run = match action {
                    Action::Withhold(_) => T::withhold,
                    _ => T::execute,
                };
                let stop = stop.clone();
                let halt = Arc::new(AtomicBool::new(false));
                let flag = halt.clone();
                *self = Self::Running(
                    Builder::new()
                        .spawn(move || (!stop.load(Ordering::Acquire)).then(|| run(step, &flag)))
                        .ok()?,
                    halt,
                );
            }
            Action::Halt(_) => match self {
                Self::Running(_, halt) | Self::Preparing(_, Ready::Adjusted, halt) => {
                    halt.store(true, Ordering::Release);
                }
                Self::Finished(_) => (),
                _ => return None,
            },
            Action::Fetch(fetch) => {
                let Self::Finished(files) = self else {
                    return None;
                };
                part = Some(files.read(fetch)?);
            }
            Action::Release(_) if matches!(self, Self::Finished(_)) => {
                *self = Self::Empty;
            }
            _ => return None,
        }
        Some((self.phase(), part))
    }

    fn is_started(&self) -> bool {
        matches!(self, Self::Running(..) | Self::Finished(_))
    }

    fn phase(&self) -> Phase {
        match self {
            Self::Empty => Phase::Released,
            Self::Receiving(_) => Phase::Receiving,
            Self::Preparing(..) => Phase::Preparing,
            Self::Prepared(..) => Phase::Prepared,
            Self::Running(..) => Phase::Running,
            Self::Finished(files) if files.success => Phase::Succeeded,
            Self::Finished(_) | Self::Rejected => Phase::Failed,
        }
    }

    /// Do what a prepared step needs to be `ready`, on a thread of its own.
    fn advance(
        &mut self,
        stop: &Arc<AtomicBool>,
        ready: Ready,
        work: impl FnOnce(T, &AtomicBool) -> Option<T> + Send + 'static,
    ) -> Option<()> {
        let step = match std::mem::replace(self, Self::Rejected) {
            Self::Prepared(step, before) if before < ready => step,
            other => {
                *self = other;
                return None;
            }
        };
        let (stop, halt) = (stop.clone(), stop.clone());
        let work = move || (!stop.load(Ordering::Acquire)).then(|| work(step, &stop))?;
        *self = Self::Preparing(Builder::new().spawn(work).ok()?, ready, halt);
        Some(())
    }
}
