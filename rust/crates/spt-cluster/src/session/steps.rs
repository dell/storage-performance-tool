//! One ordered step at a time per worker. Only the session supervisor can
//! enqueue calls. The transfer, preparation and engine never run on it.
mod files;
mod transfer;
pub use files::Finished;

use super::wire::{Phase, StepReply, StepRequest, step_request::Action};
use crate::inventory::Inventory;
use spt_core::StepKind;
use std::time::Duration;
use std::{
    sync::{
        Arc,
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
pub struct Progress(Arc<std::sync::Mutex<Vec<u8>>>);

impl Progress {
    pub fn publish(&self, bytes: Vec<u8>) {
        if bytes.len() as u64 <= spt_core::WORKER_STATISTICS_LIMIT {
            *self.0.lock().unwrap() = bytes;
        }
    }

    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.lock().unwrap())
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
    /// first participant may provision a missing target.
    fn setup(self, _provision: bool, _stop: &AtomicBool) -> Option<Self>
    where
        Self: Sized,
    {
        Some(self)
    }

    fn progress(&self) -> Option<Progress> {
        None
    }

    fn execute(self, stop: &AtomicBool) -> Finished;
}

// Allow time to observe the stop, join shards and close terminal files.
pub(crate) fn engine_drain(seconds: u64) -> Duration {
    Duration::from_secs(seconds.min(86400) + 5)
}

type Inspector = fn(super::InspectNics) -> Option<Vec<u8>>;

pub struct Steps {
    inspector: Option<Inspector>,
    corrupt: fn() -> u64,
    drain_seconds: Arc<AtomicU64>,
    requests: mpsc::Receiver<Call>,
    stop: Arc<AtomicBool>,
}

enum State<T> {
    Empty,
    Receiving(Box<Transfer>),
    Preparing(JoinHandle<Option<T>>, bool),
    Prepared(T, bool),
    Running(JoinHandle<Option<Finished>>, Arc<AtomicBool>),
    Finished(Box<Finished>),
    Rejected,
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
        while let Some((request, reply)) = self.requests.blocking_recv() {
            if self.stop.load(Ordering::Acquire) || reply.is_closed() {
                break;
            }
            let step = request.step;
            let poll = matches!(request.action, Some(Action::Poll(_)));
            if matches!(request.action, Some(Action::Start(_)))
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
                Some(action) if !inspected && step == ordinal => {
                    state.apply(action, budget, &self.stop, &prepare)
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
            let _ = reply.send(Ok(StepReply {
                sequence: request.sequence,
                step,
                phase: phase.into(),
                nic_report,
                part,
                // After the phase, so a finished step has counted them all.
                corrupt: (self.corrupt)(),
                progress: if poll {
                    progress.as_ref().map(Progress::take).unwrap_or_default()
                } else {
                    Vec::new()
                },
            }));
        }
        // Wake the supervisor before joining a possibly blocked step.
        drop(self.requests);
        self.stop.store(true, Ordering::Release);
        match state {
            State::Preparing(task, _) => {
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
                let stop = stop.clone();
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
                    false,
                );
            }
            Action::Setup(setup) if matches!(self, Self::Prepared(_, false)) => {
                let Self::Prepared(step, false) = std::mem::replace(self, Self::Rejected) else {
                    return None;
                };
                let stop = stop.clone();
                *self = Self::Preparing(
                    Builder::new()
                        .spawn(move || {
                            if stop.load(Ordering::Acquire) {
                                return None;
                            }
                            step.setup(setup.provision, &stop)
                        })
                        .ok()?,
                    true,
                );
            }
            Action::Poll(_) => match self {
                Self::Preparing(task, _) if task.is_finished() => {
                    let Self::Preparing(task, checked) = std::mem::replace(self, Self::Rejected)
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
            Action::Start(_) if matches!(self, Self::Prepared(..)) => {
                let Self::Prepared(step, _) = std::mem::replace(self, Self::Rejected) else {
                    unreachable!()
                };
                let stop = stop.clone();
                let halt = Arc::new(AtomicBool::new(false));
                let flag = halt.clone();
                *self = Self::Running(
                    Builder::new()
                        .spawn(move || (!stop.load(Ordering::Acquire)).then(|| step.execute(&flag)))
                        .ok()?,
                    halt,
                );
            }
            Action::Halt(_) => match self {
                Self::Running(_, halt) => halt.store(true, Ordering::Release),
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
        let phase = match self {
            Self::Empty => Phase::Released,
            Self::Receiving(_) => Phase::Receiving,
            Self::Preparing(..) => Phase::Preparing,
            Self::Prepared(..) => Phase::Prepared,
            Self::Running(..) => Phase::Running,
            Self::Finished(files) if files.success => Phase::Succeeded,
            Self::Finished(_) | Self::Rejected => Phase::Failed,
        };
        Some((phase, part))
    }
}
