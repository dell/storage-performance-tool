//! One ordered controller per admitted worker. No workload commands are
//! retried. Losing a session poisons the fleet, including between steps.
use crate::session::{Artifact, Controller, LoadInput, Phase, StepInput, StepReply};
use spt_core::StepKind;
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, watch},
    task::JoinSet,
    time::{Instant, sleep, timeout},
};

/// One coalescing channel per ordinal and participant. A failed session
/// clears its cut. A completed participant retains its final counts.
pub type Sample = Option<Arc<[u8]>>;
type Result<T> = std::result::Result<T, &'static str>;
const TRANSFER: Duration = Duration::from_secs(1800);
const POLL: Duration = Duration::from_millis(50);
/// How far apart two reports of a participant can be that is not lost. It
/// waits that long for the command after one, and can take its time to answer.
pub const SILENCE: Duration = crate::session::LEASE
    .saturating_add(crate::session::RPC_TIMEOUT)
    .saturating_add(POLL);
const LOST: &str = "worker session lost";
/// An [Observer] can know more about it.
pub const BUCKETS: &str = "worker target bucket check failed";
/// What a participant has sent needs space on the controller.
pub const UNSTORED: &str = "cannot store the files of a worker in the temporary directory";
pub const REJECTED: &str = "worker rejected step preparation";
/// Nobody knows whether any of the objects is missing.
pub const UNSEARCHED: &str = "run cancelled before the step had looked for all its objects";
/// At least one of them is, or nobody can tell, and no worker has begun to
/// delete.
pub const MISSED: &str = "run cancelled after the step had not found all its objects";

/// What a participant said about its step.
#[derive(Clone, Debug)]
pub struct Report {
    pub details: Arc<[u8]>,
    /// When its [clock](crate::session::clock) was at zero, by that of this
    /// process.
    pub zero: std::time::Instant,
}

type Hear = dyn Fn(usize, &Report) + Send + Sync;

/// Follows a step while the fleet runs it, and can end it early.
pub struct Observer {
    /// Gets every report with the index of its participant.
    hear: Option<Box<Hear>>,
    started: OnceLock<std::time::SystemTime>,
    details: Vec<std::sync::Mutex<Option<Report>>>,
    setups: Vec<OnceLock<Vec<u8>>>,
    /// Whether a participant was asked to change anything, and what it said.
    adjusted: Vec<(AtomicBool, OnceLock<Vec<u8>>)>,
    enough: AtomicBool,
    left: AtomicBool,
    withheld: AtomicBool,
}

impl Observer {
    pub fn new(participants: usize) -> Arc<Self> {
        Self::create(participants, None)
    }

    /// Have `hear` called for every report as soon as it comes, also if nobody
    /// asks for the [details](Self::details) for a while. It must not block.
    pub fn hearing(
        participants: usize,
        hear: impl Fn(usize, &Report) + Send + Sync + 'static,
    ) -> Arc<Self> {
        Self::create(participants, Some(Box::new(hear)))
    }

    fn create(participants: usize, hear: Option<Box<Hear>>) -> Arc<Self> {
        Arc::new(Self {
            hear,
            started: OnceLock::new(),
            details: (0..participants).map(|_| Default::default()).collect(),
            setups: (0..participants).map(|_| OnceLock::new()).collect(),
            adjusted: (0..participants).map(|_| Default::default()).collect(),
            enough: AtomicBool::new(false),
            left: AtomicBool::new(false),
            withheld: AtomicBool::new(false),
        })
    }

    /// The same clock as in [Execution], once every participant is prepared.
    pub fn started(&self) -> Option<std::time::SystemTime> {
        self.started.get().copied()
    }

    /// What each participant said last about a step that deletes.
    pub fn details(&self) -> Vec<Option<Report>> {
        let details = self.details.iter();
        details.map(|last| last.lock().unwrap().clone()).collect()
    }

    /// What the setup of each participant has found, or why it is not prepared.
    pub fn setups(&self) -> impl Iterator<Item = Option<&[u8]>> {
        self.setups.iter().map(|found| Some(&**found.get()?))
    }

    /// What participants have changed on the targets of the step afterwards,
    /// if it works with the versions of objects. None for one that was asked
    /// to do so, and never said what it did.
    pub fn adjusted(&self) -> impl Iterator<Item = Option<&[u8]>> {
        let asked = (self.adjusted.iter()).filter(|(asked, _)| asked.load(Ordering::Acquire));
        asked.map(|(_, said)| Some(&**said.get()?))
    }

    fn report(&self, index: usize, report: Report) {
        if let Some(hear) = &self.hear {
            hear(index, &report);
        }
        *self.details[index].lock().unwrap() = Some(report);
    }

    /// End the step on all participants as its own limit would.
    pub fn end(&self) {
        self.enough.store(true, Ordering::Release);
    }

    /// The same, and say that the scenario wants it.
    pub fn leave(&self) {
        self.left.store(true, Ordering::Release);
    }

    /// Whether no participant worked, since one of them missed something.
    pub fn is_withheld(&self) -> bool {
        self.withheld.load(Ordering::Acquire)
    }
}

/// Whether the participants have to look for what the step deletes first.
fn validates(input: &StepInput) -> bool {
    input.loads.iter().any(|load| {
        let delete = &load.config.values()["load"]["op"]["delete"];
        delete["standalone"] == true && delete["preValidation"] == true
    })
}

/// Validate the shared NIC preparation budget before staging any inputs.
pub fn preparation_timeout(v: &serde_json::Value) -> Result<Duration> {
    let value = &v["load"]["step"]["preparation"]["timeout"];
    value
        .as_u64()
        .map(Duration::from_secs)
        .or_else(|| spt_core::parse_duration(value.as_str()?))
        .filter(|d| !d.is_zero() && std::time::Instant::now().checked_add(*d).is_some())
        .ok_or("invalid load.step.preparation.timeout")
}

// Leave time for the stop acknowledgement and the final status poll.
pub(crate) fn stop_budget(input: &StepInput) -> Duration {
    let wait = |load: &LoadInput| {
        let value = &load.config.values()["load"]["op"]["wait"]["limit"];
        value.as_u64().or_else(|| value.as_str()?.parse().ok())
    };
    let waits = input.loads.iter().filter_map(wait);
    let wait = waits.max().unwrap_or_default();
    crate::session::engine_drain(wait).max(crate::session::BASE_DRAIN) + Duration::from_secs(5)
}

/// Own both the command stream and the lifetime channel. A successful
/// shutdown must confirm process exit as well as acknowledgement.
pub trait Session: Send + 'static {
    fn control(&mut self) -> &mut Controller;
    fn close(self, exit_timeout: Duration) -> impl Future<Output = Result<()>> + Send;
}

/// Start renewing the lease as soon as this participant joins, even if
/// other hosts are still uploading. Taking the session waits for an in-flight
/// heartbeat, so two commands can never reserve the same sequence.
pub struct Member<S> {
    session: Arc<Mutex<Option<S>>>,
    // Dropping the owner cancels the heartbeat task too.
    _heartbeat: JoinSet<()>,
    ordinal: u64,
}

impl<S: Session> Member<S> {
    pub fn new(mut worker: S) -> Self {
        let interval = worker.control().lease() / 3;
        let session = Arc::new(Mutex::new(Some(worker)));
        let idle = session.clone();
        let mut task = JoinSet::new();
        task.spawn(async move {
            loop {
                sleep(interval).await;
                // Every command renews the same lease. Only idle sessions
                // need heartbeats, never interrupt a sequence in use.
                if let Ok(mut guard) = idle.try_lock() {
                    let Some(worker) = guard.as_mut() else { break };
                    if worker.control().heartbeat().await.is_err() {
                        // Keep the lifetime pipe until shutdown has been attempted.
                        if let Some(worker) = guard.take() {
                            let _ = worker.close(crate::session::IDLE_EXIT_TIMEOUT).await;
                        }
                        break;
                    }
                }
            }
        });
        Self {
            session,
            _heartbeat: task,
            ordinal: 1,
        }
    }

    async fn close(self) -> Result<()> {
        let worker = self.session.lock().await.take().ok_or(LOST)?;
        worker.close(crate::session::IDLE_EXIT_TIMEOUT).await
    }
}

pub struct Fleet<S> {
    members: Vec<Member<S>>,
    closed: bool,
    shutdown_confirmed: bool,
}

/// The vector position is the contributor identity. Preserve an explicit
/// error for every missing result. The caller validates custody and metrics.
pub struct Evidence {
    pub success: bool,
    pub files: BTreeMap<Artifact, File>,
}

/// Check participant settings and generated naming sequences before
/// creating controller output, and again at the transfer boundary.
pub fn validate(inputs: &[StepInput]) -> Result<()> {
    for input in inputs {
        if !input.kind.allows(input.loads.len()) {
            return Err("invalid step input");
        }
        for load in &input.loads {
            let check = load.config.check_participant();
            check.map_err(|_| "invalid step input")?;
        }
    }
    let loads = inputs.iter().map(|input| input.loads.len()).max();
    (0..loads.unwrap_or_default()).try_for_each(|load| validate_seeds(inputs, load))
}

/// The objects that the participants create in one load of a step need
/// different names.
pub fn validate_seeds(inputs: &[StepInput], load: usize) -> Result<()> {
    let mut seeds = HashSet::new();
    for (kind, input) in inputs
        .iter()
        .filter_map(|input| Some((input.kind, input.loads.get(load)?)))
    {
        let v = input.config.values();
        let naming = &v["item"]["naming"];
        let creates = match kind {
            StepKind::Mixed => v["load"]["op"]["weights"]["put"].as_i64() > Some(0),
            _ => {
                input.inventory.is_none()
                    && v["load"]["op"]["type"]
                        .as_str()
                        .is_some_and(|op| op.eq_ignore_ascii_case("create"))
            }
        };
        if creates
            && !spt_core::uses_tables(v)
            && naming["type"]
                .as_str()
                .unwrap_or("random")
                .eq_ignore_ascii_case("random")
            && !seeds.insert(naming["seed"].as_i64().ok_or("invalid random seed")?)
        {
            return Err("distributed CREATE requires distinct random naming seeds");
        }
    }
    Ok(())
}

/// The start boundary is after all votes and immediately before dispatch.
/// Transfers, target provisioning and artifact collection are outside it.
pub struct Execution {
    pub started: std::time::SystemTime,
    pub receipts: Vec<Result<Evidence>>,
}

impl<S: Session> Fleet<S> {
    pub fn new(members: Vec<Member<S>>) -> Self {
        Self {
            members,
            closed: false,
            shutdown_confirmed: false,
        }
    }

    /// A step may use a shorter prefix for exact-count workloads. Ordinals
    /// advance only on the sessions that actually participate.
    pub async fn run(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
    ) -> Result<Vec<Result<Evidence>>> {
        Ok(self.observed(inputs, cancel).0.await?.receipts)
    }

    /// The returned future owns admission through release, just like run.
    /// Keep driving it even after requesting a cooperative stop.
    pub fn observed(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
    ) -> (
        impl Future<Output = Result<Execution>> + '_,
        Vec<watch::Receiver<Sample>>,
    ) {
        self.observed_until(inputs, cancel, None)
    }

    /// A NIC preparation budget starts before scatter on the controller.
    /// Never restart its clock for a transfer, a vote or a setup RPC.
    pub fn observed_until(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        deadline: Option<std::time::Instant>,
    ) -> (
        impl Future<Output = Result<Execution>> + '_,
        Vec<watch::Receiver<Sample>>,
    ) {
        self.observed_at(inputs, cancel, deadline, None)
    }

    /// Like the others, with an observer for as many participants.
    pub fn observed_at(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        deadline: Option<std::time::Instant>,
        observer: Option<Arc<Observer>>,
    ) -> (
        impl Future<Output = Result<Execution>> + '_,
        Vec<watch::Receiver<Sample>>,
    ) {
        let (senders, receivers) = (0..inputs.len()).map(|_| watch::channel(None)).unzip();
        let observer = observer.unwrap_or_else(|| Observer::new(inputs.len()));
        (
            self.dispatch(inputs, cancel, senders, deadline, observer),
            receivers,
        )
    }

    async fn dispatch(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        progress: Vec<watch::Sender<Sample>>,
        deadline: Option<std::time::Instant>,
        observer: Arc<Observer>,
    ) -> Result<Execution> {
        if self.closed
            || inputs.is_empty()
            || inputs.len() > self.members.len()
            || inputs.len() != observer.details.len()
        {
            return Err("invalid or closed worker fleet");
        }
        validate(&inputs)?;
        // Low-level callers can bypass controller scatter. In that case
        // apply the same limit starting here, never extending a supplied cutoff.
        let mut deadline = deadline;
        let mut wanted = None;
        for load in inputs.iter().flat_map(|input| &input.loads) {
            let values = load.config.values();
            if spt_core::uses_rdma(values) || !crate::step_interfaces(values)?.is_empty() {
                // The loads of a step prepare one after the other.
                wanted = wanted.max(Some(preparation_timeout(values)?));
            }
        }
        if let Some(wanted) = wanted {
            let end = std::time::Instant::now()
                .checked_add(wanted)
                .ok_or("invalid preparation timeout")?;
            deadline = Some(deadline.map_or(end, |current| current.min(end)));
        }
        let n = inputs.len();
        let budgets = inputs.iter().map(stop_budget).collect::<Vec<_>>();
        let validates = inputs.iter().any(validates);
        // If the caller abandons this future, dropping the task set closes
        // every active session. A subsequent call cannot reuse its ordinals.
        self.closed = true;
        let mut members = std::mem::take(&mut self.members);
        let until = deadline
            .map(Instant::from_std)
            .unwrap_or_else(|| Instant::now() + TRANSFER);
        let admission = Admission::new(Some(until), &cancel);
        let mut ready = prepare(&members, inputs, &admission, &observer)
            .await
            .and_then(|()| admission.check());
        if ready.is_ok() && validates {
            // Nobody knows how long it takes to look for all objects.
            let admission = Admission::new(None, &cancel);
            let missing = search(&members[..n], &admission).await;
            ready = match missing {
                Ok(missing) => {
                    observer.withheld.store(missing, Ordering::Release);
                    Ok(())
                }
                Err(_) if cancel.load(Ordering::Acquire) => Err(UNSEARCHED),
                Err(reason) => Err(reason),
            };
        }
        if ready.is_err() || cancel.load(Ordering::Acquire) {
            // Close prepared sessions explicitly. Dropping a local worker
            // would kill it before it could remove its private directory.
            shutdown(members).await?;
            self.shutdown_confirmed = true;
            // Nobody judges any more what the search has found.
            let reason = match observer.withheld.load(Ordering::Acquire) {
                true => MISSED,
                false => "worker preparation cancelled",
            };
            return ready.and(Err(reason));
        }

        let started = std::time::SystemTime::now();
        let _ = observer.started.set(started);
        let lost = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        for (index, (member, tx)) in members[..n].iter().zip(progress).enumerate() {
            let budget = budgets[index];
            let cancel = cancel.clone();
            let lost = lost.clone();
            let observer = observer.clone();
            let ordinal = member.ordinal;
            let session = member.session.clone();
            tasks.spawn(async move {
                let mut guard = session.lock().await;
                let result = match guard.as_mut() {
                    Some(worker) => {
                        let run = Run {
                            cancel: &cancel,
                            lost: &lost,
                            budget,
                            tx: &tx,
                            observer: &observer,
                            index,
                        };
                        run.execute(worker.control(), ordinal).await
                    }
                    None => Err(LOST),
                };
                if result.is_err() {
                    tx.send_replace(None);
                    lost.store(true, Ordering::Release);
                    // Never renew a lost or drain-timed-out session while
                    // survivors are still collecting their evidence.
                    if let Some(worker) = guard.take() {
                        let _ = worker.close(budget).await;
                    }
                }
                (index, result)
            });
        }
        let mut receipts: Vec<_> = (0..n).map(|_| Err(LOST)).collect();
        while let Some(outcome) = tasks.join_next().await {
            match outcome {
                Ok((index, result)) => receipts[index] = result,
                Err(_) => lost.store(true, Ordering::Release),
            }
        }
        self.closed = receipts.iter().any(Result::is_err);
        if !self.closed {
            for member in &mut members[..n] {
                member.ordinal = member
                    .ordinal
                    .checked_add(1)
                    .ok_or("worker step overflow")?;
            }
        }
        self.members = members;
        Ok(Execution { started, receipts })
    }

    /// Whether a worker did not come to the end of a step.
    pub fn has_lost(&self) -> bool {
        self.closed
    }

    /// Attempt shutdown on every survivor, even after a broken session.
    pub async fn close(self) -> Result<()> {
        shutdown(self.members).await?;
        if self.closed && !self.shutdown_confirmed {
            Err(LOST)
        } else {
            Ok(())
        }
    }
}

async fn shutdown<S: Session>(members: Vec<Member<S>>) -> Result<()> {
    let mut tasks = JoinSet::new();
    for member in members {
        tasks.spawn(member.close());
    }
    let mut result = Ok(());
    while let Some(outcome) = tasks.join_next().await {
        if !matches!(outcome, Ok(Ok(()))) {
            result = Err("worker shutdown unconfirmed");
        }
    }
    result
}

async fn cancelled(flag: &AtomicBool) {
    while !flag.load(Ordering::Acquire) {
        sleep(POLL).await;
    }
}

struct Admission {
    deadline: Option<Instant>,
    cancel: Arc<AtomicBool>,
    stop: AtomicBool,
}

impl Admission {
    fn new(deadline: Option<Instant>, cancel: &Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            deadline,
            cancel: cancel.clone(),
            stop: AtomicBool::new(false),
        })
    }

    async fn expired(&self) {
        match self.deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    }

    fn check(&self) -> Result<()> {
        if self.deadline.is_some_and(|end| Instant::now() >= end) {
            Err("worker preparation timed out")
        } else if self.stop.load(Ordering::Acquire) || self.cancel.load(Ordering::Acquire) {
            Err("worker preparation cancelled")
        } else {
            Ok(())
        }
    }
}

async fn votes(tasks: &mut JoinSet<Result<()>>, admission: &Admission) -> Result<()> {
    let result = tokio::select! {
        biased;
        _ = cancelled(&admission.cancel) => Err("worker preparation cancelled"),
        _ = admission.expired() => Err("worker preparation timed out"),
        result = async {
            while let Some(outcome) = tasks.join_next().await {
                outcome.map_err(|_| LOST)??;
            }
            Ok(())
        } => result,
    };
    if result.is_err() {
        admission.stop.store(true, Ordering::Release);
        // Let healthy peers finish their current exchange so Cancel can
        // still use the sequence. Bound even a stalled local file reader.
        if timeout(crate::session::RPC_TIMEOUT + POLL, async {
            while tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            tasks.shutdown().await;
        }
    }
    result
}

/// Wait until a participant has done what it was asked to, or has failed.
async fn prepared(
    control: &mut Controller,
    ordinal: u64,
    admission: &Admission,
) -> Result<StepReply> {
    loop {
        admission.check()?;
        let reply = control.ask(ordinal).await?;
        if reply.phase() != Phase::Preparing {
            return Ok(reply);
        }
        sleep(POLL.min(control.lease() / 3)).await;
    }
}

/// Have a worker change what the step may change. It has to say what it did
/// even if the step does not start, so this only ends early.
async fn adjust(
    control: &mut Controller,
    ordinal: u64,
    admission: &Admission,
) -> Result<StepReply> {
    control.adjust(ordinal).await?;
    let mut left = false;
    loop {
        if !left && admission.check().is_err() {
            control.leave(ordinal).await?;
            left = true;
        }
        let reply = control.ask(ordinal).await?;
        if reply.phase() != Phase::Preparing {
            return Ok(reply);
        }
        sleep(POLL.min(control.lease() / 3)).await;
    }
}

async fn prepare<S: Session>(
    members: &[Member<S>],
    inputs: Vec<StepInput>,
    admission: &Arc<Admission>,
    observer: &Arc<Observer>,
) -> Result<()> {
    admission.check()?;
    let participants = inputs.len();
    let any = |is: fn(&serde_json::Value) -> bool| {
        let loads = inputs.iter().flat_map(|input| &input.loads);
        loads.into_iter().any(|load| is(load.config.values()))
    };
    let setup = any(spt_core::uses_s3);
    let versions = any(spt_core::versions::are_used);
    let mut tasks = JoinSet::new();
    for (index, (member, input)) in members.iter().zip(inputs).enumerate() {
        let ordinal = member.ordinal;
        let observer = observer.clone();
        let session = member.session.clone();
        let admission = admission.clone();
        tasks.spawn(async move {
            let mut guard = session.lock().await;
            let control = guard.as_mut().ok_or(LOST)?.control();
            let active = || admission.check().is_ok();
            if let Err(reason) = control.prepare_while(ordinal, input, active).await {
                admission.check()?;
                return Err(reason);
            }
            let reply = prepared(control, ordinal, &admission).await?;
            if reply.phase() == Phase::Prepared {
                return Ok(());
            }
            let _ = observer.setups[index].set(reply.setup);
            Err(REJECTED)
        });
    }
    votes(&mut tasks, admission).await?;
    if setup {
        // Only the Entry Node may create the bucket. Other workers
        // perform check-only setup after that decision has completed.
        // Nobody changes a bucket before all have found theirs.
        let rounds = [
            (Some(true), 0..1),
            (Some(false), 1..participants),
            (None, 0..if versions { participants } else { 0 }),
        ];
        for (provision, group) in rounds {
            for (index, member) in group.clone().zip(&members[group]) {
                let ordinal = member.ordinal;
                let observer = observer.clone();
                let session = member.session.clone();
                let admission = admission.clone();
                tasks.spawn(async move {
                    let mut guard = session.lock().await;
                    let control = guard.as_mut().ok_or(LOST)?.control();
                    admission.check()?;
                    let Some(provision) = provision else {
                        let (asked, said) = &observer.adjusted[index];
                        asked.store(true, Ordering::Release);
                        let reply = adjust(control, ordinal, &admission).await?;
                        let ready = reply.phase() == Phase::Prepared;
                        let _ = said.set(reply.setup);
                        admission.check()?;
                        return ready.then_some(()).ok_or(BUCKETS);
                    };
                    control.setup(ordinal, provision).await?;
                    let reply = prepared(control, ordinal, &admission).await?;
                    let ready = reply.phase() == Phase::Prepared;
                    let _ = observer.setups[index].set(reply.setup);
                    ready.then_some(()).ok_or(BUCKETS)
                });
            }
            votes(&mut tasks, admission).await?;
        }
    }
    // Refresh early votes and check idle members before any Start.
    for (index, member) in members.iter().enumerate() {
        let ordinal = member.ordinal;
        let session = member.session.clone();
        let admission = admission.clone();
        tasks.spawn(async move {
            let mut guard = session.lock().await;
            admission.check()?;
            let control = guard.as_mut().ok_or(LOST)?.control();
            if index >= participants {
                return control.heartbeat().await;
            }
            if control.poll(ordinal).await? != Phase::Prepared {
                return Err("worker no longer prepared");
            }
            Ok(())
        });
    }
    votes(&mut tasks, admission).await
}

/// Have all `members` look for what they need. Returns whether any of them
/// misses something.
async fn search<S: Session>(members: &[Member<S>], admission: &Arc<Admission>) -> Result<bool> {
    let mut tasks = JoinSet::new();
    let missing = Arc::new(AtomicBool::new(false));
    let answers = Arc::new(AtomicUsize::new(0));
    for member in members {
        let ordinal = member.ordinal;
        let session = member.session.clone();
        let admission = admission.clone();
        let (missing, answers) = (missing.clone(), answers.clone());
        tasks.spawn(async move {
            let mut guard = session.lock().await;
            let control = guard.as_mut().ok_or(LOST)?.control();
            admission.check()?;
            control.validate(ordinal).await?;
            let reply = prepared(control, ordinal, &admission).await?;
            if reply.phase() != Phase::Prepared {
                return Err("a worker could not look for its objects");
            }
            if reply.missing > 0 {
                missing.store(true, Ordering::Release);
            }
            answers.fetch_add(1, Ordering::Release);
            Ok(())
        });
    }
    // A cancellation that comes after all answers does not change them.
    let votes = votes(&mut tasks, admission).await;
    if answers.load(Ordering::Acquire) < members.len() {
        votes?;
    }
    Ok(missing.load(Ordering::Acquire))
}

/// How one participant works on a step.
struct Run<'a> {
    cancel: &'a AtomicBool,
    lost: &'a AtomicBool,
    /// How long it may take to stop.
    budget: Duration,
    tx: &'a watch::Sender<Sample>,
    observer: &'a Observer,
    index: usize,
}

impl Run<'_> {
    fn is_over(&self) -> bool {
        self.cancel.load(Ordering::Acquire) || self.lost.load(Ordering::Acquire)
    }

    async fn execute(self, control: &mut Controller, step: u64) -> Result<Evidence> {
        if self.is_over() {
            return Err("worker start cancelled");
        }
        if self.observer.is_withheld() {
            control.withhold(step).await?;
        } else {
            control.start(step).await?;
        }
        let mut deadline = None;
        let Observer { enough, left, .. } = self.observer;
        let mut wishes = vec![(left, true), (enough, false)];
        let success = loop {
            if deadline.is_none() && self.is_over() {
                control.halt(step).await?;
                deadline = Some(Instant::now() + self.budget);
            } else if let Some(i) =
                (wishes.iter()).position(|(wish, _)| wish.load(Ordering::Acquire))
            {
                control.enough(step, wishes.remove(i).1).await?;
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return Err("worker step drain timed out");
            }
            let reply = control.ask(step).await?;
            let phase = reply.phase();
            if !reply.progress.is_empty() && !self.tx.is_closed() {
                self.tx.send_replace(Some(reply.progress.into()));
            }
            if !reply.details.is_empty()
                && let Some(zero) = control.zero()
            {
                let details = reply.details.into();
                self.observer.report(self.index, Report { details, zero });
            }
            match phase {
                Phase::Running => sleep(POLL.min(control.lease() / 3)).await,
                Phase::Succeeded => break true,
                Phase::Failed => break false,
                _ => return Err("unexpected worker execution phase"),
            }
        };
        let files = timeout(TRANSFER, collect(control, step))
            .await
            .map_err(|_| "worker evidence transfer timed out")??;
        control.release(step).await?;
        Ok(Evidence { success, files })
    }
}

async fn collect(control: &mut Controller, step: u64) -> Result<BTreeMap<Artifact, File>> {
    use Artifact::*;
    let mut files = BTreeMap::new();
    for kind in [
        Custody,
        Statistics,
        Terminal,
        Build,
        Lifecycle,
        EventLoops,
        Errors,
        Messages,
        Total,
        Steady,
        Periodic,
        Result,
        NicPaths,
        IntegrityFailures,
        IntegrityPerformance,
        RangeRead,
        Multipart,
        MultipartLifecycle,
        Tables,
        OpTrace,
        Timing,
        DeleteJournal,
        DeleteMarks,
        Buckets,
        Items,
    ] {
        let limit = match kind {
            Statistics => spt_core::WORKER_STATISTICS_LIMIT * spt_core::MOST_LOADS as u64,
            Items | Periodic | IntegrityFailures | DeleteJournal | DeleteMarks | Multipart
            | MultipartLifecycle | OpTrace | Timing => 64u64 << 30,
            Buckets => 1u64 << 30,
            _ => 16u64 << 20,
        };
        if let Some(file) = control.fetch(step, kind, limit).await? {
            files.insert(kind, file);
        }
    }
    Ok(files)
}
