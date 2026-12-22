//! One ordered controller per admitted worker. No workload commands are
//! retried. Losing a session poisons the fleet, including between steps.
use crate::session::{Artifact, Controller, Phase, StepInput};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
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
const LOST: &str = "worker session lost";

// Leave time for the stop acknowledgement and the final status poll.
pub(crate) fn stop_budget(input: &StepInput) -> Duration {
    let value = &input.config.values()["load"]["op"]["wait"]["limit"];
    let wait = value
        .as_u64()
        .or_else(|| value.as_str()?.parse().ok())
        .unwrap_or_default();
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
    let mut seeds = HashSet::new();
    for input in inputs {
        input
            .config
            .check_participant()
            .map_err(|_| "invalid step input")?;
        let v = input.config.values();
        let naming = &v["item"]["naming"];
        if input.inventory.is_none()
            && v["load"]["op"]["type"]
                .as_str()
                .is_some_and(|op| op.eq_ignore_ascii_case("create"))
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
        self.observed_at(inputs, cancel, None)
    }

    /// Expose the same post-preparation clock as Execution to a live observer.
    pub fn observed_at<'a>(
        &'a mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        start: Option<&'a std::sync::OnceLock<std::time::SystemTime>>,
    ) -> (
        impl Future<Output = Result<Execution>> + 'a,
        Vec<watch::Receiver<Sample>>,
    ) {
        let (senders, receivers) = (0..inputs.len()).map(|_| watch::channel(None)).unzip();
        (self.dispatch(inputs, cancel, senders, start), receivers)
    }

    async fn dispatch(
        &mut self,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        progress: Vec<watch::Sender<Sample>>,
        start: Option<&std::sync::OnceLock<std::time::SystemTime>>,
    ) -> Result<Execution> {
        if self.closed || inputs.is_empty() || inputs.len() > self.members.len() {
            return Err("invalid or closed worker fleet");
        }
        validate(&inputs)?;
        let n = inputs.len();
        let budgets = inputs.iter().map(stop_budget).collect::<Vec<_>>();
        // If the caller abandons this future, dropping the task set closes
        // every active session. A subsequent call cannot reuse its ordinals.
        self.closed = true;
        let mut members = std::mem::take(&mut self.members);
        let ready = prepare(&members, inputs, &cancel).await;
        if ready.is_err() || cancel.load(Ordering::Acquire) {
            // Close prepared sessions explicitly. Dropping a local worker
            // would kill it before it could remove its private directory.
            shutdown(members).await?;
            self.shutdown_confirmed = true;
            return ready.and(Err("worker preparation cancelled"));
        }

        let started = std::time::SystemTime::now();
        if let Some(clock) = start {
            let _ = clock.set(started);
        }
        let lost = Arc::new(AtomicBool::new(false));
        let mut tasks = JoinSet::new();
        for (index, (member, tx)) in members[..n].iter().zip(progress).enumerate() {
            let budget = budgets[index];
            let cancel = cancel.clone();
            let lost = lost.clone();
            let ordinal = member.ordinal;
            let session = member.session.clone();
            tasks.spawn(async move {
                let mut guard = session.lock().await;
                let result = match guard.as_mut() {
                    Some(worker) => {
                        execute(worker.control(), ordinal, &cancel, &lost, budget, &tx).await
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

async fn votes(
    tasks: &mut JoinSet<Result<()>>,
    cancel: &AtomicBool,
    deadline: Instant,
    stop: &AtomicBool,
) -> Result<()> {
    let result = tokio::select! {
        biased;
        _ = cancelled(cancel) => Err("worker preparation cancelled"),
        _ = tokio::time::sleep_until(deadline) => Err("worker preparation timed out"),
        result = async {
            while let Some(outcome) = tasks.join_next().await {
                outcome.map_err(|_| LOST)??;
            }
            Ok(())
        } => result,
    };
    if result.is_err() {
        stop.store(true, Ordering::Release);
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

async fn wait_prepared(
    control: &mut Controller,
    ordinal: u64,
    stop: &AtomicBool,
    failed: &'static str,
) -> Result<()> {
    while !stop.load(Ordering::Acquire) {
        match control.poll(ordinal).await? {
            Phase::Prepared => return Ok(()),
            Phase::Preparing => sleep(POLL.min(control.lease() / 3)).await,
            _ => return Err(failed),
        }
    }
    Err("worker preparation cancelled")
}

async fn prepare<S: Session>(
    members: &[Member<S>],
    inputs: Vec<StepInput>,
    cancel: &AtomicBool,
) -> Result<()> {
    let deadline = Instant::now() + TRANSFER;
    let stop = Arc::new(AtomicBool::new(false));
    let participants = inputs.len();
    let setup = inputs
        .iter()
        .any(|input| input.config.values()["storage"]["driver"]["type"] == "s3");
    let mut tasks = JoinSet::new();
    for (member, input) in members.iter().zip(inputs) {
        let ordinal = member.ordinal;
        let session = member.session.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            let mut guard = session.lock().await;
            let control = guard.as_mut().ok_or(LOST)?.control();
            let active = || !stop.load(Ordering::Acquire);
            control.prepare_while(ordinal, input, active).await?;
            wait_prepared(control, ordinal, &stop, "worker rejected step preparation").await
        });
    }
    votes(&mut tasks, cancel, deadline, &stop).await?;
    if setup {
        // Only the Entry Node may create the bucket. Other workers
        // perform check-only setup after that decision has completed.
        for (provision, group) in [(true, &members[..1]), (false, &members[1..participants])] {
            for member in group {
                let ordinal = member.ordinal;
                let session = member.session.clone();
                let stop = stop.clone();
                tasks.spawn(async move {
                    let mut guard = session.lock().await;
                    let control = guard.as_mut().ok_or(LOST)?.control();
                    if stop.load(Ordering::Acquire) {
                        return Err("worker preparation cancelled");
                    }
                    control.setup(ordinal, provision).await?;
                    wait_prepared(control, ordinal, &stop, "worker target bucket check failed")
                        .await
                });
            }
            votes(&mut tasks, cancel, deadline, &stop).await?;
        }
    }
    // Refresh early votes and check idle members before any Start.
    for (index, member) in members.iter().enumerate() {
        let ordinal = member.ordinal;
        let session = member.session.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            let mut guard = session.lock().await;
            if stop.load(Ordering::Acquire) {
                return Err("worker preparation cancelled");
            }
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
    votes(&mut tasks, cancel, deadline, &stop).await
}

async fn execute(
    control: &mut Controller,
    step: u64,
    cancel: &AtomicBool,
    lost: &AtomicBool,
    budget: Duration,
    tx: &watch::Sender<Sample>,
) -> Result<Evidence> {
    if cancel.load(Ordering::Acquire) || lost.load(Ordering::Acquire) {
        return Err("worker start cancelled");
    }
    control.start(step).await?;
    let mut deadline = None;
    let success = loop {
        if deadline.is_none() && (cancel.load(Ordering::Acquire) || lost.load(Ordering::Acquire)) {
            control.halt(step).await?;
            deadline = Some(Instant::now() + budget);
        }
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Err("worker step drain timed out");
        }
        let (phase, sample) = control.poll_progress(step).await?;
        if !sample.is_empty() && !tx.is_closed() {
            tx.send_replace(Some(sample.into()));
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

async fn collect(control: &mut Controller, step: u64) -> Result<BTreeMap<Artifact, File>> {
    use Artifact::*;
    let mut files = BTreeMap::new();
    for kind in [
        Custody, Statistics, Terminal, Build, Lifecycle, EventLoops, Errors, Messages, Total,
        Steady, Periodic, Result, Items,
    ] {
        let limit = match kind {
            Statistics => spt_core::WORKER_STATISTICS_LIMIT,
            Items | Periodic => 64u64 << 30,
            _ => 16u64 << 20,
        };
        if let Some(file) = control.fetch(step, kind, limit).await? {
            files.insert(kind, file);
        }
    }
    Ok(files)
}
