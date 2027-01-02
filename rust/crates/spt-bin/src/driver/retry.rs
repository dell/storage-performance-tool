//! Operations that are tried again after a failure, as `load.op.retry` asks
//! for. Reads of ranges have their own way to do this, and so do objects in
//! parts.
use super::{
    by_bucket::Located,
    carrier::{Carrier, Trouble},
    pace::Pace,
    ranges::{backoff, passes},
    *,
};
use spt_engine::Limits;
use tokio::{sync::watch, time::sleep};

/// How many further attempts an operation can have after one that has failed,
/// if the load wants any.
pub(crate) fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<u32>, String> {
    let settings = &v["load"]["op"];
    if settings["retry"] != true {
        return Ok(None);
    }
    let refusal = if kind == StepKind::Mixed {
        Some("a mixed step")
    } else if op == OpType::List {
        Some("a LIST step")
    } else if spt_core::uses_tables(v) {
        Some("the s3-tables storage driver, which repeats its requests itself")
    } else {
        None
    };
    if let Some(what) = refusal {
        return Err(format!("load.op.retry is unavailable for {what}"));
    }
    let limit = limit(settings)?;
    // Reads of ranges look at the same settings.
    let own = spt_core::range::Policy::from_config(v)?.is_some();
    Ok(Some(limit).filter(|limit| *limit > 0 && !own))
}

/// The one in the settings of `load.op`.
pub(crate) fn limit(settings: &Value) -> Result<u32, String> {
    let limit = settings["retryLimit"].as_i64().filter(|limit| *limit >= 0);
    let limit = limit.ok_or("load.op.retryLimit needs a whole number that is not negative")?;
    Ok(u32::try_from(limit).unwrap_or(u32::MAX))
}

/// What the lanes of such a load share.
pub(crate) struct Retry {
    limit: u32,
    /// Of every attempt.
    pace: Pace,
    closed: watch::Sender<bool>,
    /// The attempts that have failed.
    failed: AtomicU64,
    /// Those after which there was another one, and why the first of them has
    /// failed.
    followed: AtomicU64,
    first: OnceLock<String>,
}

impl Retry {
    /// This takes over the rate limit.
    pub fn new(limit: u32, limits: &mut Limits) -> Self {
        Self {
            limit,
            pace: Pace::take(limits),
            closed: watch::Sender::new(false),
            failed: AtomicU64::new(0),
            followed: AtomicU64::new(0),
            first: OnceLock::new(),
        }
    }

    pub fn failed(&self) -> u64 {
        self.failed.load(Relaxed)
    }

    /// For the log of the step.
    pub fn summary(&self) -> Option<crate::artifacts::Note> {
        let first = self.first.get()?;
        let followed = self.followed.load(Relaxed);
        let text = format!(
            "{followed} attempts failed after which an operation was tried again (load.op.retry). The first one failed with: {first}"
        );
        Some(("WARN", text))
    }

    /// `false` if the step stops before the end of `wait`, or has no object left
    /// that it could use.
    async fn unless_over(&self, plan: &Plan, wait: impl Future<Output = ()>) -> bool {
        let mut closed = self.closed.subscribe();
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => false,
            () = plan.is_used_up() => false,
            () = wait => true,
        }
    }
}

impl Plan {
    /// What an operation ends with that has failed for this `reason`. If it may
    /// be tried again, nobody knows yet whether it counts.
    #[cold]
    pub(crate) fn refuse(&self, reason: RequestError) -> Failure {
        if self.retry.is_some() && passes(reason) {
            return Failure::Passing(reason.to_string());
        }
        self.storage_error.get_or_init(|| reason.to_string());
        Failure::Storage
    }

    /// The same if the step may not go on either.
    pub(crate) fn blame(&self, (failure, reason): Trouble) -> Failure {
        if let Failure::Fatal(_) = failure {
            self.storage_error.get_or_init(|| reason.to_string());
            return failure;
        }
        self.refuse(reason)
    }

    /// The same for an operation that has not begun, and may never do so.
    #[cold]
    pub(crate) fn unready(&self, reason: RequestError) -> Failure {
        if self.retry.is_some() && passes(reason) {
            return Failure::Passing(reason.to_string());
        }
        Failure::Storage
    }
}

/// A lane whose operations can be tried again.
pub(crate) trait Repeating: Located {
    /// There is no further attempt on the route that it has chosen.
    fn leave(&mut self);
    /// Another attempt begins, after so many `tries` of the same operation.
    fn attempt(&mut self, tries: u32);
}

impl<C: Carrier + Located> Repeating for C {
    fn leave(&mut self) {
        Carrier::leave(self);
    }

    fn attempt(&mut self, tries: u32) {
        Carrier::attempt(self, tries);
    }
}

/// The version that the first attempt of an operation asks for, which is empty
/// for the latest one. The others ask for the same, although an operation
/// beside this one can have found out about another version by then.
#[derive(Default)]
pub(crate) struct Asked {
    /// The attempt is not the first one.
    pub again: bool,
    version: String,
}

impl Asked {
    pub fn attempt(&mut self, tries: u32) {
        self.again = tries > 0;
    }

    /// Replace the `version` that an attempt would ask for now.
    pub fn settle(&mut self, version: &mut String) {
        match self.again {
            true => version.clone_from(&self.version),
            false => self.version.clone_from(version),
        }
    }
}

/// Every attempt of an operation has the same index, and so the same object.
/// The lane below takes each for an operation of its own, which the engine and
/// the metrics do not see. In between, the lane waits and keeps its place.
pub(crate) struct Lane<C> {
    lane: C,
    plan: Arc<Plan>,
    /// Why the first attempt was not able to begin.
    unready: Option<Failure>,
    /// The lane below knows already that the operation has failed.
    settled: bool,
    /// Why the last attempt has failed, until there is another one.
    waiting: Option<String>,
    began: Option<Instant>,
}

impl<C: Repeating> Lane<C> {
    /// Wait until the lane can try again, and begin with that. None if the step
    /// stops before.
    async fn again(&mut self, index: u64, tries: u32) -> Option<Result<(), Failure>> {
        let plan = self.plan.clone();
        let retry = plan.retry.as_ref()?;
        if tries >= retry.limit {
            return None;
        }
        let wait = async {
            sleep(backoff(tries, fastrand::f64())).await;
            retry.pace.turn().await;
        };
        if !retry.unless_over(&plan, wait).await {
            return None;
        }
        self.lane.attempt(tries + 1);
        if !C::DEFER_CLAIM {
            self.began = Some(Instant::now());
            return Some(Ok(()));
        }
        while !self.lane.try_acquire() {
            let wait = sleep(Duration::from_millis(10));
            if !retry.unless_over(&plan, wait).await {
                return None;
            }
        }
        self.began = Some(Instant::now());
        let mut ready = Ok(());
        let prepare = async { ready = self.lane.prepare(index).await };
        if !retry.unless_over(&plan, prepare).await {
            self.lane.leave();
            return None;
        }
        self.lane.claimed();
        if C::TIME_FROM_CLAIM {
            self.began = Some(Instant::now());
        }
        Some(ready)
    }

    /// An attempt has failed.
    fn fail(&mut self) {
        if C::DEFER_CLAIM {
            self.lane.settled(None);
        }
        if let Some(retry) = &self.plan.retry {
            retry.failed.fetch_add(1, Relaxed);
        }
    }

    /// There is no further one.
    fn give_up(&mut self, index: u64) {
        if let Some(reason) = self.waiting.take() {
            self.plan.storage_error.get_or_init(|| reason);
        }
        if let Some(gone) = &self.plan.gone {
            gone.add(self.plan.row(index));
        }
        self.settled = true;
    }
}

impl<C: Repeating> Located for Lane<C> {
    fn path(&self) -> &str {
        self.lane.path()
    }
}

impl<C: Repeating> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = {
        assert!(!C::WAITS, "the turns of such a load are all chosen here");
        true
    };

    fn ready(&mut self) -> bool {
        self.lane.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.lane.try_acquire()
    }

    async fn admit(&mut self, index: u64) -> Option<u64> {
        let plan = self.plan.clone();
        let retry = plan.retry.as_ref()?;
        // It has one already if somebody else has chosen it.
        match plan.gone.as_ref().filter(|gone| gone.replaces(index)) {
            Some(gone) if !retry.pace.turn_for(gone).await => None,
            Some(gone) => gone.next(|index| plan.row(index)).await,
            None => {
                retry.pace.turn().await;
                Some(index)
            }
        }
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.lane.attempt(0);
        self.unready = self.lane.prepare(index).await.err();
        Ok(())
    }

    fn claimed(&mut self) {
        self.lane.claimed();
    }

    fn settled(&mut self, result: Option<&Sample>) {
        if !self.settled {
            self.lane.settled(result);
        }
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let result = self.perform(index).await;
        self.plan.items.release(self.plan.row(index));
        result
    }

    fn has_failed(&mut self) -> bool {
        let Some(reason) = self.waiting.take() else {
            return false;
        };
        self.plan.storage_error.get_or_init(|| reason);
        // The engine may have dropped it while it prepared the next attempt.
        self.lane.leave();
        true
    }

    fn began(&self) -> Option<Instant> {
        self.began
    }
}

impl<C: Repeating> Lane<C> {
    /// Try until the operation has succeeded, or cannot do so any more.
    async fn perform(&mut self, index: u64) -> Result<Sample, Failure> {
        (self.settled, self.began) = (false, None);
        if !C::DEFER_CLAIM {
            self.lane.attempt(0);
        }
        let mut ready = self.unready.take().map_or(Ok(()), Err);
        let mut tries = 0;
        loop {
            let result = match ready {
                Ok(()) => self.lane.issue(index).await,
                Err(failure) => Err(failure),
            };
            let failure = match result {
                Ok(sample) => return Ok(sample),
                Err(failure) => failure,
            };
            self.fail();
            let Failure::Passing(reason) = failure else {
                self.give_up(index);
                return Err(failure);
            };
            self.waiting = Some(reason);
            let Some(next) = self.again(index, tries).await else {
                self.give_up(index);
                return Err(Failure::Storage);
            };
            if let Some((retry, reason)) = self.plan.retry.as_ref().zip(self.waiting.take()) {
                retry.followed.fetch_add(1, Relaxed);
                retry.first.get_or_init(|| reason);
            }
            (ready, tries) = (next, tries + 1);
        }
    }
}

/// A load whose operations are tried again, on any route.
pub(crate) struct Retrying<W>(pub Arc<W>, pub Arc<Plan>);

impl<W: Workload<Client: Repeating>> Workload for Retrying<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            lane: self.0.connect(shard, lane)?,
            plan: self.1.clone(),
            unready: None,
            settled: false,
            waiting: None,
            began: None,
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.0.byte_progress()
    }
    fn gives_up(&self) -> bool {
        self.0.gives_up()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.0.close_window(stop, in_flight);
        if let Some(retry) = &self.1.retry {
            // An operation that waits for another attempt has failed.
            retry.closed.send_replace(true);
        }
    }
}

#[test]
fn only_some_loads_try_again() {
    use serde_json::json;
    let settings = |retry: bool, limit: i64| json!({"load": {"op": {"retry": retry, "retryLimit": limit}}, "storage": {"driver": {"type": "s3"}}});
    let parse = |v: &Value, op, kind| parse(v, op, kind);
    let (read, ordinary) = (OpType::Read, StepKind::Ordinary);
    assert_eq!(parse(&settings(true, 3), read, ordinary), Ok(Some(3)));
    assert_eq!(parse(&settings(true, 0), read, ordinary), Ok(None));
    assert_eq!(
        parse(&settings(false, -1), OpType::List, ordinary),
        Ok(None)
    );
    assert_eq!(
        parse(
            &settings(true, i64::MAX),
            OpType::Update,
            StepKind::Weighted
        ),
        Ok(Some(u32::MAX))
    );
    assert!(parse(&settings(true, -1), read, ordinary).is_err());
    assert!(parse(&settings(true, 3), OpType::List, ordinary).is_err());
    assert!(parse(&settings(true, 3), OpType::Create, StepKind::Mixed).is_err());
    let mut tables = settings(true, 3);
    tables["storage"]["driver"]["type"] = json!("s3-tables");
    assert!(parse(&tables, OpType::Create, ordinary).is_err());
    // These do it themselves.
    let mut ranges = settings(true, 3);
    ranges["load"]["op"]["read"] = json!({"range": {"size": "1KB"}});
    assert_eq!(parse(&ranges, read, ordinary), Ok(None));
}
