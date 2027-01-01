//! Several loads that run as one step. In a pipeline each one works on the
//! objects that the load before it has finished. Weighted loads share the
//! operations of the step instead.
use super::*;
use std::{
    collections::{BTreeSet, VecDeque},
    pin::pin,
};
use tokio::{sync::Notify, time::sleep_until};

/// The most loads that a step can have.
pub(crate) const MOST: usize = 64;

/// The part of v5 that writes the line about the weights.
pub(crate) const WEIGHTED: &str = "WeightedLoadStepClient";
pub(crate) const PIPELINE: &str = "PipelineLoadStepClient";

/// What the settings of a load say about the others.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    /// How old a finished object has to be for the next load.
    delay: Duration,
    /// The finished objects that can wait for the next load.
    waiting: usize,
    weight: i64,
    /// The operations that v5 lets wait for a connection.
    queued: u64,
    recycle: bool,
}

impl Settings {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let output = &v["item"]["output"];
        let number = |value: &Value, key: &str| {
            let n = value.as_i64().or_else(|| value.as_str()?.parse().ok());
            n.ok_or_else(|| format!("{key} requires an integer"))
        };
        let positive = |value: &Value, key: &str| match number(value, key)? {
            n if n > 0 => Ok(n as u64),
            _ => Err(format!("{key} requires a positive integer")),
        };
        let delay = &output["delay"];
        let delay = delay
            .as_u64()
            .map(Duration::from_secs)
            .or_else(|| spt_core::parse_duration(delay.as_str()?))
            .filter(|delay| *delay <= Duration::from_secs(365 * 86400))
            .ok_or("invalid item.output.delay")?;
        let waiting = positive(&output["queue"]["limit"], "item.output.queue.limit")?;
        Ok(Self {
            delay,
            waiting: usize::try_from(waiting).unwrap_or(usize::MAX),
            weight: number(&v["load"]["op"]["weight"], "load.op.weight")?,
            queued: positive(
                &v["storage"]["driver"]["limit"]["queue"]["input"],
                "storage.driver.limit.queue.input",
            )?,
            recycle: v["load"]["op"]["recycle"]["mode"] == true,
        })
    }

    /// Whether the load can get operations beside others.
    pub fn has_weight(&self) -> bool {
        self.weight > 0
    }
}

/// The objects that a load has finished, on their way to the next one.
pub(crate) struct Handoff {
    queue: Mutex<Queue>,
    /// Something came, or nothing more will.
    news: Notify,
    /// There is room again, or nobody takes anything any more.
    room: Notify,
    delay: Duration,
    limit: usize,
    /// The next load starts again with the first object after the last.
    again: bool,
}

#[derive(Default)]
struct Queue {
    rows: VecDeque<(u64, Instant)>,
    /// Nothing more comes.
    ended: bool,
    /// Nobody takes anything any more.
    left: bool,
    /// Taken, but not old enough yet.
    held: usize,
    given: u64,
    taken: Vec<u64>,
    turn: usize,
}

impl Queue {
    /// The next one of those that were here before.
    fn repeat(&mut self) -> Option<u64> {
        let row = *self.taken.get(self.turn)?;
        self.turn = (self.turn + 1) % self.taken.len();
        Some(row)
    }
}

/// Counts an object that waits for its time, also when the lane gives up.
struct Held<'a>(&'a Mutex<Queue>);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().held -= 1;
    }
}

impl Handoff {
    fn new(from: &Settings, to: &Settings) -> Self {
        Self {
            queue: Mutex::default(),
            news: Notify::new(),
            room: Notify::new(),
            delay: from.delay,
            limit: from.waiting,
            again: to.recycle,
        }
    }

    /// Never waits, so that an operation ends when its request does. The
    /// load waits for [Self::has_room] before it starts the next one.
    fn give(&self, rows: impl IntoIterator<Item = u64>) {
        let ready = Instant::now() + self.delay;
        let mut queue = self.queue.lock().unwrap();
        for row in rows {
            queue.given += 1;
            if !queue.left {
                queue.rows.push_back((row, ready));
                self.news.notify_one();
            }
        }
    }

    async fn has_room(&self) {
        loop {
            let mut room = pin!(self.room.notified());
            // Listen first, so that no notice is missed after the look.
            room.as_mut().enable();
            {
                let queue = self.queue.lock().unwrap();
                if queue.left || queue.rows.len() < self.limit {
                    return;
                }
            }
            room.await;
        }
    }

    /// The oldest object, once it is old enough. None if nothing comes.
    async fn take(&self) -> Option<u64> {
        loop {
            let mut news = pin!(self.news.notified());
            news.as_mut().enable();
            let taken = {
                let mut queue = self.queue.lock().unwrap();
                if let Some((row, ready)) = queue.rows.pop_front() {
                    if queue.rows.len() + 1 == self.limit {
                        self.room.notify_waiters();
                    }
                    if self.again {
                        queue.taken.push(row);
                    }
                    queue.held += 1;
                    Some((row, ready, Held(&self.queue)))
                } else if queue.ended {
                    return queue.repeat();
                } else {
                    None
                }
            };
            if let Some((row, ready, _held)) = taken {
                if ready > Instant::now() {
                    sleep_until(ready.into()).await;
                }
                return Some(row);
            }
            news.await;
        }
    }

    /// No further object comes.
    fn end(&self) {
        self.queue.lock().unwrap().ended = true;
        self.news.notify_waiters();
    }

    /// No further object is taken.
    fn leave(&self) {
        self.queue.lock().unwrap().left = true;
        self.room.notify_waiters();
    }

    /// Whether the last object was taken.
    fn is_over(&self) -> bool {
        let queue = self.queue.lock().unwrap();
        queue.ended && queue.rows.is_empty() && queue.held == 0
    }
}

/// How weighted loads share the operations. As in v5, a cycle gives each load
/// as many as its weight, and the next one starts once every load has queued
/// its share. A weight therefore limits what a load is offered: only after
/// [Settings::queued] of them wait does a slow load hold back the others.
pub(crate) struct Weights {
    shares: Mutex<Vec<Share>>,
    changed: Notify,
}

#[derive(Clone, Copy, Debug)]
struct Share {
    /// As in the settings.
    written: u64,
    /// What a cycle gives, 0 once the load is complete.
    weight: u64,
    /// Given and not started yet.
    open: u64,
    /// As many can be open when a cycle starts.
    queue: u64,
    /// What the load can still be given.
    budget: u64,
}

impl Share {
    fn holds_back(&self) -> bool {
        self.weight > 0 && self.open > self.queue
    }
}

/// A shorter cycle would let the loads of v5 wait for each other too often.
const SHORTEST_CYCLE: u64 = 100;

fn scale(shares: &mut [Share]) {
    let live = |share: &Share| if share.budget > 0 { share.written } else { 0 };
    let sum = shares.iter().map(live).fold(0, u64::saturating_add);
    let factor = SHORTEST_CYCLE.div_ceil(sum.max(1)).max(1);
    for share in shares {
        share.weight = live(share).saturating_mul(factor);
    }
}

impl Weights {
    /// Of each load its settings, the number of operations if that is known,
    /// of its items, and of those at the same time.
    pub fn new(loads: &[(Settings, Option<u64>, Option<u64>, usize)]) -> Self {
        let mut shares: Vec<_> = loads
            .iter()
            .map(|(settings, count, items, concurrency)| Share {
                written: u64::try_from(settings.weight).unwrap_or(0),
                weight: 0,
                open: 0,
                queue: match items {
                    // An object that is in use cannot wait as well.
                    Some(items) if settings.recycle => settings
                        .queued
                        .min(items.saturating_sub(*concurrency as u64)),
                    _ => settings.queued,
                },
                budget: count.unwrap_or(u64::MAX),
            })
            .collect();
        scale(&mut shares);
        Self {
            shares: Mutex::new(shares),
            changed: Notify::new(),
        }
    }

    /// What v5 logs if a cycle differs from the weights in the settings.
    pub fn note(&self) -> Option<String> {
        let shares = self.shares.lock().unwrap();
        let list = |number: fn(&Share) -> u64| {
            let numbers: Vec<_> = shares.iter().map(|s| number(s).to_string()).collect();
            format!("[{}]", numbers.join(", "))
        };
        let (written, cycle) = (list(|share| share.written), list(|share| share.weight));
        (written != cycle).then(|| {
            format!(
                "Weights {written}: the positive ones sum below {SHORTEST_CYCLE}, so the weight throttle uses {cycle}"
            )
        })
    }

    /// Wait for the next operation of a load. `false` if it gets no more.
    async fn turn(&self, load: usize) -> bool {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            {
                let mut shares = self.shares.lock().unwrap();
                while shares[load].open == 0 {
                    // Nothing can change that.
                    if shares[load].budget == 0 || shares.iter().all(|share| share.weight == 0) {
                        return false;
                    }
                    if shares[load].weight == 0 || shares.iter().any(Share::holds_back) {
                        break;
                    }
                    let mut complete = false;
                    for share in shares.iter_mut() {
                        let given = share.weight.min(share.budget);
                        share.open += given;
                        if share.budget != u64::MAX {
                            share.budget -= given;
                            complete |= given > 0 && share.budget == 0;
                        }
                    }
                    if complete {
                        scale(&mut shares);
                        // Without any weight left, the others end.
                        self.changed.notify_waiters();
                    }
                }
                let held = shares[load].holds_back();
                if let Some(open) = shares[load].open.checked_sub(1) {
                    shares[load].open = open;
                    if held && !shares[load].holds_back() {
                        self.changed.notify_waiters();
                    }
                    return true;
                }
            }
            changed.await;
        }
    }

    /// The load has ended. The others share what it would have been given.
    fn retire(&self, load: usize) {
        let mut shares = self.shares.lock().unwrap();
        shares[load].budget = 0;
        shares[load].open = 0;
        scale(&mut shares);
        self.changed.notify_waiters();
    }
}

/// The place of a load among the others.
pub(crate) struct Stage {
    from: Option<Arc<Handoff>>,
    to: Option<Arc<Handoff>>,
    /// As in v5, a load that repeats its objects hands each of them over
    /// once, at its end, if the last operation on it succeeded.
    latest: Option<Mutex<BTreeSet<u64>>>,
    weight: Option<(Arc<Weights>, usize)>,
}

/// What a lane works on next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Turn {
    /// The next one of the load's own items.
    Own,
    /// An object that the load before this one has finished.
    Handed(u64),
}

impl Turn {
    /// What takes the place of the operation's index.
    pub fn index(self, own: u64) -> u64 {
        match self {
            Self::Own => own,
            Self::Handed(row) => row,
        }
    }
}

impl Stage {
    pub fn pipeline(loads: &[Settings]) -> Vec<Self> {
        let mut from = None;
        (0..loads.len())
            .map(|i| {
                let to = loads
                    .get(i + 1)
                    .map(|next| Arc::new(Handoff::new(&loads[i], next)));
                let latest = loads[i].recycle && to.is_some();
                Self {
                    from: std::mem::replace(&mut from, to.clone()),
                    to,
                    latest: latest.then(Mutex::default),
                    weight: None,
                }
            })
            .collect()
    }

    pub fn weighted(weights: &Arc<Weights>, loads: usize) -> Vec<Self> {
        (0..loads)
            .map(|i| Self {
                from: None,
                to: None,
                latest: None,
                weight: Some((weights.clone(), i)),
            })
            .collect()
    }

    /// Wait for the next operation. None ends the lane.
    pub async fn admit(&self) -> Option<Turn> {
        if let Some((weights, load)) = &self.weight
            && !weights.turn(*load).await
        {
            return None;
        }
        if let Some(to) = &self.to {
            to.has_room().await;
        }
        match &self.from {
            Some(from) => from.take().await.map(Turn::Handed),
            None => Some(Turn::Own),
        }
    }

    /// The operation on the object at `row` has ended.
    pub fn settle(&self, row: u64, succeeded: bool) {
        let Some(to) = &self.to else {
            return;
        };
        if let Some(latest) = &self.latest {
            let mut latest = latest.lock().unwrap();
            if succeeded {
                latest.insert(row);
            } else {
                latest.remove(&row);
            }
        } else if succeeded {
            to.give([row]);
        }
    }

    /// The load has ended, with all its operations.
    pub fn end(&self) {
        if let Some(to) = &self.to {
            if let Some(latest) = &self.latest {
                to.give(std::mem::take(&mut *latest.lock().unwrap()));
            }
            to.end();
        }
        if let Some(from) = &self.from {
            from.leave();
        }
        if let Some((weights, load)) = &self.weight {
            weights.retire(*load);
        }
    }

    /// Whether the load has started on its last object.
    pub fn is_exhausted(&self) -> bool {
        self.from
            .as_ref()
            .is_some_and(|from| !from.again && from.is_over())
    }

    /// How many objects the load before this one has finished.
    pub fn given(&self) -> Option<u64> {
        let from = self.from.as_ref()?;
        Some(from.queue.lock().unwrap().given)
    }
}

/// A load of such a step, on any route.
pub(crate) struct Staged<W>(pub Arc<W>, pub Arc<Plan>);

pub(crate) struct StagedLane<C> {
    lane: C,
    plan: Arc<Plan>,
    turn: Turn,
    row: u64,
}

impl<C> StagedLane<C> {
    fn stage(&self) -> &Stage {
        self.plan.stage.as_ref().expect("one of several loads")
    }

    /// A load with handed objects neither repeats nor shuffles by index.
    fn index(&mut self, index: u64) -> u64 {
        let index = self.turn.index(index);
        self.row = self.plan.row(index);
        index
    }
}

impl<C: Connection> Connection for StagedLane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const WAITS: bool = true;

    async fn admit(&mut self) -> bool {
        match self.stage().admit().await {
            Some(turn) => {
                self.turn = turn;
                true
            }
            None => false,
        }
    }

    fn ready(&mut self) -> bool {
        self.lane.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.lane.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        let index = self.index(index);
        self.lane.prepare(index).await
    }

    fn claimed(&mut self) {
        self.lane.claimed();
    }

    /// Only for a deferred claim, which can fail before it is issued.
    fn settled(&mut self, result: Option<&Sample>) {
        self.lane.settled(result);
        self.stage().settle(self.row, result.is_some());
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let index = self.index(index);
        let result = self.lane.issue(index).await;
        if !C::DEFER_CLAIM {
            self.stage().settle(self.row, result.is_ok());
        }
        result
    }
}

impl<W: Workload> Workload for Staged<W> {
    type Client = StagedLane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(StagedLane {
            lane: self.0.connect(shard, lane)?,
            plan: self.1.clone(),
            turn: Turn::Own,
            row: 0,
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.0.byte_progress()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.0.close_window(stop, in_flight)
    }
}

#[cfg(test)]
mod tests;
