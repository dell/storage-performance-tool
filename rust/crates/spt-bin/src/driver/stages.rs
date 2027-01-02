//! Several loads that run as one step. In a pipeline each one works on the
//! objects that the load before it has finished. Weighted loads share the
//! operations of the step instead.
use super::{by_bucket::Located, *};
use std::{
    collections::{BTreeMap, VecDeque},
    pin::pin,
    sync::atomic::Ordering::{Acquire, Release},
};
use tokio::{sync::Notify, time::sleep_until};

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

/// How long `item.output.delay` in the settings of a load is.
pub(crate) fn delay(v: &Value) -> Result<Duration, &'static str> {
    let delay = &v["item"]["output"]["delay"];
    if delay.is_null() {
        return Ok(Duration::ZERO);
    }
    let seconds = delay.as_u64().map(Duration::from_secs);
    seconds
        .or_else(|| spt_core::parse_duration(delay.as_str()?))
        .filter(|delay| *delay <= Duration::from_secs(365 * 86400))
        .ok_or("invalid item.output.delay")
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
        let waiting = positive(&output["queue"]["limit"], "item.output.queue.limit")?;
        Ok(Self {
            delay: delay(v)?,
            waiting: usize::try_from(waiting).unwrap_or(usize::MAX),
            weight: number(&v["load"]["op"]["weight"], "load.op.weight")?,
            queued: positive(
                &v["storage"]["driver"]["limit"]["queue"]["input"],
                "storage.driver.limit.queue.input",
            )?,
            recycle: v["load"]["op"]["recycle"]["mode"] == true,
        })
    }

    /// New objects never repeat, whatever the settings of the step say.
    pub fn repeating(self, recycle: bool) -> Self {
        Self { recycle, ..self }
    }

    /// Whether the load can get operations beside others.
    pub fn has_weight(&self) -> bool {
        self.weight > 0
    }
}

/// The objects that a load works on, one after the other.
pub(crate) struct Handoff {
    queue: Mutex<Queue>,
    /// Something came, or nothing more will.
    news: Notify,
    /// There is room again.
    room: Notify,
    /// Nothing will ever come again.
    dry: Notify,
    delay: Duration,
    limit: usize,
    /// As in v5, the load takes an object again once it has had all of them
    /// and has finished this one successfully.
    again: bool,
    /// They are the load's own, and not those of the load before it.
    own: bool,
}

#[derive(Default)]
struct Queue {
    /// Finished by the load before, with the time at which they are old enough.
    rows: VecDeque<(u64, Instant)>,
    /// The load's own ones that it has not taken yet.
    fresh: std::ops::Range<u64>,
    /// Nothing more comes.
    ended: bool,
    /// Nobody takes anything any more.
    left: bool,
    /// Taken, but no operation on them has started yet.
    held: usize,
    given: u64,
    /// Those to take again.
    back: VecDeque<u64>,
    /// Taken by a load that can take them again, and not finished.
    used: usize,
}

impl Queue {
    /// Whether nothing will ever be there to take.
    fn is_dry(&self) -> bool {
        self.ended
            && self.used == 0
            && self.rows.is_empty()
            && self.fresh.is_empty()
            && self.back.is_empty()
    }
}

/// An object that a lane has taken. It gives up if this is dropped.
struct Held<'a>(&'a Handoff);

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.0.give_up();
    }
}

impl Handoff {
    fn new(from: &Settings, to: &Settings) -> Self {
        Self {
            queue: Mutex::default(),
            news: Notify::new(),
            room: Notify::new(),
            dry: Notify::new(),
            delay: from.delay,
            limit: from.waiting,
            again: to.recycle,
            own: false,
        }
    }

    /// Of a load that repeats its own objects.
    fn own(rows: u64) -> Self {
        Self {
            queue: Mutex::new(Queue {
                fresh: 0..rows,
                ended: true,
                ..Queue::default()
            }),
            news: Notify::new(),
            room: Notify::new(),
            dry: Notify::new(),
            delay: Duration::ZERO,
            limit: 0,
            again: true,
            own: true,
        }
    }

    /// Take rows with the time at which each operation has ended. Never waits,
    /// so that an operation ends when its request does. The load waits for
    /// [Self::has_room] before it starts the next one.
    fn give(&self, rows: impl IntoIterator<Item = (u64, Instant)>) {
        let mut queue = self.queue.lock().unwrap();
        if queue.left {
            return;
        }
        for (row, finished) in rows {
            queue.given += 1;
            queue.rows.push_back((row, finished + self.delay));
            self.news.notify_one();
        }
    }

    /// Wait until another object can be given. This does not end if nobody
    /// takes any more, because that stops the load.
    async fn has_room(&self) {
        loop {
            let mut room = pin!(self.room.notified());
            // Listen first, so that no notice is missed after the look.
            room.as_mut().enable();
            {
                let queue = self.queue.lock().unwrap();
                if !queue.left && queue.rows.len() < self.limit {
                    return;
                }
            }
            room.await;
        }
    }

    /// The oldest object, once it is old enough. None if nothing comes. The
    /// lane holds it until [Self::start] or [Self::give_up].
    async fn take(&self) -> Option<u64> {
        loop {
            let mut news = pin!(self.news.notified());
            news.as_mut().enable();
            let taken = {
                let mut queue = self.queue.lock().unwrap();
                let taken = if let Some((row, ready)) = queue.rows.pop_front() {
                    if queue.rows.len() + 1 == self.limit {
                        self.room.notify_waiters();
                    }
                    Some((row, Some(ready)))
                } else if let Some(row) = queue.fresh.next() {
                    Some((row, None))
                } else if queue.ended {
                    queue.back.pop_front().map(|row| (row, None))
                } else {
                    None
                };
                if taken.is_some() {
                    queue.held += 1;
                    queue.used += usize::from(self.again);
                } else if queue.is_dry() {
                    return None;
                }
                taken
            };
            let Some((row, ready)) = taken else {
                news.await;
                continue;
            };
            let held = Held(self);
            if let Some(ready) = ready.filter(|ready| *ready > Instant::now()) {
                sleep_until(ready.into()).await;
            }
            std::mem::forget(held);
            return Some(row);
        }
    }

    /// An operation on an object that was taken starts.
    fn start(&self) {
        self.queue.lock().unwrap().held -= 1;
    }

    /// There will be none.
    fn give_up(&self) {
        let mut queue = self.queue.lock().unwrap();
        queue.held -= 1;
        if self.again {
            queue.used -= 1;
            self.tell_if_dry(&queue);
        }
    }

    /// The operation has ended. As in v5, no other one follows on an object
    /// that has failed.
    fn finish(&self, row: u64, succeeded: bool) {
        if !self.again {
            return;
        }
        let mut queue = self.queue.lock().unwrap();
        queue.used -= 1;
        if succeeded {
            queue.back.push_back(row);
            self.news.notify_one();
        }
        self.tell_if_dry(&queue);
    }

    fn tell_if_dry(&self, queue: &Queue) {
        if queue.is_dry() {
            self.news.notify_waiters();
            self.dry.notify_waiters();
        }
    }

    /// Wait until nothing will ever be there to take. Only for a load's own
    /// objects.
    async fn dry(&self) {
        loop {
            let mut dry = pin!(self.dry.notified());
            dry.as_mut().enable();
            if self.queue.lock().unwrap().is_dry() {
                return;
            }
            dry.await;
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
    }

    /// Whether an operation on the last object has started.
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

/// How the loads stop each other, so that none goes on with nothing to do.
struct Signals {
    /// In the order of the loads.
    loads: Box<[Signal]>,
    /// The step itself stops, and no load starts anything new.
    over: AtomicBool,
}

#[derive(Default)]
struct Signal {
    /// Why, unless the whole step stops.
    told: OnceLock<Stop>,
    stop: AtomicBool,
    /// It has stopped because of that, and not by itself.
    obeyed: AtomicBool,
}

/// The place of a load among the others.
pub(crate) struct Stage {
    signals: Arc<Signals>,
    place: usize,
    from: Option<Arc<Handoff>>,
    to: Option<Arc<Handoff>>,
    /// As in v5, a load that repeats its objects hands each of them over
    /// once, at its end, if the last operation on it succeeded. This has the
    /// time at which that one ended.
    latest: Option<Mutex<BTreeMap<u64, Instant>>>,
    weight: Option<Arc<Weights>>,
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
    fn signals(loads: usize) -> Arc<Signals> {
        Arc::new(Signals {
            loads: (0..loads).map(|_| Signal::default()).collect(),
            over: AtomicBool::new(false),
        })
    }

    pub fn pipeline(loads: &[Settings]) -> Vec<Self> {
        let signals = Self::signals(loads.len());
        let mut from = None;
        (0..loads.len())
            .map(|i| {
                let to = loads
                    .get(i + 1)
                    .map(|next| Arc::new(Handoff::new(&loads[i], next)));
                let latest = loads[i].recycle && to.is_some();
                Self {
                    signals: signals.clone(),
                    place: i,
                    from: std::mem::replace(&mut from, to.clone()),
                    to,
                    latest: latest.then(Mutex::default),
                    weight: None,
                }
            })
            .collect()
    }

    pub fn weighted(weights: &Arc<Weights>, loads: usize) -> Vec<Self> {
        let signals = Self::signals(loads);
        (0..loads)
            .map(|place| Self {
                signals: signals.clone(),
                place,
                from: None,
                to: None,
                latest: None,
                weight: Some(weights.clone()),
            })
            .collect()
    }

    /// Repeat the load's own objects, of which there are `rows`.
    pub fn repeat(&mut self, rows: u64) {
        self.from
            .get_or_insert_with(|| Arc::new(Handoff::own(rows)));
    }

    /// Wait for the next operation. None ends the lane. An object that this
    /// gives out is waiting until [Self::start] or [Self::give_up].
    pub async fn admit(&self) -> Option<Turn> {
        if let Some(weights) = &self.weight {
            let turn = weights.turn(self.place);
            let goes_on = match &self.from {
                // Without an object it has no use for a turn.
                Some(from) => tokio::select! {
                    biased;
                    goes_on = turn => goes_on,
                    () = from.dry() => false,
                },
                None => turn.await,
            };
            if !goes_on {
                return None;
            }
        }
        if let Some(to) = &self.to {
            to.has_room().await;
        }
        match &self.from {
            Some(from) => from.take().await.map(Turn::Handed),
            None => Some(Turn::Own),
        }
    }

    /// The operation that [Self::admit] allowed starts now.
    pub fn start(&self) {
        if let Some(from) = &self.from {
            from.start();
        }
    }

    /// It never will.
    pub fn give_up(&self) {
        if let Some(from) = &self.from {
            from.give_up();
        }
    }

    /// Whether no load of the step needs an object any more after an operation
    /// of this one on it has failed. Later ones never get it, and only a load
    /// that counts through its own objects can come back to it.
    fn is_last(&self) -> bool {
        self.from.is_some() || (self.to.is_some() && self.latest.is_none())
    }

    /// The operation with this `index` has ended, which was on the object at
    /// `row`, or never will.
    pub fn settle(&self, index: u64, row: u64, succeeded: bool) {
        if let Some(latest) = &self.latest {
            let mut latest = latest.lock().unwrap();
            if succeeded {
                latest.insert(row, Instant::now());
            } else {
                latest.remove(&row);
            }
        } else if let Some(to) = self.to.as_ref().filter(|_| succeeded) {
            to.give([(row, Instant::now())]);
        }
        // Another lane can take it again from here on.
        if let Some(from) = &self.from {
            from.finish(index, succeeded);
        }
    }

    /// Likewise, but the stop has cut the operation off.
    fn cut(&self, index: u64) {
        if let Some(from) = &self.from {
            from.finish(index, false);
        }
    }

    /// The load starts no further operation because of `stop`, and may still
    /// wait for some. Stop those that have nothing more to do without it.
    pub fn stopped(&self, stop: Stop) {
        let tell = |place: usize, reason| {
            let signal = &self.signals.loads[place];
            let _ = signal.told.set(reason);
            signal.stop.store(true, Release);
        };
        let tell_others = || {
            let places = 0..self.signals.loads.len();
            let others = places.filter(|place| *place != self.place);
            others.for_each(|place| tell(place, stop));
        };
        match stop {
            // Another load has told this one.
            Stop::Cancelled if self.own().told.get().is_some() => {}
            // Without it, the step cannot succeed any more.
            Stop::Cancelled | Stop::Error => self.stop_all(),
            // All loads have the same time and the same scenario, and a step
            // without progress fails.
            Stop::Deadline | Stop::Script | Stop::NoByteProgress => {
                self.signals.over.store(true, Release);
                tell_others();
            }
            // Nobody takes what these still finish.
            _ if self.weight.is_none() => {
                let before = (0..self.place).rev();
                before.for_each(|place| tell(place, Stop::Exhausted));
            }
            // As in a step with one load.
            Stop::FailureLimit => tell_others(),
            Stop::ByteLimit | Stop::Exhausted => {}
        }
    }

    pub fn stop_all(&self) {
        self.signals.over.store(true, Release);
        for signal in &self.signals.loads {
            signal.stop.store(true, Release);
        }
    }

    fn own(&self) -> &Signal {
        &self.signals.loads[self.place]
    }

    /// Ends the load once it is set.
    pub fn stop(&self) -> &AtomicBool {
        &self.own().stop
    }

    /// Why the load has stopped, if its engine says `stop`.
    pub fn reason(&self, stop: Stop) -> Stop {
        match self.own().told.get() {
            Some(reason) if stop == Stop::Cancelled => {
                self.own().obeyed.store(true, Release);
                *reason
            }
            _ => stop,
        }
    }

    /// Whether the load has stopped because of another one.
    pub fn was_told(&self) -> bool {
        self.own().obeyed.load(Acquire)
    }

    /// The load has ended, with all its operations.
    pub fn end(&self) {
        if let Some(to) = &self.to {
            // The next load may not know yet that the step stops.
            if let Some(latest) = &self.latest
                && !self.signals.over.load(Acquire)
            {
                let latest = std::mem::take(&mut *latest.lock().unwrap());
                let mut rows: Vec<_> = latest.into_iter().collect();
                rows.sort_by_key(|(_, finished)| *finished);
                to.give(rows);
            }
            to.end();
        }
        if let Some(from) = &self.from {
            from.leave();
        }
        if let Some(weights) = &self.weight {
            weights.retire(self.place);
        }
    }

    /// Whether the load has started on its last object.
    pub fn is_exhausted(&self) -> bool {
        self.from
            .as_ref()
            .is_some_and(|from| !from.again && from.is_over())
    }

    /// How many objects this load has got from the one before it.
    pub fn given(&self) -> Option<u64> {
        let from = self.from.as_ref().filter(|from| !from.own)?;
        Some(from.queue.lock().unwrap().given)
    }
}

/// A load of such a step, on any route.
pub(crate) struct Staged<W>(pub Arc<W>, pub Arc<Plan>);

pub(crate) struct StagedLane<C> {
    lane: C,
    plan: Arc<Plan>,
    /// Of the operation, and of the object that it works on.
    index: u64,
    row: u64,
    state: Operation,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Operation {
    None,
    /// It has an object, and has not started yet.
    Waits,
    Runs,
}

impl<C> StagedLane<C> {
    fn stage(&self) -> &Stage {
        self.plan.stage.as_ref().expect("one of several loads")
    }

    fn start(&mut self) {
        self.state = Operation::Runs;
        self.stage().start();
    }

    fn settle(&mut self, succeeded: bool) {
        self.state = Operation::None;
        settle(&self.plan, self.index, self.row, succeeded);
    }
}

/// The operation with this `index`, which was on the object at `row`, has ended
/// or never will. Nothing happens if the step has only one load.
pub(crate) fn settle(plan: &Plan, index: u64, row: u64, succeeded: bool) {
    let Some(stage) = &plan.stage else { return };
    if stage.is_last() && (!succeeded || plan.items.ends()) {
        plan.items.forget(row);
    }
    // A later load can still be at work on other operations with an object of
    // which one has failed.
    let is_new = plan.op == OpType::Create && !succeeded;
    if is_new || stage.is_last() && plan.items.ends() {
        plan.items.forget_name(row);
    }
    stage.settle(index, row, succeeded);
}

/// Likewise, but the stop has cut the operation off. What the one before it
/// said about the object still holds.
pub(crate) fn cut(plan: &Plan, index: u64) {
    if let Some(stage) = &plan.stage {
        stage.cut(index);
    }
}

impl<C> Drop for StagedLane<C> {
    fn drop(&mut self) {
        match self.state {
            Operation::None => {}
            Operation::Waits => self.stage().give_up(),
            // Nobody knows what became of it.
            Operation::Runs => self.settle(false),
        }
    }
}

impl<C: Located> Located for StagedLane<C> {
    fn path(&self) -> &str {
        self.lane.path()
    }
}

impl<C: Connection> Connection for StagedLane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = true;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        let turn = self.stage().admit().await?;
        self.state = Operation::Waits;
        // A load with handed objects neither repeats nor shuffles by index.
        self.index = turn.index(index);
        if C::WAITS {
            self.index = self.lane.admit(self.index).await?;
        }
        self.row = self.plan.row(self.index);
        Some(self.index)
    }

    fn ready(&mut self) -> bool {
        self.lane.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.lane.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.lane.prepare(index).await
    }

    fn claimed(&mut self) {
        self.start();
        self.lane.claimed();
    }

    /// Only for a deferred claim, which can fail before it is issued.
    fn settled(&mut self, result: Option<&Sample>) {
        self.lane.settled(result);
        self.settle(result.is_some());
    }

    fn has_failed(&mut self) -> bool {
        self.lane.has_failed()
    }

    fn began(&self) -> Option<Instant> {
        self.lane.began()
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        if !C::DEFER_CLAIM {
            self.start();
        }
        let result = self.lane.issue(index).await;
        if !C::DEFER_CLAIM {
            self.settle(result.is_ok());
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
            index: 0,
            row: 0,
            state: Operation::None,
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
        let stage = self.1.stage.as_ref().expect("one of several loads");
        stage.stopped(stop);
        self.0.close_window(stage.reason(stop), in_flight)
    }
}

#[cfg(test)]
mod tests;
