//! Loads that store or read large objects in parts, which several lanes send
//! at the same time. An object counts once, when all of it has arrived. If the
//! step stops first, its upload is aborted.
use super::{
    carrier::{Carrier, Trouble},
    integrity::{self, Identity},
    mixed::Choice,
    paths::evidence,
    stages::{self, Stage},
    *,
};
use crate::artifacts;
use board::{Board, End, Ending, How, Job, Limits, Object, Open, Part, Timing};
use journal::{Fate, Journal};
use serde_json::json;
use spt_core::{range::Span, versions};
use spt_driver_s3::{
    multipart::{self, Action, Reply},
    range,
};
use spt_engine::{ByteProgress, CustodyTotals, Desk, Report};
use spt_integrity::metadata::Observer;
use std::{
    sync::atomic::AtomicU64,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    task::yield_now,
    time::{sleep, sleep_until},
};

mod board;
mod journal;
mod settings;
pub(crate) use journal::{LIFECYCLE, LIFECYCLE_HEADER, PARTS, PARTS_HEADER};
pub(crate) use settings::{Settings, are_asked};

/// How long a lane waits if no route is free.
const PAUSE: Duration = Duration::from_millis(10);
const UNWRITTEN: &str = "cannot write the log of the uploads";

/// The requests of a load. There can be more of them than operations.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Requests {
    pub succeeded: u64,
    pub failed: u64,
    /// Those of the first ones that had data of an object.
    pub payloads: u64,
}

impl Requests {
    pub fn read(value: &Value) -> Option<Self> {
        Some(Self {
            succeeded: value["succeeded"].as_u64()?,
            failed: value["failed"].as_u64()?,
            payloads: value["payloads"].as_u64()?,
        })
    }

    pub fn json(&self) -> Value {
        json!({"succeeded": self.succeeded, "failed": self.failed, "payloads": self.payloads})
    }

    pub fn add(self, other: Self) -> Self {
        Self {
            succeeded: self.succeeded.saturating_add(other.succeeded),
            failed: self.failed.saturating_add(other.failed),
            payloads: self.payloads.saturating_add(other.payloads),
        }
    }
}

/// What a plan has of a load that sends large objects in parts.
pub(crate) struct Split {
    pub settings: Settings,
    sent: Sent,
}

impl Split {
    pub fn new(settings: Settings) -> Self {
        Self {
            settings,
            sent: Sent::default(),
        }
    }
}

/// Counts the requests of a load whose operations do not have one each.
#[derive(Default)]
pub(crate) struct Sent {
    succeeded: AtomicU64,
    failed: AtomicU64,
    payloads: AtomicU64,
}

impl Sent {
    pub fn count(&self, good: bool, payload: bool) {
        if good {
            self.succeeded.fetch_add(1, Relaxed);
            self.payloads.fetch_add(payload.into(), Relaxed);
        } else {
            self.failed.fetch_add(1, Relaxed);
        }
    }

    pub fn requests(&self) -> Requests {
        let [succeeded, failed, payloads] =
            [&self.succeeded, &self.failed, &self.payloads].map(|count| count.load(Relaxed));
        Requests {
            succeeded,
            failed,
            payloads,
        }
    }
}

impl Plan {
    /// Those of a load that counts them.
    pub fn requests(&self) -> Option<evidence::Requests> {
        if let Some(cells) = &self.cells {
            let failed = cells.sent.requests().failed;
            return Some(match self.retry {
                Some(_) => evidence::Requests::Repeated(failed),
                None => evidence::Requests::Single(failed),
            });
        }
        if let Some(retry) = &self.retry {
            return Some(evidence::Requests::Retried(retry.failed()));
        }
        let split = self.split.as_ref()?;
        Some(evidence::Requests::Parts(split.sent.requests()))
    }
}

/// The requests of a load that can have several for an operation, or whose
/// settings ask for parts. If all its objects are
/// too small for that, each operation was one request. With `paths`, they also
/// have to agree with what those have counted.
pub(crate) fn requests(
    plan: &Plan,
    paths: bool,
    metrics: &StepMetrics,
    totals: &CustodyTotals,
) -> Option<Requests> {
    if let Some(cells) = plan.cells.as_ref().filter(|_| paths) {
        return Some(cells.sent.requests());
    }
    if let Some(retry) = plan
        .retry
        .as_ref()
        .filter(|_| paths || plan.parts.is_some())
    {
        let moves = |op| matches!(op, OpType::Create | OpType::Read);
        return Some(Requests {
            succeeded: totals.accepted,
            failed: retry.failed(),
            payloads: metrics.successes(|op| plan.parts.map_or(moves(op), |s| s.moves(op))),
        });
    }
    let settings = plan.parts?;
    Some(match &plan.split {
        Some(split) => split.sent.requests(),
        None => Requests {
            succeeded: totals.accepted,
            failed: totals.failed,
            payloads: metrics.successes(|op| settings.moves(op)),
        },
    })
}

/// What all lanes of a load share.
struct Shared {
    step: Arc<Step>,
    /// That of the load, for its logs.
    id: String,
    board: Board,
    journal: Journal,
}

impl Shared {
    fn split(&self) -> &Split {
        self.step.plan.split.as_ref().expect("objects with parts")
    }

    fn stage(&self) -> Option<&Stage> {
        self.step.plan.stage.as_ref()
    }

    /// The type of operation that an object belongs to.
    fn metrics(&self, choice: Option<&Choice>) -> &StepMetrics {
        self.step.metrics.operation(choice.map_or(0, Choice::slot))
    }

    /// Record something in the meters of the step and of the bucket.
    fn meter(
        &self,
        choice: Option<&Choice>,
        path: &str,
        shard: usize,
        act: impl Fn(&Meters, usize) + Send + 'static,
    ) {
        let metrics = self.metrics(choice);
        act(metrics.meters(), shard);
        if let Some(buckets) = metrics.buckets() {
            buckets.add(buckets.place(path), shard, act);
        }
    }

    /// A request goes out, or it is over. The operation types of a mixed step
    /// each have their own in flight.
    fn flies(&self, shard: usize, choice: Option<&Choice>, flying: bool) {
        if let Some((choice, mix)) = choice.zip(self.step.plan.mix.as_ref()) {
            match flying {
                true => mix.begin(shard, choice),
                false => mix.end(shard, choice),
            }
        }
    }

    /// The step stops before the lane can use what it has `opened`. If that has
    /// failed, its route has counted a request.
    fn miss<E>(&self, opened: &Result<(), E>) {
        if opened.is_err() {
            self.split().sent.count(false, false);
        }
    }

    /// An operation has ended.
    fn record(
        &self,
        choice: Option<&Choice>,
        path: &str,
        shard: usize,
        duration: u64,
        result: Option<Sample>,
    ) {
        self.step.plan.traces.time(duration, result.as_ref());
        self.meter(choice, path, shard, move |meters, shard| {
            record(meters, shard, duration, result.as_ref());
        });
    }

    fn introduce(&self, limits: Limits, parts: u32, lanes: usize) -> io::Result<()> {
        let Limits { objects, window } = limits;
        let Settings {
            objects: most_objects,
            parts: most_parts,
            ..
        } = self.split().settings;
        let mut lines = vec![(
            "INFO",
            format!(
                "effective MPU scheduling: mpu_enabled=true, service_threads={lanes}, parts_per_object={parts}, active_mpu_objects={objects}, part_window_per_object={window}, explicit_object_limit={}, explicit_part_limit={}",
                most_objects > 0,
                most_parts > 0
            ),
        )];
        let flying = objects.saturating_mul(window);
        if (most_objects, most_parts) == (0, 0) || flying == lanes {
        } else if flying < lanes {
            lines.push(("WARN", format!("explicit MPU limits allow at most {flying} in-flight parts for {lanes} service threads; some threads may be idle")));
        } else {
            lines.push(("WARN", format!("explicit MPU limits allow up to {flying} ready parts for {lanes} service threads; extra work may increase queue pressure")));
        }
        artifacts::note(&self.step.directory, &self.id, &lines)
    }

    /// Give the lanes what they may start, if the load has a rate or waits for
    /// others.
    async fn feed(&self, desk: Desk<'_>) {
        let work = async {
            loop {
                self.board.wanted().await;
                let Some(own) = desk.next() else { break };
                let mut ticket = own;
                let mut turn = None;
                if let Some(stage) = self.stage() {
                    let Some(admitted) = stage.admit().await else {
                        break;
                    };
                    ticket = admitted.index(own);
                    turn = Some(Waiting(stage));
                }
                if let Some(due) = desk.due(own, turn.is_some()) {
                    sleep_until(due.into()).await;
                }
                std::mem::forget(turn);
                self.board.offer(ticket);
            }
        };
        tokio::select! {
            biased;
            () = desk.closing() => {}
            () = self.step.plan.is_used_up() => {}
            () = work => {}
        }
        self.board.end();
    }

    /// All lanes have ended.
    fn conclude(&self) -> io::Result<()> {
        let plan = &self.step.plan;
        let left = self.board.conclude();
        if let Some(stage) = self.stage() {
            (0..left.waiting).for_each(|_| stage.give_up());
        }
        for open in left.started {
            let (end, ending) = (&open.end, &open.ending);
            let object = &end.object;
            if end.began.is_none() {
                if let Some(stage) = self.stage() {
                    stage.give_up();
                }
                continue;
            }
            if !end.told && !matches!(ending, Some(Ending::Drops { .. })) {
                plan.lose(object.index, object.row);
                stages::settle(plan, object.index, object.row, false);
            }
            if object.creates {
                self.leave_open(&open)?;
            }
        }
        self.journal.finish()
    }

    /// The step has ended before the target has said what became of an upload,
    /// if there is one.
    fn leave_open(&self, open: &Open) -> io::Result<()> {
        let end = &open.end;
        let (object, upload) = (&end.object, end.upload.as_deref());
        let left = Fate::Left { failed: end.told };
        let (fate, why) = match &open.ending {
            Some(Ending::Drops { stops, why }) => (
                Fate::aborted(*stops, false),
                format!("{why}; the step ended before the target had answered the abort"),
            ),
            Some(Ending::Concludes) => {
                (left, "the step ended before the target had answered".into())
            }
            None if open.denied => return Ok(()),
            None if upload.is_none() => (
                left,
                "the step ended before the target had answered the request that starts it".into(),
            ),
            None => {
                let early = "the step ended before the upload could be aborted";
                let why = match end.how {
                    How::Failed(reason) => format!("{}; {early}", end.trouble(reason)),
                    _ => early.into(),
                };
                (left, why)
            }
        };
        self.journal.open(object, upload, &why)?;
        upload.map_or(Ok(()), |id| self.journal.end(object, id, fate, &why))
    }
}

/// An operation that has its turn, and will not start if this is dropped.
struct Waiting<'a>(&'a Stage);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.give_up();
    }
}

/// An operation of a single request. If nobody ends it, it has not succeeded.
struct Running<'a>(&'a Plan, u64, u64);

impl Running<'_> {
    fn end(self, succeeded: bool) {
        stages::settle(self.0, self.1, self.2, succeeded);
        std::mem::forget(self);
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        stages::settle(self.0, self.1, self.2, false);
    }
}

/// The time of a request.
#[derive(Clone, Copy)]
struct Clock {
    at: Instant,
    start: u64,
}

impl Clock {
    fn start() -> Self {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        Self {
            at: Instant::now(),
            start: since.map_or(0, |time| time.as_millis() as u64),
        }
    }

    fn stop(&self, latency: u64) -> Timing {
        Timing {
            start: self.start,
            duration: self.at.elapsed().as_micros().max(1) as u64,
            latency,
        }
    }
}

/// How a request about an upload has ended.
struct Managed {
    /// There was a connection for it.
    sent: bool,
    result: Result<(), RequestError>,
    timing: Timing,
    ttfb: u64,
}

/// An upload that is being started. The step can end before the whole answer
/// is there, but after its ID.
struct Starting<'a> {
    shared: &'a Shared,
    serial: u64,
    object: &'a Object,
    clock: Clock,
    reply: Reply,
    answered: bool,
}

impl Drop for Starting<'_> {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        if self.reply.is_refused() {
            self.shared.board.deny(self.serial);
        } else if let Ok(id) = self.reply.upload() {
            self.shared.board.name(self.serial, &id);
            let timing = self.clock.stop(0);
            // If this fails, so does the end of the file.
            let _ = self.shared.journal.started(self.object, &id, &timing);
        }
    }
}

pub(crate) struct Lane<C> {
    carrier: C,
    shared: Arc<Shared>,
    shard: usize,
    /// It also finds the operations of all lanes.
    feeds: bool,
    rng: fastrand::Rng,
    path: String,
    version: String,
    scratch: Vec<u8>,
}

impl<C: Carrier + by_bucket::Located> Connection for Lane<C> {
    const SHARES: bool = true;

    async fn work(&mut self, desk: Desk<'_>) {
        let (shared, feeds) = (self.shared.clone(), self.feeds);
        let feed = async {
            if feeds {
                shared.feed(desk).await;
            }
        };
        tokio::join!(feed, self.run(desk));
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        unreachable!("the lanes of this load share their operations")
    }

    fn has_failed(&mut self) -> bool {
        false
    }
}

impl<C: Carrier + by_bucket::Located> Lane<C> {
    async fn run(&mut self, desk: Desk<'_>) {
        let shared = self.shared.clone();
        let board = &shared.board;
        let mut rounds = 0u8;
        while !desk.is_closing() {
            let goes_on = tokio::select! {
                biased;
                () = desk.closing() => false,
                goes_on = board.wait() => goes_on,
            };
            if !goes_on {
                break;
            }
            if !self.carrier.try_acquire() {
                sleep(PAUSE).await;
                continue;
            }
            match board.take() {
                // Another lane was faster.
                None => self.carrier.leave(),
                Some(Job::Fetch(ticket)) => self.fetch(desk, ticket).await,
                Some(Job::Start(serial, object)) => self.start(desk, serial, object).await,
                Some(Job::Part(part)) => self.send(desk, part).await,
            }
            // Requests that fail at once may never wait.
            rounds = rounds.wrapping_add(1);
            if rounds == 0 {
                yield_now().await;
            }
        }
        if desk.is_closing() {
            board.close();
        }
        while let Some(end) = board.sweep() {
            self.finish(desk, end).await;
        }
    }

    /// Look at the next operation, for which the lane has a route.
    async fn fetch(&mut self, desk: Desk<'_>, ticket: Option<u64>) {
        let shared = self.shared.clone();
        let (plan, board) = (&shared.step.plan, &shared.board);
        let next = ticket.or_else(|| desk.next());
        let Some(index) = next.filter(|_| plan.goes_on()) else {
            board.end();
            board.pass();
            self.carrier.leave();
            return;
        };
        let turn = shared.stage().map(Waiting);
        let index = plan.turn(index).await;
        let choice = plan
            .mix
            .as_ref()
            .map(|mix| mix.choose(&plan.items, index, &mut self.rng));
        let (op, row) = choice.as_ref().map_or_else(
            || (plan.op, plan.row(index)),
            |choice| (choice.op, choice.row),
        );
        let settings = &shared.split().settings;
        let mut size = match settings.splits(op) {
            true => self.locate(plan, choice.as_ref(), op, row, false),
            false => Ok(0),
        };
        if size
            .as_ref()
            .is_ok_and(|size| *size as u64 <= settings.threshold)
        {
            board.pass();
            return self.plain(desk, index, row, choice, turn).await;
        }
        if plan.versions && op != OpType::Create {
            // This can only be found once, so not for the other lane above. A
            // new object has none.
            size = size.and_then(|_| self.locate(plan, choice.as_ref(), op, row, true));
        }
        let size = match size {
            Ok(size) => size as u64,
            Err(reason) => {
                desk.fail(reason);
                board.pass();
                self.carrier.leave();
                return;
            }
        };
        let object = Object {
            // As those that a mixed step creates have their own order.
            index: if choice.is_some() { row } else { index },
            row,
            choice,
            path: self.path.clone(),
            version: self.version.clone(),
            size,
            part: settings.threshold,
            creates: op == OpType::Create,
        };
        let parts = object.parts();
        // It has its turn until somebody takes it from the board.
        std::mem::forget(turn);
        let (job, limits) = board.add(object);
        if let Some(limits) = limits
            && shared.introduce(limits, parts, board.lanes()).is_err()
        {
            desk.fail("cannot write the log of the step".into());
        }
        match job {
            Some(Job::Start(serial, object)) => self.start(desk, serial, object).await,
            _ => self.carrier.leave(),
        }
    }

    /// Replace the path and the version by those of an object, or only the
    /// path if nobody needs its version.
    fn locate(
        &mut self,
        plan: &Plan,
        choice: Option<&Choice>,
        op: OpType,
        row: u64,
        versions: bool,
    ) -> Result<usize, String> {
        let (path, version) = (&mut self.path, &mut self.version);
        version.clear();
        match choice.zip(plan.mix.as_ref()) {
            Some((choice, mix)) => mix.locate(&plan.items, choice, versions, path, version),
            None if versions => plan.items.locate(op, row, path, version),
            None => plan.items.path(row, path),
        }
    }

    /// Do an operation that takes one request, as the engine does it for the
    /// other steps.
    async fn plain(
        &mut self,
        desk: Desk<'_>,
        index: u64,
        row: u64,
        choice: Option<Choice>,
        turn: Option<Waiting<'_>>,
    ) {
        let shared = self.shared.clone();
        let plan = &shared.step.plan;
        let carrier = &mut self.carrier;
        if let Some(choice) = choice {
            carrier.assign(choice);
        }
        let mut before = Instant::now();
        let mut prepared = Ok(());
        if C::DEFER_CLAIM {
            tokio::select! {
                biased;
                ready = carrier.prepare(index) => prepared = ready,
                () = desk.closing() => return carrier.leave(),
            }
        }
        if !desk.begin() {
            return carrier.leave();
        }
        std::mem::forget(turn);
        let running = Running(plan, index, row);
        if let Some(stage) = shared.stage() {
            stage.start();
        }
        desk.exhaust();
        if C::DEFER_CLAIM {
            carrier.claimed();
        }
        if C::TIME_FROM_CLAIM || !C::DEFER_CLAIM {
            before = Instant::now();
        }
        let result = match prepared {
            Ok(()) => carrier.issue(index).await,
            Err(failure) => Err(failure),
        };
        let duration = before.elapsed().as_micros().max(1) as u64;
        desk.leave();
        let sample = result.as_ref().ok();
        if C::DEFER_CLAIM {
            carrier.settled(sample);
        }
        running.end(sample.is_some());
        let op = choice.map_or(plan.op, |choice| choice.op);
        let split = shared.split();
        split.sent.count(sample.is_some(), split.settings.moves(op));
        let path = carrier.path();
        shared.record(choice.as_ref(), path, self.shard, duration, sample.copied());
        desk.end(sample.is_some());
        if let Err(Failure::Fatal(reason)) = result {
            desk.fail(reason);
        }
    }

    /// Choose where the next request goes. Nothing is chosen if the step stops,
    /// unless the request goes out `late`.
    async fn acquire(&mut self, desk: Desk<'_>, late: bool) -> bool {
        while !self.carrier.try_acquire() {
            if !late && desk.is_closing() {
                return false;
            }
            sleep(PAUSE).await;
        }
        true
    }

    /// Send the first request of an object, for which the lane has a route.
    async fn start(&mut self, desk: Desk<'_>, serial: u64, object: Arc<Object>) {
        let shared = self.shared.clone();
        let board = &shared.board;
        if !object.creates {
            return match board.open(serial, None) {
                Ok(part) => self.send(desk, part).await,
                Err(end) => {
                    self.carrier.leave();
                    if let Some(end) = end {
                        self.finish(desk, *end).await;
                    }
                }
            };
        }
        let give_up = |lane: &mut Self| {
            lane.carrier.leave();
            board.abandon(serial);
            if let Some(stage) = shared.stage() {
                stage.give_up();
            }
        };
        let headers = match self.describe(desk, &object).await {
            Ok(Some(headers)) => headers,
            Ok(None) => return give_up(self),
            Err(reason) => {
                desk.fail(reason);
                return give_up(self);
            }
        };
        let mut clock = Clock::start();
        let opened = tokio::select! {
            biased;
            () = desk.closing() => return give_up(self),
            opened = self.carrier.open() => opened,
        };
        if !desk.begin() {
            shared.miss(&opened);
            return give_up(self);
        }
        if let Some(stage) = shared.stage() {
            stage.start();
        }
        if C::TIME_FROM_CLAIM {
            clock = Clock::start();
        }
        board.began(serial, clock.at);
        let action = Action::Start { headers: &headers };
        let mut starting = Starting {
            shared: &shared,
            serial,
            object: &object,
            clock,
            reply: Reply::default(),
            answered: false,
        };
        let reply = &mut starting.reply;
        let answer = self.manage(desk, &object, action, clock, opened, reply);
        let answer = answer.await;
        starting.answered = true;
        let id = match answer.result {
            Err(RequestError::Http(_)) => None,
            // An answer that breaks off can still have the ID.
            _ => starting.reply.upload().ok(),
        };
        let journal = &shared.journal;
        let logged = match (&id, answer.result) {
            (Some(id), _) => journal.started(&object, id, &answer.timing),
            (None, Err(RequestError::NoUpload)) => journal
                .unnamed(&object, &starting.reply)
                .and(journal.open(&object, None, "the answer that started it has no ID")),
            (None, Err(RequestError::Transport)) if answer.sent && !starting.reply.is_refused() => {
                let why = "the request that starts it got no complete answer";
                journal.open(&object, None, why)
            }
            (None, _) => Ok(()),
        };
        if logged.is_err() {
            desk.fail(UNWRITTEN.into());
        }
        if let Err(reason) = answer.result {
            if let Some(end) = board.refuse(serial, reason, id) {
                self.finish(desk, end).await;
            }
            return;
        }
        match board.open(serial, id) {
            Ok(part) if self.acquire(desk, false).await => self.send(desk, part).await,
            Ok(part) => self.withdraw(desk, part).await,
            Err(Some(end)) => self.finish(desk, *end).await,
            Err(None) => {}
        }
    }

    /// Hash a new object in metadata mode, and return the headers that it
    /// gets. None if the step stops.
    async fn describe(
        &mut self,
        desk: Desk<'_>,
        object: &Object,
    ) -> Result<Option<Vec<(String, String)>>, String> {
        let Some(checker) = self.carrier.checker() else {
            return Ok(Some(Vec::new()));
        };
        let items = &self.shared.step.plan.items;
        let mut pieces = Observer::default();
        for number in 0..object.parts() {
            if desk.is_closing() {
                return Ok(None);
            }
            let (from, size) = object.span(number);
            let size = size as usize;
            let piece = items.part(object.row, &object.path, from, size, &mut self.scratch)?;
            checker.add(&mut pieces, piece);
            // Other lanes of this thread have requests under way.
            yield_now().await;
        }
        let metadata = checker.described(pieces);
        checker.requests();
        Ok(Some(metadata.headers().into()))
    }

    /// Send a request about the whole upload, which already counts as one in
    /// flight.
    async fn manage(
        &mut self,
        desk: Desk<'_>,
        object: &Object,
        action: Action<'_>,
        clock: Clock,
        opened: Result<(), RequestError>,
        reply: &mut Reply,
    ) -> Managed {
        let (shared, shard) = (self.shared.clone(), self.shard);
        shared.flies(shard, object.choice.as_ref(), true);
        let result = match opened {
            Ok(()) => self.carrier.manage(&object.path, action, reply).await,
            Err(reason) => {
                if let Some(client) = self.carrier.requester() {
                    client.unsent(OpType::Create, &object.path, "", reason);
                }
                Err(reason)
            }
        };
        shared.flies(shard, object.choice.as_ref(), false);
        desk.leave();
        shared.split().sent.count(result.is_ok(), false);
        let [latency, ttfb] = opened.map_or([0; 2], |()| self.carrier.times());
        let unsent = result.as_ref().is_err_and(RequestError::is_unsent);
        Managed {
            sent: opened.is_ok() && !unsent,
            result,
            timing: clock.stop(latency),
            ttfb,
        }
    }

    /// Likewise for one that ends an upload, also if the step stops.
    async fn manage_late(
        &mut self,
        desk: Desk<'_>,
        object: &Object,
        action: Action<'_>,
        reply: &mut Reply,
    ) -> Managed {
        self.acquire(desk, true).await;
        let mut clock = Clock::start();
        let opened = self.carrier.open().await;
        desk.enter_late();
        if C::TIME_FROM_CLAIM {
            clock = Clock::start();
        }
        self.manage(desk, object, action, clock, opened, reply)
            .await
    }

    /// The step stops before the part goes out.
    async fn withdraw(&mut self, desk: Desk<'_>, part: Part) {
        let shared = self.shared.clone();
        self.carrier.leave();
        shared.board.close();
        if let Some(end) = shared.board.withdraw(&part) {
            self.finish(desk, end).await;
        }
    }

    /// Send a part of an object, for which the lane has a route.
    async fn send(&mut self, desk: Desk<'_>, part: Part) {
        let shared = self.shared.clone();
        let (plan, board) = (&shared.step.plan, &shared.board);
        let object = part.object.clone();
        let choice = object.choice.as_ref();
        let (from, size) = object.span(part.number);
        let mut clock = Clock::start();
        let mut data = &[] as &[u8];
        if object.creates {
            let (row, size) = (object.row, size as usize);
            let found = plan
                .items
                .part(row, &object.path, from, size, &mut self.scratch);
            match found {
                Ok(found) => data = found,
                Err(reason) => {
                    desk.fail(reason);
                    return self.withdraw(desk, part).await;
                }
            }
        }
        let carrier = &mut self.carrier;
        let opened = async {
            if object.creates {
                carrier.load(data).await?;
            }
            let opened = carrier.open().await;
            opened.map_err(|reason| (Failure::Storage, reason))
        };
        let opened = tokio::select! {
            biased;
            () = desk.closing() => None,
            opened = opened => Some(opened),
        };
        let begun = opened.is_some()
            && if part.first {
                desk.begin()
            } else {
                desk.enter()
            };
        let opened = match opened {
            Some(opened) if begun => opened,
            opened => {
                if let Some(opened) = opened {
                    shared.miss(&opened);
                }
                return self.withdraw(desk, part).await;
            }
        };
        if C::TIME_FROM_CLAIM {
            clock = Clock::start();
        }
        if part.first {
            if let Some(stage) = shared.stage() {
                stage.start();
            }
            board.began(part.serial, clock.at);
        }
        if board.is_spent(part.serial) {
            desk.exhaust();
        }
        let mut reply = Reply::default();
        let mut version = part.version.clone();
        let connected = opened.is_ok();
        shared.flies(self.shard, choice, true);
        let carrier = &mut self.carrier;
        let sent = match (opened, &part.upload) {
            (Err(trouble), _) => {
                let op = match object.creates {
                    true => OpType::Create,
                    false => OpType::Read,
                };
                if let Some(client) = carrier.requester() {
                    client.unsent(op, &object.path, &object.version, trouble.1);
                }
                Err(trouble)
            }
            (Ok(()), Some(upload)) => {
                let part = multipart::Part {
                    number: part.number + 1,
                    upload,
                };
                carrier.put(&object.path, part, data, &mut reply).await
            }
            (Ok(()), None) => {
                let span = Span::new(from, size).expect("a part is not empty");
                let mut reply = range::Reply::of_part(span, object.size);
                let read = carrier.read(&object.path, &mut version, &mut reply);
                let read = read.await;
                if !plan.versions {
                    version = reply.version();
                }
                read.map_err(|reason| (Failure::Storage, reason))
            }
        };
        let times = if connected {
            self.carrier.times()
        } else {
            [0; 2]
        };
        let timing = clock.stop(times[0]);
        shared.flies(self.shard, choice, false);
        desk.leave();
        shared.split().sent.count(sent.is_ok(), true);
        let end = match sent {
            Ok(()) => {
                let receipt = reply.receipt();
                let (duration, [latency, ttfb]) = (timing.duration, times);
                shared.meter(choice, &object.path, self.shard, move |meters, shard| {
                    meters.record_part(shard, size, duration, latency, ttfb);
                });
                board.succeed(&part, receipt, timing, times, &version)
            }
            Err((failure, reason)) => {
                if let Failure::Fatal(reason) = failure {
                    desk.fail(reason);
                }
                if matches!(reason, RequestError::NoETag) {
                    let logged = (shared.journal).untagged(&object, part.number, reply.has_etag());
                    logged.unwrap_or_else(|_| desk.fail(UNWRITTEN.into()));
                }
                let (again, end) = board.fail(&part, reason);
                if again {
                    shared.journal.repeats(reason);
                }
                end
            }
        };
        if let Some(end) = end {
            self.finish(desk, end).await;
        }
    }

    /// Do what is left to do about an object that has no request any more, or
    /// count one that has failed.
    async fn finish(&mut self, desk: Desk<'_>, end: End) {
        let shared = self.shared.clone();
        let (plan, board) = (&shared.step.plan, &shared.board);
        let object = end.object.clone();
        let Some(began) = end.began else {
            if let Some(stage) = shared.stage() {
                stage.give_up();
            }
            return board.leave(end.serial);
        };
        if end.unspent {
            desk.exhaust();
        }
        let mut duration = began.elapsed().as_micros().max(1) as u64;
        let mut logged = Ok(());
        // Why the target has to drop the upload.
        let mut trouble = String::new();
        let result = match (&end.how, &end.upload) {
            (How::Whole(_), None) => {
                let [latency_us, ttfb] = end.first;
                let sample = Sample {
                    bytes: 0,
                    latency_us,
                    first_byte_us: Some(ttfb),
                };
                self.version.clone_from(&end.version);
                self.keep(&object).map(|()| sample).map_err(Some)
            }
            (How::Whole(sent), Some(upload)) => {
                let receipts: Vec<_> = sent.parts.iter().map(|(receipt, _)| receipt).collect();
                let document = multipart::document((1..).zip(receipts.iter().copied()));
                let action = Action::Complete {
                    upload,
                    document: &document,
                    parts: &receipts,
                };
                let mut reply = Reply::default();
                let answer = self.manage_late(desk, &object, action, &mut reply).await;
                let (journal, timing) = (&shared.journal, &answer.timing);
                duration = timing.duration;
                self.version.clear();
                match answer.result {
                    Ok(()) => {
                        let kept = self.stored(&object, reply);
                        let version = &self.version;
                        logged = (journal)
                            .completed(&object, version, upload, &sent.parts, Some(timing))
                            .and(journal.end(&object, upload, Fate::Completed, ""));
                        let sample = Sample {
                            bytes: 0,
                            latency_us: timing.latency,
                            first_byte_us: Some(answer.ttfb),
                        };
                        kept.map(|()| sample).map_err(Some)
                    }
                    Err(reason) => {
                        let timing = answer.sent.then_some(timing);
                        logged = journal.completed(&object, "", upload, &sent.parts, timing);
                        if let Some(refusal) = reply.refusal() {
                            logged = logged.and(journal.refused(&object, &refusal));
                        }
                        trouble = format!("completion failed: {reason}");
                        Err(Some((Failure::Storage, reason)))
                    }
                }
            }
            (&How::Failed(reason), _) => {
                trouble = end.trouble(reason);
                Err(Some((Failure::Storage, reason)))
            }
            (How::Cut, _) => {
                trouble = "the step stopped before all parts were sent".into();
                Err(None)
            }
        };
        if logged.is_err() {
            desk.fail(UNWRITTEN.into());
        }
        let cut = matches!(result, Err(None));
        if cut {
            // What came of the object before still holds.
            stages::cut(plan, object.index);
            desk.cut();
        } else if !end.told {
            stages::settle(plan, object.index, object.row, result.is_ok());
            if result.is_err() {
                plan.lose(object.index, object.row);
            }
            let sample = result.as_ref().ok().copied();
            if !object.creates && object.parts() > 1 {
                let result = result.as_ref().map_err(|trouble| {
                    let reason = trouble.as_ref().map(|(_, reason)| *reason);
                    reason.unwrap_or(RequestError::Unsent)
                });
                let mut path = object.path.clone();
                if !object.version.is_empty() {
                    versions::add(&mut path, &object.version);
                }
                plan.traces.whole(&path, began, duration, result);
            }
            let choice = object.choice.as_ref();
            shared.record(choice, &object.path, self.shard, duration, sample);
            desk.end(sample.is_some());
        }
        if let Err(Some(trouble)) = result
            && let Failure::Fatal(reason) = plan.blame(trouble)
        {
            desk.fail(reason);
        }
        if end.early {
            return;
        }
        if let Some(upload) = &end.upload
            && !trouble.is_empty()
        {
            // The result has to be known by now, as the step can end before
            // there is an answer.
            board.drops(end.serial, cut, &trouble);
            let dropped = self.abort(desk, &object, upload, &trouble, cut).await;
            dropped.unwrap_or_else(|_| desk.fail(UNWRITTEN.into()));
        }
        board.leave(end.serial);
    }

    /// Have the target drop an upload.
    async fn abort(
        &mut self,
        desk: Desk<'_>,
        object: &Object,
        upload: &str,
        why: &str,
        stops: bool,
    ) -> io::Result<()> {
        let action = Action::Abort { upload };
        let reply = &mut Reply::default();
        let answer = self.manage_late(desk, object, action, reply).await;
        let journal = &self.shared.journal;
        // The target has no such upload if it says 404.
        let dropped = matches!(answer.result, Ok(()) | Err(RequestError::Http(404)));
        let fate = match answer.result {
            Err(reason) if reason.is_unsent() => Fate::Left { failed: !stops },
            _ => Fate::aborted(stops, dropped),
        };
        let text = match answer.result {
            Ok(()) => why.to_owned(),
            Err(reason) => format!("{why}; abort failed: {reason}"),
        };
        if answer.sent {
            journal.aborted(object, upload, &answer.timing)?;
        }
        if !dropped {
            journal.open(object, Some(upload), &text)?;
        }
        journal.end(object, upload, fate, &text)
    }

    /// The target has the whole object now. Its version, which was empty, is
    /// known afterwards if the step works with versions.
    fn stored(&mut self, object: &Object, reply: Reply) -> Result<(), Trouble> {
        let plan = &self.shared.step.plan;
        let judged = match self.carrier.checker() {
            Some(_) => match integrity::named(reply.named.version()) {
                Ok(version) => {
                    self.version = version;
                    Ok(())
                }
                Err(failure) => Err((failure, RequestError::Unnamed)),
            },
            None if plan.versions => {
                let named = reply.named.replace(&mut self.version);
                named.map_err(|reason| (Failure::Storage, reason))
            }
            None => Ok(()),
        };
        if let (Err((_, reason)), Some(client)) = (&judged, self.carrier.requester()) {
            client.refute(*reason);
        }
        judged?;
        if let Some(checker) = self.carrier.checker() {
            let version = std::mem::take(&mut self.version);
            let created = checker.created(&object.path, object.size, version);
            // No request is to blame.
            return created.map_err(|failure| (failure, RequestError::Transport));
        }
        self.keep(object)
    }

    /// List an object for the next steps and loads.
    fn keep(&mut self, object: &Object) -> Result<(), Trouble> {
        let plan = &self.shared.step.plan;
        // Of a mixed step, only what it created.
        if object.choice.is_some() && !object.creates {
            return Ok(());
        }
        let (index, row, path) = (object.index, object.row, &mut self.path);
        path.clone_from(&object.path);
        plan.keep_version(index, row, path, &self.version);
        if let Some(output) = &plan.output {
            let kept = plan.keep(output, index, row, path, object.size as usize);
            // No request is to blame.
            kept.map_err(|failure| (failure, RequestError::Transport))?;
        }
        if let Some((choice, mix)) = object.choice.as_ref().zip(plan.mix.as_ref()) {
            mix.created(choice);
        }
        Ok(())
    }
}

/// A load with objects in parts, on any route.
struct Splitting<W> {
    work: Arc<W>,
    shared: Arc<Shared>,
    fed: bool,
}

impl<W: Workload<Client: Carrier + by_bucket::Located>> Workload for Splitting<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            carrier: self.work.connect(shard, lane)?,
            shared: self.shared.clone(),
            shard,
            feeds: self.fed && (shard, lane) == (0, 0),
            rng: fastrand::Rng::new(),
            path: String::with_capacity(128),
            version: String::new(),
            scratch: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.work.record(shard, duration, result);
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
        let mut reason = stop;
        if let Some(stage) = self.shared.stage() {
            stage.stopped(stop);
            reason = stage.reason(stop);
        }
        self.work.close_window(reason, in_flight);
    }
}

/// Do the `work` of a load with this `id`. Its plan has the settings for parts.
pub(crate) fn run<W: Workload<Client: Carrier + by_bucket::Located>>(
    step: &Arc<Step>,
    work: Arc<W>,
    id: &str,
    identity: Option<Identity>,
    limits: spt_engine::Limits,
    control: spt_engine::Control,
) -> Result<Report, String> {
    let settings = step
        .plan
        .split
        .as_ref()
        .expect("objects with parts")
        .settings;
    let journal = Journal::new(&step.directory, id, identity).map_err(|_| UNWRITTEN)?;
    let fed = step.plan.stage.is_some() || limits.rate > 0.;
    let shared = Arc::new(Shared {
        step: step.clone(),
        id: id.to_owned(),
        board: Board::new(
            settings.objects,
            settings.parts,
            limits.concurrency,
            fed,
            step.plan.versions,
        ),
        journal,
    });
    let work = Splitting {
        work,
        shared: shared.clone(),
        fed,
    };
    let report = spt_engine::run(Arc::new(work), limits, control);
    shared.conclude().map_err(|_| UNWRITTEN)?;
    report
}
