//! Reads of a part of each object. Every read draws its own range, or all use
//! the same one. Only an answer with exactly that range counts.
use super::{deletes::Request, *};
use spt_core::range::{Policy, Span};
use spt_driver_s3::range::Reply;
use spt_engine::Limits;
use std::{future::pending, sync::atomic::AtomicU64};
use tokio::{
    sync::watch,
    task::yield_now,
    time::{sleep, sleep_until},
};

pub(crate) mod evidence;

/// How often a read can fail without a request, over all lanes of a load.
const REFUSALS: Duration = Duration::from_millis(1);

/// The settings `load.op.read.range` and `load.op.retry` of a load.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    pub policy: Policy,
    /// How many further requests a read can have after one without an answer.
    pub retries: u32,
}

impl Settings {
    /// None for a load that does not read ranges. Apply the rules of v5.
    pub fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<Self>, String> {
        let Some(policy) = Policy::from_config(v)? else {
            return Ok(None);
        };
        let storage = &v["storage"];
        let refusal = if op != OpType::Read || kind == StepKind::Mixed {
            Some("needs load.op.type=read")
        } else if storage["driver"]["type"] != "s3" {
            Some("needs storage.driver.type=s3")
        } else if spt_core::in_metadata_mode(v) {
            Some("does not verify objects and needs storage.integrity.mode=none")
        } else if spt_core::reads_metadata_only(v) {
            Some("needs the content of objects and storage.net.http.read.metadata.only=false")
        } else if storage["net"]["timeoutMilliSec"] == 0 {
            Some("needs a positive storage.net.timeoutMilliSec")
        } else {
            None
        };
        if let Some(reason) = refusal {
            return Err(format!("load.op.read.range {reason}"));
        }
        let op = &v["load"]["op"];
        let retries = if op["retry"] == true {
            let limit = op["retryLimit"].as_i64().filter(|limit| *limit >= 0);
            let limit =
                limit.ok_or("load.op.retryLimit needs a whole number that is not negative")?;
            u32::try_from(limit).unwrap_or(u32::MAX)
        } else {
            0
        };
        Ok(Some(Self { policy, retries }))
    }
}

/// What became of the reads that got no range, by the reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Failures {
    /// The server answered with an error.
    pub http: u64,
    /// The answer was not what was requested.
    pub invalid: u64,
    /// There was no answer.
    pub transport: u64,
}

impl Failures {
    fn count(&mut self, reason: RequestError) {
        *match reason {
            RequestError::Http(_) => &mut self.http,
            RequestError::Range(_) | RequestError::OtherVersion | RequestError::Unnamed => {
                &mut self.invalid
            }
            _ => &mut self.transport,
        } += 1;
    }

    fn add(&mut self, other: Self) {
        self.http += other.http;
        self.invalid += other.invalid;
        self.transport += other.transport;
    }

    pub fn sum(&self) -> Option<u64> {
        self.http
            .checked_add(self.invalid)?
            .checked_add(self.transport)
    }
}

/// The columns of `range.read.csv` beside the custody of the reads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub requests: u64,
    /// The payload of the reads that succeeded.
    pub bytes: u64,
    /// Reads of objects that have no such range, without a request.
    pub refused: u64,
    /// How the other failed reads ended.
    pub reads: Failures,
    /// How every request ended that failed, or could not be sent.
    pub attempts: Failures,
    /// The payload that came for these requests.
    pub wasted: u64,
    /// The payload of requests without an end.
    pub unresolved: u64,
}

impl Counts {
    fn add(&mut self, other: &Self) {
        self.requests += other.requests;
        self.bytes += other.bytes;
        self.refused += other.refused;
        self.reads.add(other.reads);
        self.attempts.add(other.attempts);
        self.wasted += other.wasted;
        self.unresolved += other.unresolved;
    }
}

/// Spaces the requests of a load, also those after the first of a read.
struct Pace {
    rate: f64,
    since: OnceLock<Instant>,
    turns: AtomicU64,
}

impl Pace {
    async fn turn(&self) {
        if self.rate > 0. {
            let since = *self.since.get_or_init(Instant::now);
            let turn = self.turns.fetch_add(1, Relaxed) as f64;
            // A wait that is longer than any step does not have to be exact.
            let wait = Duration::from_secs_f64((turn / self.rate).min(1e9));
            sleep_until((since + wait).into()).await;
        }
    }
}

/// As documented for v5, a load that repeats its objects does not repeat those
/// that it could not read.
struct Gone {
    rows: Box<[AtomicU64]>,
    left: AtomicU64,
    turn: AtomicU64,
    /// None is left.
    all: watch::Sender<bool>,
}

impl Gone {
    fn new(rows: u64) -> Self {
        Self {
            rows: (0..rows.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(),
            left: AtomicU64::new(rows),
            turn: AtomicU64::new(0),
            all: watch::Sender::new(false),
        }
    }

    fn place(&self, row: u64) -> (&AtomicU64, u64) {
        (&self.rows[(row / 64) as usize], 1 << (row % 64))
    }

    fn has(&self, row: u64) -> bool {
        let (word, bit) = self.place(row);
        word.load(Relaxed) & bit != 0
    }

    fn add(&self, row: u64) {
        let (word, bit) = self.place(row);
        if word.fetch_or(bit, Relaxed) & bit == 0 && self.left.fetch_sub(1, Relaxed) == 1 {
            self.all.send_replace(true);
        }
    }

    /// Wait for a turn. `false` if there is nothing to take it for.
    async fn turn(&self, pace: &Pace) -> bool {
        if pace.rate <= 0. {
            return true;
        }
        let mut all = self.all.subscribe();
        tokio::select! {
            biased;
            _ = all.wait_for(|all| *all) => false,
            () = pace.turn() => true,
        }
    }

    /// The next index whose row is not gone.
    async fn next(&self, row: impl Fn(u64) -> u64) -> Option<u64> {
        let mut skipped = 0u32;
        while self.left.load(Relaxed) > 0 {
            let index = self.turn.fetch_add(1, Relaxed);
            if !self.has(row(index)) {
                return Some(index);
            }
            skipped += 1;
            if skipped.is_multiple_of(1024) {
                // The other lanes have to answer in between.
                yield_now().await;
            }
        }
        None
    }
}

/// What the lanes of a load that reads ranges share.
pub(crate) struct Ranges {
    settings: Settings,
    pace: Pace,
    gone: Option<Gone>,
    /// When the next read can fail without a request.
    refusal: Mutex<Option<Instant>>,
    closed: watch::Sender<bool>,
    counts: Mutex<Counts>,
}

impl Ranges {
    /// `repeats` is the number of objects of a load that starts again with the
    /// first one. This takes over the rate limit.
    pub fn new(settings: Settings, limits: &mut Limits, repeats: Option<u64>) -> Self {
        Self {
            settings,
            pace: Pace {
                rate: std::mem::take(&mut limits.rate),
                since: OnceLock::new(),
                turns: AtomicU64::new(0),
            },
            gone: repeats.map(Gone::new),
            refusal: Mutex::default(),
            closed: watch::Sender::new(false),
            counts: Mutex::default(),
        }
    }

    /// What the lanes did that have ended.
    pub fn counts(&self) -> Counts {
        *self.counts.lock().unwrap()
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    /// Wait until another read can fail without a request. A list of objects
    /// that are all too small would be over in no time otherwise, or keep the
    /// processors busy.
    async fn refuse(&self) {
        let at = {
            let mut next = self.refusal.lock().unwrap();
            let at = next.map_or_else(Instant::now, |next| next.max(Instant::now()));
            *next = Some(at + REFUSALS);
            at
        };
        sleep_until(at.into()).await;
    }

    /// `false` if the step stops before the end of `wait`, or has no object
    /// left that it can read.
    async fn unless_over(&self, wait: impl Future<Output = ()>) -> bool {
        let mut closed = self.closed.subscribe();
        let mut all = self.gone.as_ref().map(|gone| gone.all.subscribe());
        let nothing_left = async {
            match &mut all {
                Some(all) => drop(all.wait_for(|all| *all).await),
                None => pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => false,
            () = nothing_left => false,
            () = wait => true,
        }
    }

    /// Wait before another request for the same range. `false` if the read has
    /// failed, also because the step ends.
    async fn again(&self, tries: u32, wait: f64) -> bool {
        let wait = async {
            sleep(backoff(tries, wait)).await;
            self.pace.turn().await;
        };
        tries < self.settings.retries && self.unless_over(wait).await
    }
}

/// As in `OperationRetryPolicy` of v5, where `part` is from 0 to 1.
fn backoff(tries: u32, part: f64) -> Duration {
    let most = Duration::from_millis(200 << tries.min(16)).min(Duration::from_secs(1));
    most.mul_f64(part)
}

/// Whether a server can have a better answer to the same request. As in v5,
/// it cannot after an answer that says what is wrong with the request, and not
/// either after one that is wrong itself.
fn passes(reason: RequestError) -> bool {
    match reason {
        RequestError::Transport => true,
        RequestError::Http(507) => false,
        RequestError::Http(status) => matches!(status, 413 | 414 | 500.. | ..100),
        _ => false,
    }
}

/// The lane of a route that takes the requests of others, for ranges or to
/// delete objects.
pub(crate) trait Carrier: Connection {
    /// Connect to where the route leads, which [Connection::try_acquire] has
    /// chosen.
    fn open(&mut self) -> impl Future<Output = Result<(), RequestError>>;
    /// There is nothing to request there any more.
    fn leave(&mut self) {}
    /// Send one request on this connection.
    fn read(
        &mut self,
        path: &str,
        version: &mut String,
        span: Span,
        reply: &mut Reply,
    ) -> impl Future<Output = Result<(), RequestError>>;
    /// Likewise, to delete objects.
    fn remove(&mut self, request: &mut Request) -> impl Future<Output = Result<(), RequestError>>;
    /// The last answer's latency and time to its first byte.
    fn times(&self) -> [u64; 2];
}

impl Carrier for super::Lane {
    async fn open(&mut self) -> Result<(), RequestError> {
        let connected = self.client.as_mut().expect("an S3 load").open().await;
        connected.map_err(|_| RequestError::Transport)
    }

    async fn read(
        &mut self,
        path: &str,
        version: &mut String,
        span: Span,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        let client = self.client.as_mut().expect("an S3 load");
        client.read_range(path, version, span, reply).await
    }

    async fn remove(&mut self, request: &mut Request) -> Result<(), RequestError> {
        request
            .send(self.client.as_mut().expect("an S3 load"))
            .await
    }

    fn times(&self) -> [u64; 2] {
        let client = self.client.as_ref().expect("an S3 load");
        [client.latency_us(), client.ttfb_us()]
    }
}

/// What a lane reads next.
enum Choice {
    Span(Span),
    /// The object has no such range.
    Nothing(&'static str),
    Broken(String),
}

pub(crate) struct Lane<C> {
    carrier: C,
    plan: Arc<Plan>,
    rng: fastrand::Rng,
    path: String,
    version: String,
    size: usize,
    choice: Choice,
    /// The route of the next request, if it is open already.
    opened: Option<Result<(), RequestError>>,
    /// Of a request that has not ended.
    reply: Option<Reply>,
    /// How the last request failed, until another one goes out.
    waiting: Option<RequestError>,
    counts: Counts,
}

impl<C: Carrier> Lane<C> {
    fn ranges(&self) -> &Ranges {
        self.plan.ranges.as_ref().expect("a load with ranges")
    }

    /// Send one request for `span`.
    async fn attempt(&mut self, span: Span) -> Result<(), RequestError> {
        let result = match self.opened.take() {
            Some(opened) => opened,
            None => self.carrier.open().await,
        };
        // It stays here if this is dropped.
        let reply = self.reply.insert(Reply::new(span));
        let result = match result {
            Ok(()) => {
                let (path, version) = (&self.path, &mut self.version);
                self.carrier.read(path, version, span, reply).await
            }
            closed => closed,
        };
        let received = reply.received();
        self.counts.requests += u64::from(reply.was_sent());
        self.reply = None;
        if let Err(reason) = result {
            self.counts.attempts.count(reason);
            self.counts.wasted += received;
        }
        result
    }

    /// Send requests for `span` until one has an answer that lasts.
    async fn read(&mut self, span: Span) -> Result<(), RequestError> {
        let mut tries = 0;
        loop {
            let Err(reason) = self.attempt(span).await else {
                return Ok(());
            };
            self.waiting = Some(reason);
            let wait = self.rng.f64();
            if !passes(reason) || !self.ranges().again(tries, wait).await {
                return Err(reason);
            }
            tries += 1;
            while !self.carrier.try_acquire() {
                let wait = sleep(Duration::from_millis(10));
                if !self.ranges().unless_over(wait).await {
                    return Err(reason);
                }
            }
            let plan = self.plan.clone();
            let ranges = plan.ranges.as_ref().expect("a load with ranges");
            let open = async { self.opened = Some(self.carrier.open().await) };
            if !ranges.unless_over(open).await {
                self.carrier.leave();
                return Err(reason);
            }
            self.waiting = None;
        }
    }
}

impl<C: Carrier> by_bucket::Located for Lane<C> {
    fn path(&self) -> &str {
        &self.path
    }
}

impl<C: Carrier> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;
    const WAITS: bool = true;

    fn try_acquire(&mut self) -> bool {
        self.carrier.try_acquire()
    }

    async fn admit(&mut self, index: u64) -> Option<u64> {
        let plan = self.plan.clone();
        let ranges = plan.ranges.as_ref()?;
        let index = match &ranges.gone {
            Some(gone) if !gone.turn(&ranges.pace).await => return None,
            Some(gone) => gone.next(|index| plan.row(index)).await?,
            None => {
                ranges.pace.turn().await;
                index
            }
        };
        let (row, path) = (plan.row(index), &mut self.path);
        let found = if plan.versions {
            plan.items.versioned_path(row, path, &mut self.version)
        } else {
            plan.items.path(row, path)
        };
        self.choice = match found {
            Ok(_) if !spt_driver_s3::is_object(&self.path) => {
                ranges.refuse().await;
                Choice::Nothing("S3 cannot have an object with its name")
            }
            Ok(size) => {
                self.size = size;
                let draw = |bound| self.rng.u64(..bound);
                match ranges.settings.policy.select(size as u64, draw) {
                    Ok(span) => Choice::Span(span),
                    Err(reason) => {
                        ranges.refuse().await;
                        Choice::Nothing(reason)
                    }
                }
            }
            Err(reason) => Choice::Broken(reason),
        };
        Some(index)
    }

    async fn prepare(&mut self, _: u64) -> Result<(), Failure> {
        self.opened = None;
        if let Choice::Span(_) = self.choice {
            self.opened = Some(self.carrier.open().await);
        } else {
            self.carrier.leave();
        }
        Ok(())
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = self.plan.clone();
        let row = plan.row(index);
        let unfinished = Unfinished(&plan, index, row);
        let result = match &mut self.choice {
            Choice::Span(span) => {
                let span = *span;
                let result = self.read(span).await;
                self.waiting = None;
                if let Err(reason) = result {
                    self.counts.reads.count(reason);
                }
                result.map(|()| span.length())
            }
            Choice::Nothing(reason) => {
                self.counts.refused += 1;
                Err(RequestError::NoRange(reason))
            }
            Choice::Broken(reason) => return Err(Failure::Fatal(std::mem::take(reason))),
        };
        let bytes = result.map_err(|reason| {
            plan.storage_error.get_or_init(|| reason);
            if let Some(gone) = &self.ranges().gone {
                gone.add(row);
            }
            Failure::Storage
        })?;
        plan.keep_version(index, row, &mut self.path, &self.version);
        if let Some(output) = &plan.output {
            plan.keep(output, index, row, &self.path, self.size)?;
        }
        std::mem::forget(unfinished);
        self.counts.bytes += bytes;
        let [latency_us, first_byte_us] = self.carrier.times();
        Ok(Sample {
            bytes,
            latency_us,
            first_byte_us: Some(first_byte_us),
        })
    }

    fn has_failed(&mut self) -> bool {
        let Some(reason) = self.waiting.take() else {
            return false;
        };
        self.counts.reads.count(reason);
        self.plan.storage_error.get_or_init(|| reason);
        // The engine may have dropped the read while it opened a connection for
        // its next request.
        self.carrier.leave();
        true
    }
}

impl<C> Drop for Lane<C> {
    fn drop(&mut self) {
        // The step stopped before a read could use this connection.
        if let Some(Err(reason)) = self.opened {
            self.counts.attempts.count(reason);
        }
        if let Some(reply) = &self.reply {
            self.counts.requests += u64::from(reply.was_sent());
            self.counts.unresolved += reply.received();
        }
        if let Some(ranges) = &self.plan.ranges {
            ranges.counts.lock().unwrap().add(&self.counts);
        }
    }
}

/// A load that reads ranges, on any route.
pub(crate) struct Ranged<W>(pub Arc<W>, pub Arc<Plan>);

impl<W: Workload<Client: Carrier>> Workload for Ranged<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            carrier: self.0.connect(shard, lane)?,
            plan: self.1.clone(),
            rng: fastrand::Rng::new(),
            path: String::with_capacity(128),
            version: String::new(),
            size: 0,
            choice: Choice::Nothing(""),
            opened: None,
            reply: None,
            waiting: None,
            counts: Counts::default(),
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
        if let Some(ranges) = &self.1.ranges {
            // A read that waits for another request has failed.
            ranges.closed.send_replace(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_range_needs_a_plain_read() {
        let config = || {
            json!({
                "load": {"op": {"retry": false, "retryLimit": 3, "read": {"range": {"size": "1KB"}}}},
                "storage": {"driver": {"type": "s3"}, "integrity": {"mode": "none"}, "net": {"timeoutMilliSec": 1}},
            })
        };
        let parse = |v: &Value, op| Settings::parse(v, op, StepKind::Ordinary);
        let settings = parse(&config(), OpType::Read).unwrap().unwrap();
        assert_eq!((settings.policy.length(), settings.retries), (1024, 0));
        for (limit, retries) in [(json!(3), Some(3)), (json!(0), Some(0)), (json!(-1), None)] {
            let mut config = config();
            config["load"]["op"]["retryLimit"] = limit;
            assert!(parse(&config, OpType::Read).is_ok());
            config["load"]["op"]["retry"] = json!(true);
            let settings = parse(&config, OpType::Read).ok().flatten();
            assert_eq!(settings.map(|settings| settings.retries), retries);
        }
        let mut upper = config();
        upper["storage"]["integrity"]["mode"] = json!("NONE");
        assert!(parse(&upper, OpType::Read).is_ok());
        assert!(parse(&config(), OpType::Create).is_err());
        assert!(Settings::parse(&config(), OpType::Read, StepKind::Mixed).is_err());
        for (path, value) in [
            ("/storage/driver/type", json!("s3-rdma")),
            ("/storage/integrity/mode", json!("metadata")),
            ("/storage/net/timeoutMilliSec", json!(0)),
        ] {
            let mut config = config();
            *config.pointer_mut(path).unwrap() = value;
            assert!(parse(&config, OpType::Read).is_err(), "{path}");
            // They do not matter without a range.
            config["load"]["op"]["read"]["range"] = json!({});
            assert_eq!(parse(&config, OpType::Create), Ok(None));
        }
    }

    #[test]
    fn only_a_lasting_answer_ends_a_read() {
        for status in [413, 414, 500, 502, 503, 504, 599] {
            assert!(passes(RequestError::Http(status)), "{status}");
        }
        for status in [301, 400, 403, 404, 408, 416, 429, 499, 507] {
            assert!(!passes(RequestError::Http(status)), "{status}");
        }
        assert!(passes(RequestError::Transport));
        assert!(!passes(RequestError::Range("")));
        let most: Vec<_> = (0..5).map(|n| backoff(n, 1.).as_millis()).collect();
        assert_eq!(most, [200, 400, 800, 1000, 1000]);
        assert_eq!(backoff(u32::MAX, 0.5), Duration::from_millis(500));
    }

    #[tokio::test]
    async fn what_is_gone_is_left_out_until_nothing_is_left() {
        let gone = Gone::new(70);
        let row = |index| index % 70;
        for lost in (0..70).filter(|row| ![3, 69].contains(row)) {
            gone.add(lost);
            gone.add(lost);
        }
        for next in [3, 69, 73, 139] {
            assert_eq!(gone.next(row).await, Some(next));
        }
        gone.add(3);
        assert_eq!(gone.next(row).await, Some(209));
        gone.add(69);
        assert_eq!(gone.next(row).await, None);
    }
}
