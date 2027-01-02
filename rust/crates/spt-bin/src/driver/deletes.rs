//! A step that deletes what an integrity manifest lists, many objects with one
//! request. It accounts for each object, and not only for its requests.
use super::{carrier::Carrier, *};
use spt_driver_s3::delete::{Answer, Batch};
use std::{
    ops::Range,
    time::{SystemTime, UNIX_EPOCH},
};

mod batches;
mod budget;
mod detail;
pub(crate) mod evidence;
mod files;
mod journal;
pub(crate) mod presence;
mod settings;
pub(crate) mod share;
use batches::Run;
pub(crate) use batches::{Batches, MAX_TURNS};
pub(crate) use budget::{Outcome, Tally};
pub(crate) use detail::{Findings, Summary, describe};
use journal::{End, Entry, Journal};
use presence::Marks;
pub(crate) use settings::{Settings, are_asked};
pub(crate) use share::{Done, Times};
use share::{History, PACE};

/// As v5 explains every object of a request that failed as a whole.
const FAILED: &str = "S3 DELETE request failed at the transport or service boundary";
const REFUSED: &str = "the service did not delete all objects of a request";

/// The objects that the step has to delete.
#[derive(Default)]
pub(crate) struct Selection {
    runs: Vec<Run>,
    pub rows: u64,
    /// How many of them are versions, and not the current object of their key.
    exact: u64,
}

impl Selection {
    /// Add the next object of the list.
    pub fn add(&mut self, record: &spt_integrity::Record) {
        Run::add(&mut self.runs, &record.bucket);
        self.rows += 1;
        self.exact += u64::from(!record.version.is_empty());
    }

    fn of(items: &Items, stop: &dyn Fn() -> bool) -> Result<Self, String> {
        let mut all = Self::default();
        items.visit(0..items.len().unwrap_or_default(), |record| {
            if all.rows.is_multiple_of(4096) && stop() {
                return Err("cancelled".into());
            }
            all.add(&record);
            Ok(())
        })?;
        Ok(all)
    }

    /// What each request deletes of them, if it has up to `size`.
    pub fn batches(&self, size: u64) -> Batches {
        Batches::new(size, &self.runs)
    }

    /// Whether there are so many changes of the bucket that single objects
    /// keep the order of the list.
    pub fn keeps_order(&self) -> bool {
        self.runs.len() > MAX_TURNS
    }

    /// How many places the metrics have for its buckets.
    fn places(&self) -> usize {
        self.runs.len().min(MAX_BUCKETS + 1)
    }
}

/// Objects of one bucket that requests attempted, deleted, and did not delete.
pub(crate) type Bucket = [u64; 3];

/// What the lanes of one thread did.
#[derive(Default)]
struct Live {
    tally: Tally,
    buckets: Vec<Bucket>,
    /// Requests that failed on their route, also without an operation.
    attempts: u64,
    /// The duration and the latency of the operation that is recorded next,
    /// and where its objects are.
    timed: Option<[u64; 2]>,
    run: usize,
    /// Entries that are not in the journal yet.
    entries: Vec<u8>,
    /// What the controller needs for a percentage.
    history: History,
}

#[derive(Default)]
#[repr(align(128))]
struct Shard(Mutex<Live>);

pub(crate) struct Deletes {
    pub settings: Settings,
    pub selection: Selection,
    /// What is known about each object, apart from the journal.
    pub marks: Marks,
    batches: Batches,
    shards: Box<[Shard]>,
    journal: OnceLock<Journal>,
    /// Too much has failed to go on.
    over: AtomicBool,
    /// It was more than the failure budget, which a later success cannot mend.
    exceeded: AtomicBool,
    /// The step has other engines too, and their controller can end it.
    pub controller: Option<spt_cluster::session::Progress>,
    started: OnceLock<Instant>,
    closed: OnceLock<Instant>,
    /// The last request was over.
    ended: OnceLock<Instant>,
    /// How long the looks took at all objects before and after that.
    pub looked: [OnceLock<Duration>; 2],
    /// What they have to warn about.
    pub warnings: Mutex<Vec<String>>,
    pub summary: OnceLock<Summary>,
}

/// A thread that looks at the percentage while the step runs, if there is one.
pub(crate) struct Watch(Arc<Plan>, Option<std::thread::JoinHandle<()>>);

impl Watch {
    pub fn new(plan: &Arc<Plan>) -> std::io::Result<Self> {
        let mut watch = Self(plan.clone(), None);
        // The controller looks at that of several engines.
        let alone = |deletes: &Deletes| deletes.controller.is_none() && deletes.changes();
        if plan.deletes.as_ref().is_some_and(alone) {
            let plan = plan.clone();
            let thread = std::thread::Builder::new().name("failure budget".into());
            watch.1 = Some(thread.spawn(move || plan.deletes.iter().for_each(Deletes::watch))?);
        }
        Ok(watch)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        // Also after an error.
        self.0.deletes.iter().for_each(Deletes::end);
        if let Some(thread) = self.1.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

/// More buckets than these share one place.
pub(crate) const MAX_BUCKETS: usize = 100;

fn slot(run: usize) -> usize {
    run.min(MAX_BUCKETS)
}

impl Deletes {
    pub fn new(settings: Settings, items: &Items, stop: &dyn Fn() -> bool) -> Result<Self, String> {
        let selection = Selection::of(items, stop)?;
        let batches = selection.batches(settings.batch);
        Ok(Self {
            settings,
            marks: Marks::new(selection.rows),
            selection,
            batches,
            shards: [].into(),
            journal: OnceLock::new(),
            over: AtomicBool::new(false),
            exceeded: AtomicBool::new(false),
            controller: None,
            started: OnceLock::new(),
            closed: OnceLock::new(),
            ended: OnceLock::new(),
            looked: Default::default(),
            warnings: Mutex::default(),
            summary: OnceLock::new(),
        })
    }

    /// The number of shards is only known once the NICs are.
    pub fn with_shards(mut self, shards: usize) -> Self {
        let buckets = self.selection.places();
        let shard = || {
            Shard(Mutex::new(Live {
                buckets: vec![Bucket::default(); buckets],
                ..Live::default()
            }))
        };
        self.shards = (0..shards).map(|_| shard()).collect();
        self
    }

    /// How many requests the objects need.
    pub fn requests(&self) -> u64 {
        self.batches.len()
    }

    /// What each request has to delete.
    pub fn batches(&self) -> &Batches {
        &self.batches
    }

    /// Begin the measured time. Every outcome goes to `journal`.
    pub fn start(&self, journal: File) {
        self.journal.get_or_init(|| Journal::new(journal));
        self.started.get_or_init(Instant::now);
    }

    /// The last request has ended, or nobody waits for it any more.
    pub fn end(&self) {
        self.ended.get_or_init(Instant::now);
    }

    fn live(&self) -> impl Iterator<Item = std::sync::MutexGuard<'_, Live>> {
        self.shards.iter().map(|shard| shard.0.lock().unwrap())
    }

    pub fn tally(&self) -> Tally {
        Tally::sum(self.live().map(|live| live.tally)).unwrap_or_default()
    }

    /// Requests that failed on their route.
    pub fn attempts(&self) -> u64 {
        self.live().map(|live| live.attempts).sum()
    }

    /// What has become of the requests and their objects until now.
    pub fn done(&self) -> Done {
        // The threads tell what they have done after this, and not before.
        let now = Instant::now();
        let times = self.times(now);
        let mut done = Done {
            buckets: vec![Bucket::default(); self.selection.places()],
            moments: match times.worked() {
                Some(time) if self.changes() => History::until(time),
                _ => Vec::new(),
            },
            said: spt_cluster::session::clock(now),
            times,
            ..Done::default()
        };
        for live in self.live() {
            live.history.sum(&mut done.moments);
            done.tally = Tally::sum([done.tally, live.tally]).unwrap_or_default();
            done.attempts += live.attempts;
            for (sum, bucket) in done.buckets.iter_mut().zip(&live.buckets) {
                (0..3).for_each(|i| sum[i] += bucket[i]);
            }
        }
        done
    }

    fn times(&self, now: Instant) -> Times {
        // What happens after `now` is not known yet.
        let at = |time: &OnceLock<Instant>| time.get().copied().filter(|time| *time <= now);
        let between = |from, to| Some(at(to)?.saturating_duration_since(at(from)?));
        Times {
            elapsed: at(&self.started).map(|start| now.saturating_duration_since(start)),
            scheduled: between(&self.started, &self.closed),
            drain: between(&self.closed, &self.ended),
            looked: self.looked.each_ref().map(|looked| looked.get().copied()),
        }
    }

    /// Add the block `delete` to a row with the other metrics.
    pub fn describe(&self, row: &mut Value) {
        let (done, end) = (self.done(), self.summary.get());
        describe(row, &self.settings, &self.selection, &[done], end);
    }

    /// Whether the step fails by a percentage, which changes all the time.
    fn changes(&self) -> bool {
        let policy = &self.settings.policy;
        policy.percentage && policy.max_percent > 0.
    }

    /// Stop if more has failed than the step may fail. An answer that cannot
    /// be right ends it in any case. One of several engines cannot judge a
    /// percentage.
    fn judge(&self) {
        let tally = self.tally();
        let elapsed = self.started.get().map(Instant::elapsed);
        let policy = &self.settings.policy;
        let alone = self.controller.is_none() || !policy.percentage;
        let exceeded = alone && policy.is_exceeded(&tally, Some(elapsed.unwrap_or_default()));
        if exceeded {
            self.exceeded.store(true, Relaxed);
        }
        if tally.broken > 0 || exceeded {
            self.over.store(true, Relaxed);
        }
    }

    /// Look at the percentage again and again until the last request is over,
    /// as it can also change without a failure, and once the time of grace is.
    fn watch(&self) {
        let Some(started) = self.started.get() else {
            return;
        };
        while self.ended.get().is_none() {
            let number = started.elapsed().as_nanos() / PACE.as_nanos() + 1;
            let number = u32::try_from(number).unwrap_or(u32::MAX);
            let at = *started + PACE * number;
            while let Some(left) = at.checked_duration_since(Instant::now()) {
                if self.ended.get().is_some() {
                    return;
                }
                std::thread::park_timeout(left);
            }
            self.judge();
        }
    }

    /// Whether the failure budget has ended the step.
    pub fn is_exceeded(&self) -> bool {
        self.exceeded.load(Relaxed)
    }

    fn is_over(&self) -> bool {
        let ended = self.controller.as_ref();
        self.over.load(Relaxed) || ended.is_some_and(spt_cluster::session::Progress::is_enough)
    }

    /// Account for a request of `objects` from `run`.
    fn settle(
        &self,
        shard: usize,
        run: usize,
        objects: u64,
        entry: &Entry<'_>,
        failed: bool,
    ) -> io::Result<()> {
        /// How many bytes of entries a thread collects.
        const ENTRIES: usize = 64 << 10;
        let journal = self.journal.get().ok_or(io::ErrorKind::NotConnected)?;
        let mut live = self.shards[shard].0.lock().unwrap();
        let live = &mut *live;
        let [accepted, lost] = live.tally.count(&entry.end, objects, self.settings.batch);
        if self.controller.is_some()
            && self.changes()
            && let Some(started) = self.started.get()
        {
            live.history.add(started.elapsed(), &live.tally);
        }
        let bucket = &mut live.buckets[slot(run)];
        bucket[0] += objects;
        bucket[1] += accepted;
        bucket[2] += lost;
        live.attempts += u64::from(failed);
        live.timed = (entry.duration > 0).then_some([entry.duration, entry.latency]);
        live.run = run;
        entry.encode(&mut live.entries);
        if live.entries.len() >= ENTRIES {
            journal.append(&mut live.entries)?;
        }
        Ok(())
    }

    /// The journal with every entry, once all lanes are gone.
    pub fn journal(&self) -> io::Result<File> {
        let journal = self.journal.get().ok_or(io::ErrorKind::NotConnected)?;
        for mut live in self.live() {
            journal.append(&mut live.entries)?;
        }
        journal
            .finish()
            .ok_or_else(|| io::ErrorKind::NotConnected.into())
    }
}

/// A request for objects of one bucket, and the answer to it.
#[derive(Default)]
pub(crate) struct Request {
    /// Whether it has only one object, which needs no list.
    single: bool,
    /// As request paths, of the bucket and of a single object.
    bucket: String,
    path: String,
    version: String,
    batch: Batch,
    answer: Answer,
}

impl Request {
    /// The inner error says that there can be no such request.
    fn fill(
        &mut self,
        items: &Items,
        rows: Range<u64>,
    ) -> Result<Result<(), &'static str>, String> {
        self.single = rows.end - rows.start == 1;
        self.batch.clear();
        let mut possible = Ok(());
        items.visit(rows, |record| {
            if self.single {
                self.path.clear();
                record.path(&mut self.path);
                self.version.clone_from(&record.version);
                return Ok(());
            }
            if self.batch.is_empty() {
                self.bucket.clear();
                self.bucket.push('/');
                self.bucket.push_str(&record.bucket);
            }
            if possible.is_ok() {
                possible = self.batch.add(&record.key, &record.version);
            }
            Ok(())
        })?;
        Ok(possible)
    }

    /// Send it on an open connection.
    pub async fn send(&mut self, client: &mut Client) -> Result<(), RequestError> {
        if self.single {
            return client
                .request_version::<true>("DELETE", &self.path, &self.version, &[])
                .await
                .map(drop);
        }
        client
            .delete_batch::<true>(&self.bucket, &mut self.batch, &mut self.answer)
            .await?;
        self.answer
            .reconcile(&self.batch)
            .map_err(RequestError::Delete)?;
        if self.answer.refused().is_empty() {
            Ok(())
        } else {
            Err(RequestError::Delete(REFUSED))
        }
    }
}

/// What a lane works on.
struct Work {
    index: u64,
    objects: u64,
    run: usize,
    /// There can be no such request.
    impossible: Option<&'static str>,
    began: Instant,
    /// The same in microseconds since 1970.
    start: u64,
}

/// For [Work::began] and [Work::start].
fn now() -> (Instant, u64) {
    let (now, clock) = (Instant::now(), SystemTime::now());
    let start = clock.duration_since(UNIX_EPOCH).unwrap_or_default();
    (now, start.as_micros() as u64)
}

pub(crate) struct Lane<C> {
    carrier: C,
    plan: Arc<Plan>,
    shard: usize,
    request: Request,
    work: Option<Work>,
    /// Whether the engine counts the request as attempted.
    issued: bool,
    /// The route of the request, if it is open already.
    opened: Option<Result<(), RequestError>>,
}

impl<C> Lane<C> {
    fn load(&mut self, index: u64) -> Result<&mut Work, Failure> {
        let (began, start) = now();
        let deletes = self.plan.deletes.as_ref().expect("a step that deletes");
        let (rows, run) = (deletes.batches.get(index))
            .ok_or_else(|| Failure::Fatal("a request without objects".into()))?;
        let objects = rows.end - rows.start;
        let filled = self.request.fill(&self.plan.items, rows);
        Ok(self.work.insert(Work {
            index,
            objects,
            run,
            impossible: filled.map_err(Failure::Fatal)?.err(),
            began,
            start,
        }))
    }
}

impl<C: Carrier> Lane<C> {
    async fn send(&mut self) -> Result<(), RequestError> {
        match self.opened.take() {
            Some(opened) => opened?,
            None => self.carrier.open().await?,
        }
        self.carrier.remove(&mut self.request).await
    }
}

impl<C: Carrier> Connection for Lane<C> {
    const DEFER_CLAIM: bool = C::DEFER_CLAIM;
    const TIME_FROM_CLAIM: bool = C::TIME_FROM_CLAIM;

    fn ready(&mut self) -> bool {
        let deletes = self.plan.deletes.as_ref();
        deletes.is_some_and(|deletes| !deletes.is_over()) && self.carrier.ready()
    }

    fn try_acquire(&mut self) -> bool {
        self.carrier.try_acquire()
    }

    async fn prepare(&mut self, index: u64) -> Result<(), Failure> {
        self.opened = None;
        if self.load(index)?.impossible.is_some() {
            self.carrier.leave();
        } else {
            self.opened = Some(self.carrier.open().await);
        }
        Ok(())
    }

    fn claimed(&mut self) {
        if let Some(work) = self.work.as_mut().filter(|_| C::TIME_FROM_CLAIM) {
            (work.began, work.start) = now();
        }
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = self.plan.clone();
        let deletes = plan.deletes.as_ref().expect("a step that deletes");
        if !C::DEFER_CLAIM {
            self.load(index)?;
        }
        self.issued = true;
        let impossible = self.work.as_ref().and_then(|work| work.impossible);
        let result = match impossible {
            Some(reason) => Err(RequestError::Delete(reason)),
            None => self.send().await,
        };
        self.issued = false;
        let work = self.work.take().expect("a request with objects");
        let [latency, _] = self.carrier.times();
        let refused = self.request.answer.refused();
        let (answered, end) = match result {
            Ok(()) => (true, End::Answered((&[][..]).into())),
            Err(RequestError::Delete(_)) if impossible.is_some() => {
                (false, End::Failed(FAILED.into()))
            }
            Err(RequestError::Delete(REFUSED)) => (true, End::Answered(refused.into())),
            Err(RequestError::Delete(reason)) => (true, End::Broken(reason.into())),
            // It has deleted something else, or nobody knows what.
            Err(reason @ (RequestError::OtherVersion | RequestError::Unnamed)) => {
                (true, End::Broken(reason.to_string().into()))
            }
            Err(RequestError::Http(_)) => (true, End::Failed(FAILED.into())),
            Err(_) => (false, End::Failed(FAILED.into())),
        };
        // Zero stands for a time that nobody knows.
        let duration = work.began.elapsed().as_micros().max(1) as u64;
        let entry = Entry {
            request: work.index,
            start: work.start,
            duration: if answered { duration } else { 0 },
            latency: if answered {
                latency.clamp(1, duration)
            } else {
                0
            },
            end,
        };
        let failed = result.is_err() && impossible.is_none();
        deletes
            .settle(self.shard, work.run, work.objects, &entry, failed)
            .map_err(|_| Failure::Fatal("cannot keep what became of a request".into()))?;
        result.map_err(|reason| {
            plan.storage_error.get_or_init(|| reason);
            deletes.judge();
            Failure::Storage
        })?;
        Ok(Sample {
            bytes: 0,
            latency_us: latency,
            first_byte_us: None,
        })
    }
}

impl<C> Drop for Lane<C> {
    fn drop(&mut self) {
        let Some(deletes) = &self.plan.deletes else {
            return;
        };
        if let (true, Some(work)) = (self.issued, &self.work) {
            let entry = Entry {
                request: work.index,
                start: work.start,
                duration: 0,
                latency: 0,
                end: End::Unresolved,
            };
            // If this fails, the journal and the counts do not agree.
            let _ = deletes.settle(self.shard, work.run, work.objects, &entry, false);
        }
        // The step stopped before a request could use this connection.
        if let Some(Err(_)) = self.opened {
            deletes.shards[self.shard].0.lock().unwrap().attempts += 1;
        }
    }
}

/// A step that deletes, on any route.
pub(crate) struct Deleting<W>(pub Arc<W>, pub Arc<Step>);

impl<W> Deleting<W> {
    fn deletes(&self) -> &Deletes {
        self.1.plan.deletes.as_ref().expect("a step that deletes")
    }
}

impl<W: Workload<Client: Carrier>> Workload for Deleting<W> {
    type Client = Lane<W::Client>;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(Lane {
            carrier: self.0.connect(shard, lane)?,
            plan: self.1.plan.clone(),
            shard,
            request: Request::default(),
            work: None,
            issued: false,
            opened: None,
        })
    }
    fn record(&self, shard: usize, _: u64, result: Option<&Sample>) {
        // The lane is on this thread and has just left them here.
        let deletes = self.deletes();
        let mut live = deletes.shards[shard].0.lock().unwrap();
        let (timed, run) = (live.timed.take(), live.run);
        drop(live);
        let [duration, latency] = timed.unwrap_or_default();
        let metrics = &self.1.metrics;
        let succeeded = result.is_some();
        let record = move |meters: &Meters, shard| {
            meters.record_request(shard, succeeded, duration, latency);
        };
        record(metrics.meters(), shard);
        if let Some(buckets) = metrics.buckets() {
            let place = buckets.place(&deletes.selection.runs[run].bucket);
            buckets.add(place, shard, record);
        }
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn gives_up(&self) -> bool {
        self.deletes().is_over()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.deletes().closed.get_or_init(Instant::now);
        self.0.close_window(stop, in_flight);
    }
}
