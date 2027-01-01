//! What the lanes of a load have to do next. Started objects go first, the
//! oldest one before the others. Objects that find no place wait, and smaller
//! ones, which need none, pass them.
use crate::driver::mixed::Choice;
use spt_driver_s3::{RequestError, multipart::Receipt};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    pin::pin,
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};
use tokio::sync::Notify;

/// As in v5, for a part that has failed.
const RETRIES: u32 = 3;
const DIFFER: RequestError = RequestError::Range("the parts are of different versions");

/// An object that takes several requests.
#[derive(Debug)]
pub(super) struct Object {
    /// Of the operation, and of the object that it works on.
    pub index: u64,
    pub row: u64,
    /// Only in a mixed step.
    pub choice: Option<Choice>,
    pub path: String,
    /// What the list says. Empty for the latest one.
    pub version: String,
    pub size: u64,
    /// That of every part except the last one.
    pub part: u64,
    /// It is stored, and not read.
    pub creates: bool,
}

impl Object {
    pub fn parts(&self) -> u32 {
        u32::try_from(self.size.div_ceil(self.part)).expect("a checked number of parts")
    }

    /// Where the part begins, and its length.
    pub fn span(&self, part: u32) -> (u64, u64) {
        let start = u64::from(part) * self.part;
        (start, self.part.min(self.size - start))
    }
}

/// A request that has ended, for the log of the uploads.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Timing {
    /// In milliseconds since 1970.
    pub start: u64,
    pub duration: u64,
    pub latency: u64,
}

/// What the target has of an upload, in the order of its parts.
#[derive(Debug, Default)]
pub(super) struct Sent {
    pub parts: Vec<(Receipt, Timing)>,
}

/// What somebody does to end an object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Ending {
    /// Learns what has become of it. An upload gets completed first.
    Concludes,
    /// Has the upload dropped. The step has counted the object already, and
    /// says why this has to be.
    Drops { stops: bool, why: String },
}

/// How far a started object is.
struct Progress {
    object: Arc<Object>,
    /// Since its first request goes out.
    began: Option<Instant>,
    /// The ID of an upload, whose parts can go out then.
    upload: Option<Arc<str>>,
    /// The first part that nobody has sent yet.
    next: u32,
    /// Parts to send again, with the number of their failures.
    again: Vec<(u32, u32)>,
    /// Requests without an answer.
    flying: usize,
    done: u32,
    sent: BTreeMap<u32, (Receipt, Timing)>,
    /// After how many microseconds the first answer began, and the first data.
    first: Option<[u64; 2]>,
    /// That of the object, from its list or the first answer that names one,
    /// if the step works with versions.
    version: String,
    /// Otherwise, what the first answer that names one says.
    seen: String,
    failure: Option<RequestError>,
    /// The target starts no upload, but its answer has no end yet.
    denied: bool,
    /// Somebody counts the object as failed, which does not have to wait for
    /// its other requests.
    told: bool,
    ending: Option<Ending>,
    /// The step knows that the object has nothing more to send.
    spent: bool,
}

impl Progress {
    fn new(object: Arc<Object>) -> Self {
        Self {
            began: None,
            upload: None,
            next: 0,
            again: Vec::new(),
            flying: 0,
            done: 0,
            sent: BTreeMap::new(),
            first: None,
            version: object.version.clone(),
            seen: String::new(),
            failure: None,
            denied: false,
            told: false,
            ending: None,
            spent: false,
            object,
        }
    }

    fn is_ready(&self, window: usize) -> bool {
        // Until the first part of a read is on its way, nobody else counts the
        // object as started.
        let open = self.began.is_some() && (self.upload.is_some() || !self.object.creates);
        let goes_on = open && self.ending.is_none() && self.failure.is_none();
        let unsent = !self.again.is_empty() || self.next < self.object.parts();
        goes_on && unsent && self.flying < window
    }
}

/// How many objects can have started, and how many parts of each can be under
/// way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Limits {
    pub objects: usize,
    pub window: usize,
}

impl Limits {
    /// As in v5, what the settings leave open follows from the first object,
    /// so that the lanes have enough to do and few objects are unfinished.
    fn new(objects: usize, window: usize, parts: u32, lanes: usize) -> Self {
        let parts = (parts as usize).max(1);
        let (objects, window) = match (objects, window) {
            (0, 0) => {
                let window = parts.min(lanes);
                (lanes.div_ceil(window), window)
            }
            (0, window) => (lanes.div_ceil(window.min(parts)), window.min(parts)),
            (objects, 0) => (objects, parts.min(lanes.div_ceil(objects))),
            limits => limits,
        };
        Self { objects, window }
    }
}

struct State {
    limits: Option<Limits>,
    started: BTreeMap<u64, Progress>,
    /// The started objects with a part that can go out.
    ready: BTreeSet<u64>,
    /// Objects without a place.
    waiting: VecDeque<Arc<Object>>,
    /// Operations that may start, if lanes do not find them themselves.
    tickets: VecDeque<u64>,
    /// Lanes that look at their next operation.
    fetching: usize,
    /// Lanes without anything to do.
    idle: usize,
    serial: u64,
    /// No further operation comes.
    dry: bool,
    /// The step stops.
    closed: bool,
}

/// What a lane does next.
#[derive(Debug)]
pub(super) enum Job {
    /// Look at the operation with this index, or else at the next one.
    Fetch(Option<u64>),
    /// Start this object.
    Start(u64, Arc<Object>),
    Part(Part),
}

/// One request for a part of a started object.
#[derive(Debug)]
pub(super) struct Part {
    pub serial: u64,
    pub object: Arc<Object>,
    pub number: u32,
    /// How often it has failed.
    pub failures: u32,
    pub upload: Option<Arc<str>>,
    pub version: String,
    /// It is the first request of the object.
    pub first: bool,
}

/// What becomes of an object that has no request any more, or that has failed.
#[derive(Debug)]
pub(super) struct End {
    pub serial: u64,
    pub object: Arc<Object>,
    pub began: Option<Instant>,
    /// The first answer about a part, as [Board::succeed] has it.
    pub first: [u64; 2],
    pub upload: Option<Arc<str>>,
    pub version: String,
    /// Its parts could go out.
    pub opened: bool,
    pub how: How,
    /// Other requests of a failed object have no answer yet. Whoever gets this
    /// only counts it, and the last answer leads to another one.
    pub early: bool,
    /// The step has counted it already.
    pub told: bool,
    /// The step has to learn that this object sends nothing more.
    pub unspent: bool,
}

impl End {
    /// What has failed, for a log.
    pub fn trouble(&self, reason: RequestError) -> String {
        let what = match self.opened {
            true => "multipart part",
            false => "multipart initiation",
        };
        format!("{what} failed: {reason}")
    }
}

#[derive(Debug)]
pub(super) enum How {
    /// The target has all of it.
    Whole(Sent),
    /// Its first request or a part has failed.
    Failed(RequestError),
    /// The step stops, and something is missing.
    Cut,
}

/// What a lane finds without taking it.
#[derive(Debug, PartialEq, Eq)]
enum Look {
    Something,
    Nothing,
    /// There will never be anything.
    Over,
}

impl State {
    /// How many more operations can wait for a place or start.
    fn room(&self, lanes: usize) -> usize {
        // Smaller objects behind them can still keep every lane busy.
        let most = self.limits.map_or(0, |limits| limits.objects) + lanes;
        let taken = self.started.len() + self.waiting.len() + self.fetching;
        most.saturating_sub(taken)
    }

    fn has_place(&self) -> bool {
        self.limits
            .is_some_and(|limits| self.started.len() < limits.objects)
    }

    fn mark(&mut self, serial: u64) {
        let window = self.limits.map_or(0, |limits| limits.window);
        if self.started[&serial].is_ready(window) {
            self.ready.insert(serial);
        } else {
            self.ready.remove(&serial);
        }
    }

    fn start(&mut self, object: Arc<Object>) -> Job {
        self.serial += 1;
        let mut progress = Progress::new(object.clone());
        // Nobody else touches it until its first request has an answer.
        progress.flying = 1;
        self.started.insert(self.serial, progress);
        Job::Start(self.serial, object)
    }

    fn part(&mut self, serial: u64) -> Part {
        let progress = self.started.get_mut(&serial).expect("a started object");
        let (number, failures) = progress.again.pop().unwrap_or_else(|| {
            progress.next += 1;
            (progress.next - 1, 0)
        });
        progress.flying += 1;
        let part = Part {
            serial,
            object: progress.object.clone(),
            number,
            failures,
            upload: progress.upload.clone(),
            version: progress.version.clone(),
            first: progress.began.is_none(),
        };
        self.mark(serial);
        part
    }

    /// Decide about an object that may have no request any more, or has failed.
    fn judge(&mut self, serial: u64) -> Option<End> {
        let closed = self.closed;
        let progress = self.started.get_mut(&serial)?;
        let early = progress.flying > 0;
        if progress.ending.is_some() || (early && (progress.failure.is_none() || progress.told)) {
            return None;
        }
        let object = progress.object.clone();
        let how = if let Some(reason) = progress.failure {
            How::Failed(reason)
        } else if progress.done == object.parts() {
            let parts = std::mem::take(&mut progress.sent).into_values().collect();
            How::Whole(Sent { parts })
        } else if closed {
            How::Cut
        } else {
            return None;
        };
        if !early {
            progress.ending = Some(Ending::Concludes);
        }
        let told = progress.told;
        progress.told |= early;
        let end = End {
            serial,
            object,
            began: progress.began,
            first: progress.first.unwrap_or_default(),
            upload: progress.upload.clone(),
            version: std::mem::take(&mut progress.version),
            opened: progress.next > 0,
            how,
            early,
            told,
            unspent: !std::mem::replace(&mut progress.spent, true),
        };
        self.ready.remove(&serial);
        Some(end)
    }

    fn look(&self, lanes: usize, fed: bool) -> Look {
        if self.closed {
            return Look::Over;
        }
        if !self.ready.is_empty() || (!self.waiting.is_empty() && self.has_place()) {
            return Look::Something;
        }
        let fetches = if fed {
            !self.tickets.is_empty()
        } else {
            !self.dry
        };
        if fetches && self.room(lanes) > 0 {
            return Look::Something;
        }
        let over = self.dry
            && self.fetching == 0
            && self.started.is_empty()
            && self.waiting.is_empty()
            && self.tickets.is_empty();
        if over { Look::Over } else { Look::Nothing }
    }

    /// Whether a lane could use another ticket.
    fn is_hungry(&self, lanes: usize) -> bool {
        self.idle.min(self.room(lanes)) > self.tickets.len()
    }
}

/// What nobody has started when the step stops.
#[derive(Default)]
pub(super) struct Left {
    /// As many operations have waited.
    pub waiting: usize,
    pub started: Vec<Open>,
}

/// An object that was started and that nobody has ended.
pub(super) struct Open {
    pub end: End,
    /// How far somebody got with that.
    pub ending: Option<Ending>,
    /// There is no upload for it.
    pub denied: bool,
}

pub(super) struct Board {
    state: Mutex<State>,
    /// Something came that a lane can do, or nothing more will.
    news: Notify,
    /// A lane can use another ticket.
    hungry: Notify,
    /// Of the settings, 0 if they leave it open.
    objects: usize,
    window: usize,
    lanes: usize,
    /// Somebody else finds the operations.
    fed: bool,
    /// The requests of a read name the version that the first answer had.
    versions: bool,
}

impl Board {
    pub fn new(objects: usize, window: usize, lanes: usize, fed: bool, versions: bool) -> Self {
        Self {
            state: Mutex::new(State {
                limits: None,
                started: BTreeMap::new(),
                ready: BTreeSet::new(),
                waiting: VecDeque::new(),
                tickets: VecDeque::new(),
                fetching: 0,
                idle: 0,
                serial: 0,
                dry: false,
                closed: false,
            }),
            news: Notify::new(),
            hungry: Notify::new(),
            objects,
            window,
            lanes,
            fed,
            versions,
        }
    }

    pub fn lanes(&self) -> usize {
        self.lanes
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Wait until there may be a job. `false` if none will ever come.
    pub async fn wait(&self) -> bool {
        loop {
            let mut news = pin!(self.news.notified());
            // Listen first, so that no notice is missed after the look.
            news.as_mut().enable();
            let _idle = {
                let mut state = self.state();
                match state.look(self.lanes, self.fed) {
                    Look::Something => return true,
                    Look::Over => return false,
                    Look::Nothing => {}
                }
                state.idle += 1;
                if state.is_hungry(self.lanes) {
                    self.hungry.notify_one();
                }
                Idle(self)
            };
            news.await;
        }
    }

    /// Another lane may have been faster.
    pub fn take(&self) -> Option<Job> {
        let mut state = self.state();
        if state.closed {
            return None;
        }
        if let Some(&serial) = state.ready.first() {
            return Some(Job::Part(state.part(serial)));
        }
        if state.has_place()
            && let Some(object) = state.waiting.pop_front()
        {
            return Some(state.start(object));
        }
        if state.room(self.lanes) == 0 {
            return None;
        }
        let ticket = match self.fed {
            true => Some(state.tickets.pop_front()?),
            false if state.dry => return None,
            false => None,
        };
        state.fetching += 1;
        Some(Job::Fetch(ticket))
    }

    /// The lane that fetched an operation found this object. None if it has to
    /// wait. The first one fixes the limits, which this returns then.
    pub fn add(&self, object: Object) -> (Option<Job>, Option<Limits>) {
        let mut state = self.state();
        state.fetching -= 1;
        let mut fixed = None;
        if state.limits.is_none() {
            fixed = Some(Limits::new(
                self.objects,
                self.window,
                object.parts(),
                self.lanes,
            ));
            state.limits = fixed;
            self.news.notify_waiters();
        }
        state.waiting.push_back(Arc::new(object));
        if state.closed || !state.has_place() {
            return (None, fixed);
        }
        let oldest = state.waiting.pop_front();
        (oldest.map(|object| state.start(object)), fixed)
    }

    /// It was something else, or nothing.
    pub fn pass(&self) {
        self.state().fetching -= 1;
        self.news.notify_waiters();
    }

    /// No further operation comes.
    pub fn end(&self) {
        self.state().dry = true;
        self.news.notify_waiters();
    }

    /// Wait until a lane could use another ticket.
    pub async fn wanted(&self) {
        loop {
            let hungry = self.hungry.notified();
            if self.state().is_hungry(self.lanes) {
                return;
            }
            hungry.await;
        }
    }

    pub fn offer(&self, ticket: u64) {
        self.state().tickets.push_back(ticket);
        self.news.notify_waiters();
    }

    /// The first request of an object goes out, for which the lane got ready
    /// `since` then.
    pub fn began(&self, serial: u64, since: Instant) {
        let mut state = self.state();
        let progress = state.started.get_mut(&serial).expect("a started object");
        progress.began = Some(since);
        state.mark(serial);
        if !state.ready.is_empty() {
            self.news.notify_waiters();
        }
    }

    /// The object never started, because the step stops.
    pub fn abandon(&self, serial: u64) {
        self.state().started.remove(&serial);
    }

    /// The parts of an object can go out now. The caller gets the first one,
    /// unless the step stops.
    pub fn open(&self, serial: u64, upload: Option<String>) -> Result<Part, Option<Box<End>>> {
        let mut state = self.state();
        let progress = state.started.get_mut(&serial).expect("a started object");
        progress.flying -= 1;
        progress.upload = upload.map(Into::into);
        if state.closed {
            return Err(state.judge(serial).map(Box::new));
        }
        let part = state.part(serial);
        if !state.ready.is_empty() {
            self.news.notify_waiters();
        }
        Ok(part)
    }

    /// The target has told the ID of an upload, although nobody got the whole
    /// answer.
    pub fn name(&self, serial: u64, upload: &str) {
        if let Some(progress) = self.state().started.get_mut(&serial) {
            progress.upload = Some(upload.into());
        }
    }

    /// Likewise, that it does not start one. The request still has no end, so
    /// the object has not failed.
    pub fn deny(&self, serial: u64) {
        if let Some(progress) = self.state().started.get_mut(&serial) {
            progress.denied = true;
        }
    }

    /// The object could not be started. There may be an `upload` all the same.
    pub fn refuse(&self, serial: u64, reason: RequestError, upload: Option<String>) -> Option<End> {
        let mut state = self.state();
        let progress = state.started.get_mut(&serial)?;
        progress.flying -= 1;
        progress.failure = Some(reason);
        progress.upload = upload.map(Into::into);
        state.judge(serial)
    }

    /// The part is where it should be. Its answer began after the first one of
    /// `times`, and its data after the second. Of a read, `version` is what the
    /// answer was about, which has to be the same for all parts.
    pub fn succeed(
        &self,
        part: &Part,
        receipt: Receipt,
        timing: Timing,
        times: [u64; 2],
        version: &str,
    ) -> Option<End> {
        let mut state = self.state();
        let progress = state.started.get_mut(&part.serial)?;
        progress.flying -= 1;
        progress.done += 1;
        let since = progress.began.map_or(0, |at| at.elapsed().as_micros());
        let before = (since as u64).saturating_sub(timing.duration);
        let times = times.map(|time| before + time);
        let first = progress.first.get_or_insert(times);
        *first = [first[0].min(times[0]), first[1].min(times[1])];
        if part.object.creates {
            progress.sent.insert(part.number, (receipt, timing));
        }
        let known = match self.versions {
            true => &mut progress.version,
            false => &mut progress.seen,
        };
        if known.is_empty() {
            known.push_str(version);
        } else if !version.is_empty() && known != version {
            progress.failure.get_or_insert(DIFFER);
        }
        state.mark(part.serial);
        state.judge(part.serial)
    }

    /// The part has failed, and is sent again a few times. Also says whether
    /// it is.
    pub fn fail(&self, part: &Part, reason: RequestError) -> (bool, Option<End>) {
        let mut state = self.state();
        let closed = state.closed;
        let Some(progress) = state.started.get_mut(&part.serial) else {
            return (false, None);
        };
        progress.flying -= 1;
        let lasts = part.failures >= RETRIES;
        if lasts {
            progress.failure.get_or_insert(reason);
        } else {
            progress.again.push((part.number, part.failures + 1));
        }
        let again = !lasts && !closed && progress.failure.is_none();
        state.mark(part.serial);
        (again, state.judge(part.serial))
    }

    /// The step stopped before the part went out.
    pub fn withdraw(&self, part: &Part) -> Option<End> {
        let mut state = self.state();
        let progress = state.started.get_mut(&part.serial)?;
        progress.flying -= 1;
        progress.again.push((part.number, part.failures));
        state.mark(part.serial);
        state.judge(part.serial)
    }

    /// Whether the last part of the object has just gone out.
    pub fn is_spent(&self, serial: u64) -> bool {
        let mut state = self.state();
        let Some(progress) = state.started.get_mut(&serial) else {
            return false;
        };
        progress.next == progress.object.parts() && !std::mem::replace(&mut progress.spent, true)
    }

    /// The step has counted the object, whose upload gets dropped now. Its
    /// place stays taken until that is over.
    pub fn drops(&self, serial: u64, stops: bool, why: &str) {
        if let Some(progress) = self.state().started.get_mut(&serial) {
            let why = why.to_owned();
            progress.ending = Some(Ending::Drops { stops, why });
        }
    }

    /// The object has ended, and its place is free.
    pub fn leave(&self, serial: u64) {
        self.state().started.remove(&serial);
        self.news.notify_waiters();
    }

    /// The step stops, and nothing new may start.
    pub fn close(&self) {
        self.state().closed = true;
        self.news.notify_waiters();
    }

    /// An object that has no request any more, and that nobody ends.
    pub fn sweep(&self) -> Option<End> {
        let mut state = self.state();
        let serials: Vec<_> = state.started.keys().copied().collect();
        serials.into_iter().find_map(|serial| state.judge(serial))
    }

    /// What is left once all lanes have ended.
    pub fn conclude(&self) -> Left {
        let mut state = self.state();
        let waiting = state.waiting.len() + state.tickets.len();
        state.waiting.clear();
        state.tickets.clear();
        let started = std::mem::take(&mut state.started);
        let ends = started.into_iter().map(|(serial, progress)| {
            let end = End {
                serial,
                object: progress.object,
                began: progress.began,
                first: progress.first.unwrap_or_default(),
                upload: progress.upload,
                version: progress.version,
                opened: progress.next > 0,
                how: progress.failure.map_or(How::Cut, How::Failed),
                early: false,
                told: progress.told,
                unspent: false,
            };
            Open {
                end,
                ending: progress.ending,
                denied: progress.denied,
            }
        });
        Left {
            waiting,
            started: ends.collect(),
        }
    }
}

/// A lane that waits. It may be dropped while it does.
struct Idle<'a>(&'a Board);

impl Drop for Idle<'_> {
    fn drop(&mut self) {
        self.0.state().idle -= 1;
    }
}

#[cfg(test)]
mod tests;
