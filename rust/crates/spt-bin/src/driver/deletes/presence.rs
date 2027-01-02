//! Look for every object of a delete step, before its first request or after
//! its last one. This is not part of the measured work.
use super::super::{Plan, control};
use spt_driver_s3::{Client, ClientConfig, RequestError};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::task::{JoinSet, LocalSet};

/// What became of an object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Unattempted,
    Accepted,
    Failed,
    Unresolved,
}

/// What a look at an object found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Presence {
    /// Nobody has looked.
    Unseen,
    Absent,
    Present,
    /// There was no clear answer.
    Unresolved,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Before,
    After,
}

/// All that is known about each object, in one byte.
pub(crate) struct Marks(Box<[AtomicU8]>);

impl Marks {
    /// The bits of a fate. Those of each phase follow.
    const FATE: u8 = 3;
    /// The object was there after the last request, and no later look has shown
    /// that it is gone.
    const KEPT: u8 = 1 << 6;

    pub fn new(rows: u64) -> Self {
        Self((0..rows).map(|_| AtomicU8::new(0)).collect())
    }

    /// What was found of each object, but not its fate.
    pub fn looks(&self) -> Vec<u8> {
        let marks = self.0.iter();
        marks.map(|mark| mark.load(Relaxed) & !Self::FATE).collect()
    }

    /// The same of an engine that only looked in these phases.
    pub fn seen(looks: Vec<u8>, phases: [bool; 2]) -> Option<Self> {
        let [before, after] = phases.map(|looked| if looked { 3 } else { 0 });
        let known = before << 2 | after << 4 | if phases[1] { Self::KEPT } else { 0 };
        (looks.iter())
            .all(|look| look & !known == 0)
            .then(|| Self(looks.into_iter().map(AtomicU8::new).collect()))
    }

    pub fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn get(&self, row: u64, shift: u32) -> u8 {
        self.0[row as usize].load(Relaxed) >> shift & 3
    }

    fn set(&self, row: u64, shift: u32, value: u8) {
        let mark = &self.0[row as usize];
        let others = mark.load(Relaxed) & !(3 << shift);
        mark.store(others | value << shift, Relaxed);
    }

    pub fn fate(&self, row: u64) -> Fate {
        match self.get(row, 0) {
            0 => Fate::Unattempted,
            1 => Fate::Accepted,
            2 => Fate::Failed,
            _ => Fate::Unresolved,
        }
    }

    /// `false` if the object has met its fate before.
    pub fn settle(&self, row: u64, fate: Fate) -> bool {
        let first = self.fate(row) == Fate::Unattempted;
        self.set(row, 0, fate as u8);
        first
    }

    pub fn presence(&self, row: u64, phase: Phase) -> Presence {
        match self.get(row, 2 + 2 * phase as u32) {
            0 => Presence::Unseen,
            1 => Presence::Absent,
            2 => Presence::Present,
            _ => Presence::Unresolved,
        }
    }

    pub(crate) fn see(&self, row: u64, phase: Phase, presence: Presence) {
        self.set(row, 2 + 2 * phase as u32, presence as u8);
        let mark = &self.0[row as usize];
        match presence {
            Presence::Present if phase == Phase::After => mark.fetch_or(Self::KEPT, Relaxed),
            Presence::Absent if phase == Phase::After => mark.fetch_and(!Self::KEPT, Relaxed),
            _ => return,
        };
    }

    /// How many objects the service has kept, although it said they are gone.
    /// An unclear answer later does not change that.
    pub fn kept(&self) -> u64 {
        let rows = (0..self.len()).filter(|row| self.fate(*row) == Fate::Accepted);
        rows.filter(|row| self.0[*row as usize].load(Relaxed) & Self::KEPT != 0)
            .count() as u64
    }

    /// How many objects had each fate, by what was found afterwards.
    pub fn outcomes(&self) -> [[u64; 4]; 4] {
        let mut counts = [[0; 4]; 4];
        for row in 0..self.len() {
            let found = self.presence(row, Phase::After);
            counts[self.fate(row) as usize][found as usize] += 1;
        }
        counts
    }

    /// How many objects a look found like this.
    pub fn found(&self, phase: Phase, presence: Presence) -> u64 {
        let rows = (0..self.len()).filter(|row| self.presence(*row, phase) == presence);
        rows.count() as u64
    }

    /// Whether another look can have a better answer. An object can take a
    /// while to disappear, but it does not appear again. One that nobody has
    /// deleted stays, and no verdict needs to know that.
    fn is_open(&self, row: u64, phase: Phase) -> bool {
        let deleted = self.fate(row) != Fate::Unattempted;
        match self.presence(row, phase) {
            Presence::Unresolved => phase == Phase::Before || deleted,
            Presence::Present => phase == Phase::After && deleted,
            _ => false,
        }
    }
}

/// The most requests at once.
const LANES: usize = 64;
/// The pause after the first look that repeats another one, which doubles.
const PAUSE: Duration = Duration::from_millis(10);
const MAX_PAUSE: Duration = Duration::from_secs(1);

struct Shared {
    plan: Arc<Plan>,
    phase: Phase,
    rows: u64,
    timeout: Duration,
    next: Cell<u64>,
    /// The last object without a clear answer, and the reason.
    cause: RefCell<Option<(u64, String)>>,
}

impl Shared {
    fn marks(&self) -> &Marks {
        &self
            .plan
            .deletes
            .as_ref()
            .expect("a step that deletes")
            .marks
    }

    async fn look(&self, client: &mut Client, row: u64) -> Result<(), String> {
        let record = self.plan.items.record(row)?;
        let mut path = String::with_capacity(128);
        record.path(&mut path);
        let answer = client.request_version::<false>("HEAD", &path, &record.version, &[]);
        let (presence, cause) = match tokio::time::timeout(self.timeout, answer).await {
            Ok(Ok(_)) => (Presence::Present, None),
            Ok(Err(RequestError::Http(404))) => (Presence::Absent, None),
            Ok(Err(RequestError::Transport)) => {
                (Presence::Unresolved, Some("connection failure".into()))
            }
            Ok(Err(reason)) => (Presence::Unresolved, Some(reason.to_string())),
            Err(_) => (Presence::Unresolved, Some("no answer in time".into())),
        };
        self.marks().see(row, self.phase, presence);
        if let Some(cause) = cause {
            self.cause.replace(Some((row, cause)));
        }
        Ok(())
    }

    /// Look at every object, or again at those that had no final answer.
    async fn pass(
        self: &Rc<Self>,
        config: &ClientConfig,
        clients: &mut Vec<Client>,
        until: Option<Instant>,
    ) -> Result<(), String> {
        self.next.set(0);
        let mut lanes = JoinSet::new();
        for mut client in clients.drain(..) {
            let (shared, config) = (self.clone(), config.clone());
            lanes.spawn_local(async move {
                while until.is_none_or(|end| Instant::now() < end) {
                    let row = shared.next.replace(shared.next.get() + 1);
                    if row >= shared.rows {
                        break;
                    }
                    if until.is_some() && !shared.marks().is_open(row, shared.phase) {
                        continue;
                    }
                    shared.look(&mut client, row).await?;
                    if shared.marks().presence(row, shared.phase) == Presence::Unresolved {
                        // Its connection can still be busy.
                        client = config.client();
                    }
                }
                Ok::<_, String>(client)
            });
        }
        while let Some(client) = lanes.join_next().await {
            clients.push(client.map_err(|_| "cannot look for an object")??);
        }
        Ok(())
    }

    fn is_open(&self) -> bool {
        (0..self.rows).any(|row| self.marks().is_open(row, self.phase))
    }
}

/// The pause after repetition `n`, which took `pass`, with `left` until the
/// end. The last one should still reach every object.
fn pause(n: u32, pass: Duration, left: Duration) -> Duration {
    let usual = (PAUSE * (1 << (n - 1).min(10))).min(MAX_PAUSE);
    let reserve = PAUSE.max(pass + pass / 4);
    left.min(usual.min(PAUSE.max(left.saturating_sub(reserve))))
}

/// Look at all objects once, and then until the configured time at those that
/// had no final answer yet. Returns what to warn about.
pub(crate) fn look(
    config: &ClientConfig,
    plan: &Arc<Plan>,
    phase: Phase,
    lanes: usize,
    cancel: &AtomicBool,
) -> Result<Option<String>, String> {
    let started = Instant::now();
    let deletes = plan.deletes.as_ref().expect("a step that deletes");
    let (marks, timeout) = (&deletes.marks, deletes.settings.timeout);
    let shared = Rc::new(Shared {
        plan: plan.clone(),
        phase,
        rows: marks.len(),
        timeout,
        next: Cell::new(0),
        cause: RefCell::new(None),
    });
    let work = async {
        let lanes = lanes.clamp(1, LANES);
        let mut clients: Vec<_> = (0..lanes).map(|_| config.client()).collect();
        shared.pass(config, &mut clients, None).await?;
        let deadline = started.checked_add(timeout);
        let mut repeated = 0;
        while let Some(end) = deadline.filter(|end| Instant::now() < *end)
            && shared.is_open()
        {
            let began = Instant::now();
            shared.pass(config, &mut clients, Some(end)).await?;
            repeated += 1;
            if shared.is_open() {
                let left = end.saturating_duration_since(Instant::now());
                tokio::time::sleep(pause(repeated, began.elapsed(), left)).await;
            }
        }
        Ok(repeated)
    };
    // The work has its own limits.
    const NEVER: Duration = Duration::from_secs(u32::MAX as u64);
    let work = async { LocalSet::new().run_until(work).await };
    let repeated = control(
        NEVER,
        "looking for the objects timed out",
        || cancel.load(Relaxed),
        work,
    )?;
    let took = started.elapsed();
    let _ = deletes.looked[phase as usize].set(took);
    let unresolved = marks.found(phase, Presence::Unresolved);
    let warning = (unresolved > 0).then(|| {
        let name = match phase {
            Phase::Before => "pre-validation",
            Phase::After => "post-verification",
        };
        // It may be known by now.
        let cause = shared.cause.take();
        let cause = cause.filter(|(row, _)| marks.presence(*row, phase) == Presence::Unresolved);
        format!(
            "Standalone DELETE {name} left {unresolved} selected identity/identities unresolved after {} pass(es) in {} ms; last cause: {}",
            repeated + 1,
            took.as_millis(),
            cause.map_or("not reported by the storage driver".into(), |(_, cause)| cause)
        )
    });
    Ok(warning)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_byte_has_all_that_is_known_about_an_object() {
        let marks = Marks::new(3);
        assert!(marks.settle(1, Fate::Failed) && !marks.settle(1, Fate::Accepted));
        marks.see(1, Phase::Before, Presence::Present);
        marks.see(1, Phase::After, Presence::Unresolved);
        assert!(marks.is_open(1, Phase::After) && !marks.is_open(1, Phase::Before));
        marks.see(1, Phase::After, Presence::Present);
        assert!(marks.is_open(1, Phase::After));
        marks.see(1, Phase::After, Presence::Unresolved);
        assert_eq!((marks.kept(), marks.looks()[1] >> 2), (1, 0b11110));
        assert!(Marks::seen(marks.looks(), [true, true]).is_some());
        assert!(Marks::seen(marks.looks(), [true, false]).is_none());
        marks.see(1, Phase::After, Presence::Absent);
        assert!(!marks.is_open(1, Phase::After) && marks.kept() == 0);
        assert_eq!(marks.fate(1), Fate::Accepted);
        assert_eq!(marks.presence(1, Phase::Before), Presence::Present);
        assert_eq!(marks.presence(0, Phase::After), Presence::Unseen);
        assert_eq!(marks.found(Phase::Before, Presence::Unseen), 2);
        assert_eq!(
            marks.outcomes(),
            [[2, 0, 0, 0], [0, 1, 0, 0], [0; 4], [0; 4]]
        );
    }

    #[test]
    fn repetitions_get_slower_and_keep_time_for_the_last_one() {
        let ms = Duration::from_millis;
        let pauses: Vec<_> = (1..=9).map(|n| pause(n, ms(1), ms(60_000))).collect();
        assert_eq!(pauses, [10, 20, 40, 80, 160, 320, 640, 1000, 1000].map(ms));
        assert_eq!(pause(u32::MAX, ms(1), ms(60_000)), ms(1000));
        // Each took 400 ms, so it starts 500 ms before the end.
        assert_eq!(pause(9, ms(400), ms(900)), ms(400));
        assert_eq!(pause(9, ms(400), ms(300)), ms(10));
        assert_eq!(pause(9, ms(400), ms(4)), ms(4));
    }
}
