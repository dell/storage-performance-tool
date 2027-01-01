//! What each engine does of a delete step. The controller adds it up, and
//! makes one evidence of it.
use super::{
    Bucket, MAX_BUCKETS, Selection, Tally, batches::Run, presence::Marks, settings::Settings, slot,
};
use spt_cluster::{
    fleet::{Report, SILENCE},
    session::DETAILS_LIMIT,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Write},
    time::{Duration, Instant},
};

/// How long everything took until now.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Times {
    /// Since requests could start.
    pub elapsed: Option<Duration>,
    /// How long they could start, if that is over, and how long the rest took.
    pub scheduled: Option<Duration>,
    pub drain: Option<Duration>,
    /// The looks at all objects before and after that.
    pub looked: [Option<Duration>; 2],
}

impl Times {
    /// The engines do each thing at the same time. A look is over once all of
    /// them have ended theirs.
    pub fn longest(all: impl IntoIterator<Item = Self>) -> Self {
        let all = all.into_iter().reduce(|a, b| Self {
            elapsed: a.elapsed.max(b.elapsed),
            scheduled: a.scheduled.max(b.scheduled),
            drain: a.drain.max(b.drain),
            looked: [0, 1].map(|i| a.looked[i].zip(b.looked[i]).map(|(a, b)| a.max(b))),
        });
        all.unwrap_or_default()
    }

    fn cells(&self) -> [u64; 5] {
        let [before, after] = self.looked;
        [self.elapsed, self.scheduled, self.drain, before, after]
            .map(|time| time.map_or(u64::MAX, |time| time.as_micros() as u64))
    }

    fn of(cells: [u64; 5]) -> Self {
        let time = |n| (n != u64::MAX).then(|| Duration::from_micros(n));
        let [elapsed, scheduled, drain, before, after] = cells.map(time);
        Self {
            elapsed,
            scheduled,
            drain,
            looked: [before, after],
        }
    }
}

/// The time between two [Moment]s. v5 looks at the numbers as often.
pub(crate) const PACE: Duration = Duration::from_millis(100);
/// How many of them an engine repeats, so that none is missing however late an
/// answer is.
pub(super) const KEPT: usize = (SILENCE.as_millis() / PACE.as_millis()) as usize + 4;
/// How many its controller keeps. Engines can start and answer that late.
const HEARD: usize = 600;

/// The objects of an engine whose end was known at one moment. Only numbers of
/// the same time make a percentage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Moment {
    /// The time from the start, in units of [PACE]. Zero is no moment.
    pub number: u64,
    pub accepted: u64,
    pub refused: u64,
}

fn moment_at(number: u64) -> Option<Duration> {
    PACE.checked_mul(u32::try_from(number).ok()?)
}

/// What an engine has done so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Done {
    pub tally: Tally,
    /// The last ones, in any order.
    pub moments: Vec<Moment>,
    /// Requests that failed on their route.
    pub attempts: u64,
    pub times: Times,
    /// In the order of the list of the objects.
    pub buckets: Vec<Bucket>,
}

/// When an engine started, by the clock of its controller.
#[derive(Clone, Copy)]
struct Start {
    at: Instant,
    /// How long the answer took that tells it. The start can be half of it
    /// earlier or later.
    took: Duration,
    /// When that was.
    heard: Instant,
}

/// What a controller has heard from an engine.
#[derive(Default)]
pub(crate) struct Heard {
    last: Done,
    moments: BTreeMap<u64, Moment>,
    start: Option<Start>,
    /// How many answers have told the start.
    answers: u32,
    /// When the last one came.
    until: Option<Instant>,
}

impl Heard {
    /// `done` is from `report`, which can come again and again.
    pub fn hear(&mut self, done: Done, report: &Report) {
        if self.until.replace(report.heard) == Some(report.heard) {
            return;
        }
        self.time(done.times.elapsed, report);
        self.moments
            .extend(done.moments.iter().map(|moment| (moment.number, *moment)));
        while self.moments.len() > HEARD {
            self.moments.pop_first();
        }
        self.last = done;
    }

    /// The engine said after `report.asked` and before `report.heard` that it
    /// had started so long ago. The fastest answer tells that best.
    fn time(&mut self, elapsed: Option<Duration>, report: &Report) {
        /// Two clocks can differ by this part of the time in between.
        const DRIFT: u32 = 10_000;
        let took = report.heard.saturating_duration_since(report.asked);
        let Some(at) = elapsed.and_then(|e| (report.asked + took / 2).checked_sub(e)) else {
            return;
        };
        self.answers += 1;
        let worse = |start: Start| {
            let age = report.heard.saturating_duration_since(start.heard);
            took <= start.took + age / DRIFT
        };
        if self.start.is_none_or(worse) {
            let heard = report.heard;
            self.start = Some(Start { at, took, heard });
        }
    }

    /// Unless nobody can tell yet to which moment of another engine one of this
    /// engine belongs. An answer can be late, but hardly all of them.
    fn start(&self) -> Option<Instant> {
        const ENOUGH: u32 = 10;
        let start = self.start?;
        (start.took <= PACE || self.answers >= ENOUGH).then_some(start.at)
    }

    /// What the engine had done at this moment, if that is still known.
    fn at(&self, number: u64) -> Option<Tally> {
        if number == 0 {
            return Some(Tally::default());
        }
        if let Some(moment) = self.moments.get(&number) {
            return Some(Tally {
                accepted: moment.accepted,
                refused: moment.refused,
                ..Tally::default()
            });
        }
        // Nothing has changed after the last request. An earlier moment can be
        // missing because this engine was late.
        let times = &self.last.times;
        let end = times.scheduled? + times.drain?;
        (moment_at(number)? >= end).then_some(self.last.tally)
    }

    /// The moments that are known of `all` engines, with the sum of them. An
    /// engine can start later than another one, and has done nothing until
    /// then. The time is since the start of the first one.
    pub fn together(all: &[&Self]) -> Vec<(Duration, Tally)> {
        let starts: Option<Vec<_>> = all.iter().map(|engine| engine.start()).collect();
        let starts = starts.unwrap_or_default();
        let Some(first) = starts.iter().min() else {
            return Vec::new();
        };
        let late = starts.iter().map(|start| {
            let late = start.duration_since(*first) + PACE / 2;
            (late.as_nanos() / PACE.as_nanos()) as u64
        });
        let all: Vec<_> = all.iter().zip(late).collect();
        let numbers = (all.iter())
            .flat_map(|(engine, late)| engine.moments.keys().map(|n| n.saturating_add(*late)));
        let numbers: BTreeSet<_> = numbers.collect();
        let sum = |number: u64| {
            let tallies: Option<Vec<_>> = (all.iter())
                .map(|(engine, late)| engine.at(number.saturating_sub(*late)))
                .collect();
            Some((moment_at(number)?, Tally::sum(tallies?)?))
        };
        numbers.into_iter().filter_map(sum).collect()
    }
}

impl Done {
    /// The size of one.
    const MOMENT: usize = Self::size(0, 1) - Self::size(0, 0);

    const fn size(buckets: usize, moments: usize) -> usize {
        8 * (15 + 3 * (buckets + moments))
    }

    pub fn encode(&self) -> Vec<u8> {
        let numbers = (self.tally.cells().into_iter())
            .chain([self.attempts])
            .chain(self.times.cells())
            .chain(self.buckets.iter().flatten().copied())
            .chain((self.moments.iter()).flat_map(|m| [m.number, m.accepted, m.refused]));
        numbers.flat_map(u64::to_le_bytes).collect()
    }

    fn decode(bytes: &[u8], buckets: usize) -> Option<Self> {
        let rest = bytes.len().checked_sub(Self::size(buckets, 0))?;
        let moments = rest / Self::MOMENT;
        if !rest.is_multiple_of(Self::MOMENT) || moments > KEPT {
            return None;
        }
        let mut numbers = bytes.as_chunks().0.iter().copied().map(u64::from_le_bytes);
        let mut next = || numbers.next().unwrap_or_default();
        // The sum of one refuses numbers that are impossible.
        let tally = Tally::sum([Tally::of(std::array::from_fn(|_| next()))])?;
        Some(Self {
            tally,
            attempts: next(),
            times: Times::of(std::array::from_fn(|_| next())),
            buckets: (0..buckets)
                .map(|_| std::array::from_fn(|_| next()))
                .collect(),
            moments: (0..moments)
                .map(|_| Moment {
                    number: next(),
                    accepted: next(),
                    refused: next(),
                })
                .collect(),
        })
    }
}

// Longer details do not arrive.
const _: () = assert!(Done::size(MAX_BUCKETS + 1, KEPT) <= DETAILS_LIMIT);

/// The objects of one of several workers, who take those of a list in turn.
pub(crate) struct Share {
    pub selection: Selection,
    /// Where the metrics of all workers have each of its buckets.
    places: Vec<usize>,
}

impl Share {
    /// Of worker `index` of `n`. `exact` of its objects are versions.
    pub fn new(all: &Selection, index: u64, n: u64, exact: u64) -> Self {
        let (at, runs): (Vec<_>, Vec<_>) = Run::share(&all.runs, index, n).into_iter().unzip();
        let places = at.into_iter().take(MAX_BUCKETS + 1).map(slot).collect();
        let selection = Selection {
            rows: runs.iter().map(|run| run.rows).sum(),
            runs,
            exact,
        };
        Self { selection, places }
    }

    /// What the worker said last, if that can be.
    pub fn read(&self, bytes: &[u8]) -> Option<Done> {
        let done = Done::decode(bytes, self.places.len())?;
        let (tally, rows) = (&done.tally, self.selection.rows);
        let sound = tally.attempted() <= rows
            && tally.requests() <= tally.attempted()
            && tally.whole <= tally.requests()
            && done.buckets.iter().flatten().all(|n| *n <= rows)
            && (done.moments.iter())
                .all(|m| m.accepted <= tally.accepted && m.refused <= tally.refused);
        sound.then_some(done)
    }

    /// The same, with all the buckets of the step.
    pub fn place(&self, done: &Done, all: &Selection) -> Done {
        let mut buckets = vec![Bucket::default(); all.places()];
        for (bucket, &place) in done.buckets.iter().zip(&self.places) {
            (0..3).for_each(|i| buckets[place][i] += bucket[i]);
        }
        Done {
            buckets,
            ..done.clone()
        }
    }

    /// Read what [export] has written, which has no moments.
    pub fn import(&self, settings: &Settings, mut file: File) -> io::Result<(Done, Marks)> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let (head, rows) = (Done::size(self.places.len(), 0), self.selection.rows);
        if file.metadata()?.len() != head as u64 + rows {
            return Err(invalid());
        }
        let mut bytes = vec![0; head];
        file.read_exact(&mut bytes)?;
        let done = self.read(&bytes).ok_or_else(invalid)?;
        bytes.clear();
        file.read_to_end(&mut bytes)?;
        let looked = [settings.before, settings.after];
        let marks = Marks::seen(bytes, looked).ok_or_else(invalid)?;
        Ok((done, marks))
    }
}

/// Write down what the controller cannot know from a journal.
pub(crate) fn export(mut done: Done, marks: &Marks) -> io::Result<File> {
    let mut file = tempfile::tempfile()?;
    done.moments.clear();
    file.write_all(&done.encode())?;
    file.write_all(&marks.looks())?;
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::super::presence::{Fate, Phase, Presence};
    use super::*;
    use std::io::Seek;

    fn selection(rows: &[u64]) -> Selection {
        let runs = rows.iter().enumerate().map(|(i, &rows)| Run {
            bucket: format!("b{i:04}"),
            rows,
        });
        Selection {
            runs: runs.collect(),
            rows: rows.iter().sum(),
            exact: 0,
        }
    }

    fn moment(number: u64, accepted: u64, refused: u64) -> Moment {
        Moment {
            number,
            accepted,
            refused,
        }
    }

    fn done(buckets: Vec<Bucket>) -> Done {
        Done {
            tally: Tally::of([3, 2, 1, 1, 5, 4, 3, 2, 1]),
            attempts: 11,
            times: Times {
                elapsed: Some(Duration::from_millis(1500)),
                drain: Some(Duration::ZERO),
                looked: [None, Some(Duration::from_secs(3))],
                ..Times::default()
            },
            moments: Vec::new(),
            buckets,
        }
    }

    #[test]
    fn a_worker_counts_in_the_places_of_its_buckets() {
        // Every bucket but the first has one object, so nobody has them all.
        let all = selection(&[vec![3], vec![1; 150]].concat());
        let shares: Vec<_> = (0..2).map(|i| Share::new(&all, i, 2, i)).collect();
        assert_eq!(shares[0].selection.rows + shares[1].selection.rows, 153);
        assert_eq!(shares[1].selection.exact, 1);
        let mut sum = vec![0; MAX_BUCKETS + 1];
        for share in &shares {
            let buckets = share.selection.places();
            assert_eq!(buckets, 76);
            let mut one = done(vec![[1, 0, 0]; buckets]);
            one.moments = vec![moment(1, 4, 3); KEPT];
            assert_eq!(share.read(&one.encode()), Some(one.clone()));
            assert_eq!(share.read(&one.encode()[8..]), None);
            one.moments[1].refused = 4;
            assert_eq!(share.read(&one.encode()), None);
            one.moments = vec![moment(1, 4, 3); KEPT + 1];
            assert_eq!(share.read(&one.encode()), None);
            one.moments.clear();
            let placed = share.place(&one, &all);
            assert_eq!(placed.tally, one.tally);
            for (sum, bucket) in sum.iter_mut().zip(&placed.buckets) {
                *sum += bucket[0];
            }
        }
        // Both have objects of the first one, and the rest shares a place.
        let mut expected = vec![1; MAX_BUCKETS + 1];
        (expected[0], expected[MAX_BUCKETS]) = (2, 51);
        assert_eq!(sum, expected);
    }

    #[test]
    fn only_looks_that_the_step_asked_for_can_come_back() {
        let all = selection(&[10]);
        let share = Share::new(&all, 0, 1, 0);
        let marks = Marks::new(10);
        marks.settle(1, Fate::Accepted);
        marks.see(1, Phase::After, Presence::Absent);
        let mut one = done(vec![[4, 4, 0]]);
        one.moments = vec![moment(1, 4, 3)];
        let read = |before, after, file: &File| {
            let mut file = file.try_clone().unwrap();
            file.rewind().unwrap();
            let settings = Settings {
                before,
                after,
                ..Settings::simple()
            };
            share.import(&settings, file)
        };
        let file = export(one.clone(), &marks).unwrap();
        one.moments.clear();
        let (again, looks) = read(false, true, &file).unwrap();
        assert_eq!(again, one);
        // The journal has the rest.
        assert_eq!(looks.fate(1), Fate::Unattempted);
        assert_eq!(looks.presence(1, Phase::After), Presence::Absent);
        assert!(read(true, false, &file).is_err());
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        assert!(read(false, true, &file).is_err());
        for change in [
            |done: &mut Done| done.tally.full = u64::MAX / 2,
            |done: &mut Done| done.tally.accepted += 1,
            |done: &mut Done| done.tally.full += 4,
            |done: &mut Done| done.tally.whole = done.tally.requests() + 1,
            |done: &mut Done| done.buckets[0][1] = 11,
        ] {
            let mut impossible = one.clone();
            change(&mut impossible);
            assert!(read(false, true, &export(impossible, &marks).unwrap()).is_err());
        }
    }

    /// Each has so many `every` time, until the `last` one.
    fn engine(last: u64, every: [u64; 2], over: bool) -> Done {
        let [accepted, refused] = every;
        let numbers = (last + 1).saturating_sub(KEPT as u64).max(1)..=last;
        let now = last + 1;
        Done {
            tally: Tally {
                accepted: now * accepted,
                refused: now * refused,
                ..Tally::default()
            },
            moments: numbers
                .map(|n| moment(n, n * accepted, n * refused))
                .collect(),
            times: Times {
                elapsed: moment_at(now),
                scheduled: moment_at(now).filter(|_| over),
                drain: over.then_some(Duration::ZERO),
                ..Times::default()
            },
            ..Done::default()
        }
    }

    /// What it says if it has started at `start`, where each answer takes some
    /// milliseconds from the engine and to it.
    fn heard(start: Instant, all: &[(Done, [u64; 2])]) -> Heard {
        let mut heard = Heard::default();
        for (done, took) in all {
            let now = start + done.times.elapsed.unwrap_or_default();
            let [to, from] = took.map(Duration::from_millis);
            let report = Report {
                details: Default::default(),
                asked: now - to,
                heard: now + from,
            };
            heard.hear(done.clone(), &report);
            // This changes nothing.
            heard.hear(Done::default(), &report);
        }
        heard
    }

    fn sums(all: &[&Heard]) -> Vec<(u128, u64, u64)> {
        let all = Heard::together(all).into_iter();
        all.map(|(time, tally)| (time.as_millis(), tally.accepted, tally.refused))
            .collect()
    }

    #[test]
    fn engines_are_compared_at_the_same_moments() {
        const LAST: u64 = KEPT as u64 + 4;
        let start = Instant::now() + Duration::from_secs(60);
        let heard = |done: &[Done]| {
            let all: Vec<_> = done.iter().map(|done| (done.clone(), [1, 1])).collect();
            heard(start, &all)
        };
        let together = |all: [Done; 2]| {
            let [one, two] = all.map(|done| heard(&[done]));
            sums(&[&one, &two])
        };
        // One has said more already, and the sum is still even.
        let found = together([engine(5, [0, 10], false), engine(3, [10, 0], false)]);
        assert_eq!(found, [(100, 10, 10), (200, 20, 20), (300, 30, 30)]);
        // One that is over stays as it is.
        let [ahead, mut over] = [engine(LAST, [0, 1], false), engine(LAST - 2, [1, 0], true)];
        let found = together([ahead.clone(), over.clone()]);
        assert_eq!((found[0], found.len()), ((500, 5, 5), KEPT));
        let last = (u128::from(LAST) * 100, LAST - 1, LAST);
        assert_eq!(found.last(), Some(&last));
        // What it did before its end is not known for each moment.
        over.times.drain = Some(PACE);
        let found = together([ahead.clone(), over]);
        assert_eq!((found.len(), found.last()), (KEPT - 1, Some(&last)));
        // Nobody can say how they compare.
        assert!(together([ahead.clone(), engine(2, [1, 0], false)]).is_empty());
        assert!(together([ahead, Done::default()]).is_empty());
        // Unless one has said before what it did then.
        let ahead = heard(&[engine(90, [0, 1], false), engine(180, [0, 1], false)]);
        let late = heard(&[engine(2, [1, 0], false)]);
        assert_eq!(sums(&[&ahead, &late]), [(100, 1, 1), (200, 2, 2)]);
        let long: Vec<_> = (1..40).map(|i| engine(30 * i, [0, 1], false)).collect();
        assert_eq!(heard(&long).moments.len(), HEARD);
    }

    #[test]
    fn an_engine_that_starts_later_is_compared_at_the_same_time() {
        let start = Instant::now() + Duration::from_secs(60);
        let first = heard(start, &[(engine(6, [9, 1], false), [1, 1])]);
        // It had done nothing in the first 410 ms.
        let begun = start + Duration::from_millis(410);
        let second = |answers: &[(Done, [u64; 2])]| sums(&[&first, &heard(begun, answers)]);
        let expected = [
            (100, 9, 1),
            (200, 18, 2),
            (300, 27, 3),
            (400, 36, 4),
            (500, 45, 15),
            (600, 54, 26),
        ];
        let said = |last| engine(last, [0, 10], false);
        assert_eq!(second(&[(said(3), [1, 1])]), expected);
        // An answer that was late does not tell when that was. The next one
        // does, and a later one cannot change it.
        let late = (said(2), [5, 4000]);
        assert!(second(std::slice::from_ref(&late)).is_empty());
        let answers = [late, (said(45), [1, 1]), (said(50), [1, 2000])];
        assert_eq!(second(&answers), expected);
        // If all of them are late, the best one has to do.
        let answers: Vec<_> = (1..=10).map(|n| (said(n), [90 + n, 90 + n])).collect();
        assert!(second(&answers[1..]).is_empty());
        assert_eq!(second(&answers), expected);
        // After an hour, the clocks can differ by more than an answer takes.
        let hour = (said(36_000), [20, 20]);
        let all = heard(begun, &[(said(1), [1, 1]), hour]);
        assert_eq!(all.start.unwrap().took, Duration::from_millis(40));
    }

    #[test]
    fn a_look_is_over_once_every_engine_is_ready() {
        let times = |before: u64, after: Option<u64>| Times {
            drain: Some(Duration::from_secs(before)),
            looked: [Some(before), after].map(|time| time.map(Duration::from_secs)),
            ..Times::default()
        };
        let both = Times::longest([times(2, Some(5)), times(3, Some(4))]);
        assert_eq!(
            both,
            Times {
                drain: Some(Duration::from_secs(3)),
                ..times(3, Some(5))
            }
        );
        let one = Times::longest([times(2, Some(5)), times(1, None)]);
        assert_eq!(one.looked, times(2, None).looked);
        assert_eq!(Times::longest([]), Times::default());
    }
}
