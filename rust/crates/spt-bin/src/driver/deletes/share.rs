//! What each engine does of a delete step. The controller adds it up, and
//! makes one evidence of it.
use super::{
    Bucket, MAX_BUCKETS, Selection, Tally, batches::Run, presence::Marks, settings::Settings, slot,
};
use spt_cluster::{fleet::SILENCE, session::DETAILS_LIMIT};
use std::{
    collections::{BTreeMap, VecDeque},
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
/// How many of them an engine repeats, so that none is missing however late its
/// controller asks.
pub(super) const KEPT: usize = (SILENCE.as_millis() / PACE.as_millis()) as usize + 4;
/// How many its controller keeps and looks at. Engines can start and answer
/// that late.
const HEARD: usize = 600;

/// The objects of an engine whose end was known at one moment. Only numbers of
/// the same time make a percentage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Moment {
    /// The time from the start, in units of [PACE]. Zero is the start.
    pub number: u64,
    pub accepted: u64,
    pub refused: u64,
}

/// How many moments there were in this time.
fn moments_in(time: Duration) -> u64 {
    (time.as_nanos() / PACE.as_nanos()) as u64
}

/// What one thread of an engine has done at the last moments.
#[derive(Default)]
pub(super) struct History {
    last: VecDeque<Moment>,
    /// Whether there were others before them.
    forgot: bool,
}

impl History {
    /// Some time after the start, the thread has done as much as `tally` says,
    /// and had done what this knows until then.
    pub fn add(&mut self, elapsed: Duration, tally: &Tally) {
        let moment = Moment {
            number: moments_in(elapsed) + 1,
            accepted: tally.accepted,
            refused: tally.refused,
        };
        match self.last.back_mut() {
            Some(last) if last.number >= moment.number => *last = moment,
            _ => {
                // One more tells what it had done before the others.
                if self.last.len() > KEPT {
                    self.last.pop_front();
                    self.forgot = true;
                }
                self.last.push_back(moment);
            }
        }
    }

    /// The last moments until now. So much is over by then, as far as the
    /// threads that this asks next have done it.
    pub fn until(elapsed: Duration) -> Vec<Moment> {
        let last = moments_in(elapsed);
        let first = (last + 1).saturating_sub(KEPT as u64).max(1);
        let moment = |number| Moment {
            number,
            ..Moment::default()
        };
        (first..=last).map(moment).collect()
    }

    /// Add what this thread had done to `all` moments. Those that it does not
    /// know any more are of no use. It can have gone on since somebody asked.
    pub fn sum(&self, all: &mut Vec<Moment>) {
        if let Some(first) = self.last.front().filter(|_| self.forgot) {
            all.retain(|moment| moment.number >= first.number);
        }
        let mut own = self.last.iter().peekable();
        let mut last = Moment::default();
        for moment in all {
            while let Some(next) = own.next_if(|next| next.number <= moment.number) {
                last = *next;
            }
            moment.accepted += last.accepted;
            moment.refused += last.refused;
        }
    }
}

/// What an engine has done so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Done {
    pub tally: Tally,
    /// The last ones, without a gap.
    pub moments: Vec<Moment>,
    /// Requests that failed on their route.
    pub attempts: u64,
    /// What its [clock](spt_cluster::session::clock) showed when it said this.
    pub said: Duration,
    pub times: Times,
    /// In the order of the list of the objects.
    pub buckets: Vec<Bucket>,
}

/// What a controller has heard from an engine.
#[derive(Default)]
pub(crate) struct Heard {
    last: Done,
    moments: BTreeMap<u64, Moment>,
    /// When the engine said the last, by the clock of this process.
    said: Option<Instant>,
    /// It did not say what it had done at some moments. Too much could have
    /// failed then.
    pub gap: bool,
}

impl Heard {
    /// The same can come again and again. The clock of the engine was at
    /// `zero` then.
    pub fn hear(&mut self, done: Done, zero: Instant) {
        let first = done.moments.first();
        self.gap |= first.is_some_and(|first| first.number > self.last() + 1);
        self.moments
            .extend(done.moments.iter().map(|moment| (moment.number, *moment)));
        while self.moments.len() > HEARD {
            self.moments.pop_first();
        }
        self.said = zero.checked_add(done.said);
        self.last = done;
    }

    fn start(&self) -> Option<Instant> {
        self.said?.checked_sub(self.last.times.elapsed?)
    }

    /// How many moments after `first` the engine had certainly done nothing.
    fn late(&self, first: Instant) -> u64 {
        let since = |time: Instant| time.saturating_duration_since(first);
        match self.start() {
            Some(start) => moments_in(since(start) + PACE / 2),
            None => self.said.map_or(0, |said| moments_in(since(said))),
        }
    }

    /// The last moment after its start that the engine has told.
    fn last(&self) -> u64 {
        let last = self.moments.last_key_value();
        last.map_or(0, |(number, _)| *number)
    }

    fn is_over(&self) -> bool {
        let times = &self.last.times;
        times.scheduled.is_some() && times.drain.is_some()
    }

    /// What the engine had done at a moment after its start. Nothing changes
    /// after the last request.
    fn at(&self, number: u64) -> Option<Tally> {
        if let Some(moment) = self.moments.get(&number) {
            return Some(Tally {
                accepted: moment.accepted,
                refused: moment.refused,
                ..Tally::default()
            });
        }
        (self.is_over() && number > self.last()).then_some(self.last.tally)
    }

    /// What `all` engines had done together at each of the last moments for
    /// which that is known. An engine can start later than another one. The
    /// time is since the start of the first one.
    pub fn together(all: &[&Self]) -> Vec<(Duration, Tally)> {
        let Some(first) = all.iter().filter_map(|engine| engine.start()).min() else {
            return Vec::new();
        };
        let all: Vec<_> = all.iter().map(|e| (*e, e.late(first))).collect();
        // By the next moment, an engine that is over has done everything.
        let last = all.iter().map(|(engine, late)| {
            let next = u64::from(engine.is_over());
            late.saturating_add(engine.last()).saturating_add(next)
        });
        let last = last.max().unwrap_or_default();
        let sum = |number: u64| {
            let tallies = all.iter().map(|(engine, late)| {
                if number <= *late {
                    Some(Tally::default())
                } else {
                    engine.at(number - late)
                }
            });
            let tallies: Option<Vec<_>> = tallies.collect();
            let time = PACE.checked_mul(u32::try_from(number).ok()?)?;
            Some((time, Tally::sum(tallies?)?))
        };
        let numbers = last.saturating_sub(HEARD as u64)..last;
        numbers.filter_map(|number| sum(number + 1)).collect()
    }
}

impl Done {
    /// The size of one.
    const MOMENT: usize = Self::size(0, 1) - Self::size(0, 0);

    const fn size(buckets: usize, moments: usize) -> usize {
        8 * (16 + 3 * (buckets + moments))
    }

    pub fn encode(&self) -> Vec<u8> {
        let numbers = (self.tally.cells().into_iter())
            .chain([self.attempts, self.said.as_micros() as u64])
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
            said: Duration::from_micros(next()),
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
            said: Duration::from_millis(2500),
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

    #[test]
    fn a_thread_knows_what_it_had_done_at_each_moment() {
        let ms = Duration::from_millis;
        let tally = |accepted, refused| Tally {
            accepted,
            refused,
            ..Tally::default()
        };
        let mut history = History::default();
        let told = |history: &History, now| {
            let mut all = History::until(now);
            history.sum(&mut all);
            all
        };
        assert_eq!(told(&history, ms(99)), []);
        history.add(ms(20), &tally(1, 0));
        history.add(ms(99), &tally(1, 1));
        // This is already after the first moment.
        history.add(ms(100), &tally(2, 1));
        history.add(ms(350), &tally(3, 5));
        let expected = [
            moment(1, 1, 1),
            moment(2, 2, 1),
            moment(3, 2, 1),
            moment(4, 3, 5),
        ];
        assert_eq!(told(&history, ms(99)), []);
        assert_eq!(told(&history, ms(100)), expected[..1]);
        assert_eq!(told(&history, ms(450)), expected);
        // Another thread has done something too.
        let mut other = History::default();
        other.add(ms(210), &tally(10, 0));
        let mut all = told(&history, ms(450));
        other.sum(&mut all);
        assert_eq!(all[1..3], [moment(2, 2, 1), moment(3, 12, 1)]);
        // Both keep what they need for the last moments, however long it takes.
        let kept = KEPT as u64;
        for n in 1..=2 * kept {
            history.add(PACE * (10 + n) as u32, &tally(3 + n, 5));
        }
        let all = told(&history, PACE * (10 + 2 * kept) as u32);
        assert_eq!(all.len(), KEPT);
        assert_eq!(all[0], moment(11 + kept, 3 + kept, 5));
        assert_eq!(all[KEPT - 1], moment(10 + 2 * kept, 2 + 2 * kept, 5));
        assert_eq!(history.last.len(), KEPT + 1);
        let all = told(&other, PACE * 2000);
        assert_eq!((all[0].number, all[0].accepted), (2001 - kept, 10));
        // It has gone on after the question, and nothing is zero for that.
        let mut all = told(&other, PACE * (10 + 2 * kept) as u32);
        history.add(PACE * (11 + 2 * kept) as u32, &tally(100, 5));
        history.add(PACE * (12 + 2 * kept) as u32, &tally(100, 5));
        history.sum(&mut all);
        assert_eq!(all.len(), KEPT - 2);
        assert_eq!(all[0], moment(13 + kept, 15 + kept, 5));
    }

    /// Each has so many `every` time, until the `last` one. It can be over soon
    /// after that.
    fn engine(last: u64, every: [u64; 2], over: bool) -> Done {
        let [accepted, refused] = every;
        let time = PACE * last as u32 + PACE / 2;
        let mut moments = History::until(time);
        for moment in &mut moments {
            moment.accepted = moment.number * accepted;
            moment.refused = moment.number * refused;
        }
        Done {
            tally: Tally {
                accepted: (last + 1) * accepted,
                refused: (last + 1) * refused,
                ..Tally::default()
            },
            moments,
            said: time,
            times: Times {
                elapsed: Some(time),
                scheduled: over.then_some(time),
                drain: over.then_some(Duration::ZERO),
                ..Times::default()
            },
            ..Done::default()
        }
    }

    /// What it says if it has started at `start`, which its clock calls zero.
    fn heard(start: Instant, all: &[Done]) -> Heard {
        let mut heard = Heard::default();
        for done in all {
            heard.hear(done.clone(), start);
            // This changes nothing.
            heard.hear(done.clone(), start);
        }
        heard
    }

    #[test]
    fn a_controller_notices_that_it_does_not_know_a_moment() {
        let start = Instant::now() + Duration::from_secs(60);
        let (kept, one) = (KEPT as u64, |last| engine(last, [1, 1], false));
        assert!(!heard(start, &[]).gap);
        assert!(!heard(start, &[one(0), one(kept), one(2 * kept)]).gap);
        assert!(heard(start, &[one(kept + 1)]).gap);
        assert!(heard(start, &[one(5), one(kept + 6), one(kept + 7)]).gap);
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
        let together = |one: &[Done], two: &[Done]| sums(&[&heard(start, one), &heard(start, two)]);
        // One has said more already, and the sum is still even.
        let found = together(&[engine(5, [0, 10], false)], &[engine(3, [10, 0], false)]);
        assert_eq!(found, [(100, 10, 10), (200, 20, 20), (300, 30, 30)]);
        // One that is over stays as it is.
        let [ahead, over] = [engine(LAST, [0, 1], false), engine(LAST - 2, [1, 0], true)];
        let ahead = [ahead];
        let found = together(&ahead, &[over]);
        assert_eq!((found[0], found.len()), ((500, 5, 5), KEPT));
        let last = (u128::from(LAST) * 100, LAST - 1, LAST);
        assert_eq!(found.last(), Some(&last));
        // Nobody can say how they compare.
        assert!(together(&ahead, &[engine(2, [1, 0], false)]).is_empty());
        assert!(together(&ahead, &[Done::default()]).is_empty());
        assert!(together(&ahead, &[]).is_empty() && together(&[], &[]).is_empty());
        // Unless one has said before what it did then.
        let ahead = [
            engine(KEPT as u64, [0, 1], false),
            engine(LAST, [0, 1], false),
        ];
        let found = together(&ahead, &[engine(2, [1, 0], false)]);
        assert_eq!(found, [(100, 1, 1), (200, 2, 2)]);
        let long: Vec<_> = (1..40).map(|i| engine(30 * i, [0, 1], false)).collect();
        assert_eq!(heard(start, &long).moments.len(), HEARD);
        // Both were over before the first moment.
        let found = together(&[engine(0, [0, 1], true)], &[engine(0, [2, 0], true)]);
        assert_eq!(found, [(100, 2, 1)]);
    }

    #[test]
    fn an_engine_that_starts_later_is_compared_at_the_same_time() {
        let start = Instant::now() + Duration::from_secs(60);
        let first = heard(start, &[engine(6, [9, 1], false)]);
        // It had done nothing in the first 410 ms.
        let late = Duration::from_millis(410);
        let second = heard(start + late, &[engine(3, [0, 10], false)]);
        let expected = [
            (100, 9, 1),
            (200, 18, 2),
            (300, 27, 3),
            (400, 36, 4),
            (500, 45, 15),
            (600, 54, 26),
        ];
        assert_eq!(sums(&[&first, &second]), expected);
        assert_eq!(sums(&[&second, &first]), expected);
        // The clock of an engine started long before its work.
        let mut done = engine(3, [0, 10], false);
        done.said += Duration::from_secs(50);
        let second = heard(start + late - Duration::from_secs(50), &[done]);
        assert_eq!(sums(&[&first, &second]), expected);
        // One that waits has done nothing until now.
        let waits = Done {
            said: late,
            ..Done::default()
        };
        assert_eq!(sums(&[&first, &heard(start, &[waits])]), expected[..4]);
        // Nothing happens for a while between the work of two engines, and that
        // is known too.
        let first = heard(start, &[engine(1, [0, 1], true)]);
        let second = heard(start + 10 * late, &[engine(1, [1, 0], false)]);
        let found = sums(&[&first, &second]);
        assert_eq!(
            (found.len(), found[0], found[1]),
            (42, (100, 0, 1), (200, 0, 2))
        );
        assert_eq!(found[40..], [(4100, 0, 2), (4200, 1, 2)]);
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
