//! What each engine does of a delete step. The controller adds it up, and
//! makes one evidence of it.
use super::{
    Bucket, MAX_BUCKETS, Selection, Tally, batches::Run, presence::Marks, settings::Settings, slot,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Write},
    time::Duration,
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
/// How many of them an engine repeats, in case its controller asks rarely.
pub(super) const KEPT: usize = 32;
/// How many its controller keeps. Engines can start and answer that late.
const HEARD: usize = 600;

/// The objects of an engine whose end was known at one moment. All engines
/// count at the same moments, and only such numbers make a percentage.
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
    pub moments: [Moment; KEPT],
    /// Requests that failed on their route.
    pub attempts: u64,
    pub times: Times,
    /// In the order of the list of the objects.
    pub buckets: Vec<Bucket>,
}

/// What a controller has heard from an engine.
#[derive(Default)]
pub(crate) struct Heard {
    last: Done,
    moments: BTreeMap<u64, Moment>,
}

impl Heard {
    pub fn hear(&mut self, done: Done) {
        let moments = done.moments.iter().filter(|moment| moment.number > 0);
        self.moments
            .extend(moments.map(|moment| (moment.number, *moment)));
        while self.moments.len() > HEARD {
            self.moments.pop_first();
        }
        self.last = done;
    }

    /// What the engine had done at this moment, if that is still known.
    fn at(&self, number: u64) -> Option<Tally> {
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

    /// The moments that are known of `all` engines, with the sum of them.
    pub fn together(all: &[&Self]) -> impl Iterator<Item = (Duration, Tally)> {
        let numbers = all.iter().flat_map(|engine| engine.moments.keys().copied());
        let numbers: BTreeSet<_> = numbers.collect();
        numbers.into_iter().filter_map(|number| {
            let tallies: Option<Vec<_>> = all.iter().map(|engine| engine.at(number)).collect();
            Some((moment_at(number)?, Tally::sum(tallies?)?))
        })
    }
}

impl Done {
    /// Without the buckets.
    const CELLS: usize = 15 + 3 * KEPT;

    fn size(buckets: usize) -> usize {
        8 * (Self::CELLS + 3 * buckets)
    }

    pub fn encode(&self) -> Vec<u8> {
        let numbers = (self.tally.cells().into_iter())
            .chain([self.attempts])
            .chain(self.times.cells())
            .chain((self.moments.iter()).flat_map(|m| [m.number, m.accepted, m.refused]))
            .chain(self.buckets.iter().flatten().copied());
        numbers.flat_map(u64::to_le_bytes).collect()
    }

    fn decode(bytes: &[u8], buckets: usize) -> Option<Self> {
        if bytes.len() != Self::size(buckets) {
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
            moments: std::array::from_fn(|_| Moment {
                number: next(),
                accepted: next(),
                refused: next(),
            }),
            buckets: (0..buckets)
                .map(|_| std::array::from_fn(|_| next()))
                .collect(),
        })
    }
}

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

    /// Read what [export] has written.
    pub fn import(&self, settings: &Settings, mut file: File) -> io::Result<(Done, Marks)> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let (head, rows) = (Done::size(self.places.len()), self.selection.rows);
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
pub(crate) fn export(done: &Done, marks: &Marks) -> io::Result<File> {
    let mut file = tempfile::tempfile()?;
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
            moments: std::array::from_fn(|i| Moment {
                number: i as u64,
                accepted: 4,
                refused: 3,
            }),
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
            let one = done(vec![[1, 0, 0]; buckets]);
            assert_eq!(share.read(&one.encode()), Some(one.clone()));
            assert_eq!(share.read(&one.encode()[8..]), None);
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
        let one = done(vec![[4, 4, 0]]);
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
        let file = export(&one, &marks).unwrap();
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
            |done: &mut Done| done.moments[1].refused = 4,
        ] {
            let mut impossible = one.clone();
            change(&mut impossible);
            assert!(read(false, true, &export(&impossible, &marks).unwrap()).is_err());
        }
    }

    #[test]
    fn engines_are_compared_at_the_same_moments() {
        // Each has so many every time.
        let engine = |last: u64, accepted, refused, over: bool| {
            let mut done = Done::default();
            for number in last.saturating_sub(KEPT as u64 - 1)..=last {
                done.moments[number as usize % KEPT] = Moment {
                    number,
                    accepted: number * accepted,
                    refused: number * refused,
                };
            }
            let now = last + 1;
            (done.tally.accepted, done.tally.refused) = (now * accepted, now * refused);
            done.times.scheduled = over.then(|| moment_at(now).unwrap());
            done.times.drain = over.then_some(Duration::ZERO);
            done
        };
        let sums = |all: &[&Heard]| -> Vec<_> {
            let all = Heard::together(all);
            all.map(|(time, tally)| (time.as_millis(), tally.accepted, tally.refused))
                .collect()
        };
        let heard = |done: &[Done]| {
            let mut heard = Heard::default();
            done.iter().for_each(|done| heard.hear(done.clone()));
            heard
        };
        let together = |all: &[Done; 2]| {
            let [one, two] = [&all[..1], &all[1..]].map(heard);
            sums(&[&one, &two])
        };
        // One has said more already, and the sum is still even.
        let all = [engine(5, 0, 10, false), engine(3, 10, 0, false)];
        assert_eq!(
            together(&all),
            [(100, 10, 10), (200, 20, 20), (300, 30, 30)]
        );
        // One that is over stays as it is.
        let all = [engine(36, 0, 1, false), engine(34, 1, 0, true)];
        let found = together(&all);
        assert_eq!(found[0], (500, 5, 5));
        assert_eq!(
            found[29..],
            [(3400, 34, 34), (3500, 35, 35), (3600, 35, 36)]
        );
        // What it did before its end is not known for each moment.
        let [one, mut late] = all;
        late.times.drain = Some(PACE);
        let found = together(&[one, late]);
        assert_eq!(found[29..], [(3400, 34, 34), (3600, 35, 36)]);
        // Nobody can say how they compare.
        assert!(together(&[engine(36, 0, 1, false), engine(2, 1, 0, false)]).is_empty());
        assert!(together(&[engine(36, 0, 1, false), Done::default()]).is_empty());
        // Unless one has said before what it did then.
        let ahead = heard(&[engine(30, 0, 1, false), engine(60, 0, 1, false)]);
        let late = heard(&[engine(2, 1, 0, false)]);
        assert_eq!(sums(&[&ahead, &late]), [(100, 1, 1), (200, 2, 2)]);
        let long: Vec<_> = (1..40).map(|i| engine(30 * i, 0, 1, false)).collect();
        assert_eq!(heard(&long).moments.len(), HEARD);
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
