//! Which objects each request of a delete step has. This follows from the
//! number of the request alone, so that no lane waits for another one, and the
//! evidence can say later what every request was about.
use spt_data::Items;
use std::ops::Range;

/// With one object per request, up to so many buckets take turns. As in v5,
/// more than that keep the order of the list.
pub(crate) const MAX_TURNS: usize = 1000;

/// Consecutive objects of a list that are in the same bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    pub bucket: String,
    pub rows: u64,
}

impl Run {
    /// All runs of an integrity manifest, and how many of its objects are
    /// versions.
    pub fn all(items: &Items, stop: &dyn Fn() -> bool) -> Result<(Vec<Self>, u64), String> {
        let mut runs: Vec<Self> = Vec::new();
        let (mut row, mut exact) = (0u64, 0);
        items.visit(0..items.len().unwrap_or_default(), |record| {
            if row.is_multiple_of(4096) && stop() {
                return Err("cancelled".into());
            }
            row += 1;
            exact += u64::from(!record.version.is_empty());
            match runs.last_mut() {
                Some(run) if run.bucket == record.bucket => run.rows += 1,
                _ => runs.push(Self {
                    bucket: record.bucket,
                    rows: 1,
                }),
            }
            Ok(())
        })?;
        Ok((runs, exact))
    }

    /// Those of worker `index`, if `n` workers take the rows in turn.
    pub fn share(runs: &[Self], index: u64, n: u64) -> Vec<Self> {
        let below = |row: u64| (row + n - 1 - index) / n;
        let mut end = 0;
        let shares = runs.iter().filter_map(|run| {
            let start = end;
            end += run.rows;
            let rows = below(end) - below(start);
            (rows > 0).then(|| Self {
                bucket: run.bucket.clone(),
                rows,
            })
        });
        shares.collect()
    }
}

pub(crate) struct Batches {
    /// The most objects of a request.
    size: u64,
    rows: u64,
    count: u64,
    order: Order,
}

enum Order {
    /// The first row and the first request of each run.
    Runs(Vec<(u64, u64)>),
    Turns(Vec<Turns>),
}

/// Requests for one object of each bucket in turn, until a bucket ends.
struct Turns {
    /// The first request.
    start: u64,
    /// How many objects each of these buckets has had before.
    round: u64,
    /// The run and the first row of each bucket that is left.
    buckets: Vec<(usize, u64)>,
}

impl Batches {
    pub fn new(size: u64, runs: &[Run]) -> Self {
        let rows = runs.iter().map(|run| run.rows).sum();
        let (count, order) = if size == 1 && (2..=MAX_TURNS).contains(&runs.len()) {
            (rows, Order::Turns(turns(runs)))
        } else {
            let (mut row, mut count) = (0, 0);
            let starts = runs.iter().map(|run| {
                let start = (row, count);
                row += run.rows;
                count += run.rows.div_ceil(size);
                start
            });
            let starts = starts.collect();
            (count, Order::Runs(starts))
        };
        Self {
            size,
            rows,
            count,
            order,
        }
    }

    /// How many requests all objects need.
    pub fn len(&self) -> u64 {
        self.count
    }

    /// The rows of request `index`, and their run.
    pub fn get(&self, index: u64) -> Option<(Range<u64>, usize)> {
        if index >= self.count {
            return None;
        }
        Some(match &self.order {
            Order::Runs(starts) => {
                let run = starts.partition_point(|(_, first)| *first <= index) - 1;
                let (row, first) = starts[run];
                let end = starts.get(run + 1).map_or(self.rows, |(row, _)| *row);
                let start = row + (index - first) * self.size;
                (start..end.min(start + self.size), run)
            }
            Order::Turns(turns) => {
                let at = turns.partition_point(|turns| turns.start <= index) - 1;
                let Turns {
                    start,
                    round,
                    buckets,
                } = &turns[at];
                let (turn, n) = (index - start, buckets.len() as u64);
                let (run, first) = buckets[(turn % n) as usize];
                let row = first + round + turn / n;
                (row..row + 1, run)
            }
        })
    }
}

fn turns(runs: &[Run]) -> Vec<Turns> {
    let mut row = 0;
    let starts = runs.iter().enumerate().map(|(i, run)| {
        let start = (i, row);
        row += run.rows;
        start
    });
    let mut left: Vec<_> = starts.collect();
    let (mut start, mut round) = (0, 0);
    let mut turns = Vec::new();
    while let Some(next) = left.iter().map(|(run, _)| runs[*run].rows).min() {
        let buckets = left.clone();
        left.retain(|(run, _)| runs[*run].rows > next);
        let requests = (next - round) * buckets.len() as u64;
        turns.push(Turns {
            start,
            round,
            buckets,
        });
        start += requests;
        round = next;
    }
    turns
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runs(rows: &[u64]) -> Vec<Run> {
        let runs = rows.iter().enumerate().map(|(i, &rows)| Run {
            bucket: format!("b{i:04}"),
            rows,
        });
        runs.collect()
    }

    fn all(size: u64, rows: &[u64]) -> Vec<(Range<u64>, usize)> {
        let batches = Batches::new(size, &runs(rows));
        assert_eq!(batches.get(batches.len()), None);
        (0..batches.len())
            .map(|i| batches.get(i).unwrap())
            .collect()
    }

    #[test]
    fn a_request_has_objects_of_one_bucket() {
        assert_eq!(all(3, &[7]), [(0..3, 0), (3..6, 0), (6..7, 0)]);
        assert_eq!(
            all(3, &[1, 3, 4]),
            [(0..1, 0), (1..4, 1), (4..7, 2), (7..8, 2)]
        );
        assert_eq!(all(1, &[2]), [(0..1, 0), (1..2, 0)]);
        assert_eq!(all(1000, &[2]), [(0..2, 0)]);
        assert_eq!(all(5, &[]), []);
    }

    #[test]
    fn buckets_take_turns_with_single_objects() {
        // As a queue of buckets gives it, each with its next object.
        for rows in [
            &[2, 3][..],
            &[4, 1, 4, 2],
            &[1, 1, 1],
            &[5, 5, 1, 9, 1, 2],
            &[1; MAX_TURNS],
        ] {
            let mut first = 0;
            let mut queue: std::collections::VecDeque<_> = rows
                .iter()
                .enumerate()
                .map(|(i, n)| {
                    first += n;
                    (i, first - n, first)
                })
                .collect();
            let mut expected = Vec::new();
            while let Some((run, row, end)) = queue.pop_front() {
                expected.push((row..row + 1, run));
                if row + 1 < end {
                    queue.push_back((run, row + 1, end));
                }
            }
            assert_eq!(all(1, rows), expected);
        }
        let many = all(1, &[2; MAX_TURNS + 1]);
        assert_eq!(many[..3], [(0..1, 0), (1..2, 0), (2..3, 1)]);
    }

    #[test]
    fn a_worker_has_every_nth_row() {
        let rows = [3, 1, 8, 2];
        let runs = runs(&rows);
        let buckets: Vec<_> = (rows.iter().zip(&runs))
            .flat_map(|(&n, run)| std::iter::repeat_n(&run.bucket, n as usize))
            .collect();
        for n in 1..=16 {
            for index in 0..n {
                let mut expected: Vec<Run> = Vec::new();
                for bucket in buckets.iter().skip(index).step_by(n) {
                    match expected.last_mut() {
                        Some(run) if run.bucket == **bucket => run.rows += 1,
                        _ => expected.push(Run {
                            bucket: (*bucket).clone(),
                            rows: 1,
                        }),
                    }
                }
                assert_eq!(Run::share(&runs, index as u64, n as u64), expected);
            }
        }
    }
}
