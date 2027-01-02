//! Selection is indexed by global operation number. No mutable shuffle queue
//! or per-lane copies are needed, even for disk-backed inventories.
use serde_json::Value;

/// How a load chooses its objects, if not one after the other.
pub enum Order {
    Shuffled(Shuffle),
    Random(Random),
}

impl Order {
    /// The row for the operation with this `index`. One after the other, it
    /// would be `next`, of so many `rows`.
    #[inline(always)]
    pub fn row(&self, index: u64, next: u64, rows: Option<u64>) -> u64 {
        match self {
            Self::Shuffled(shuffle) => shuffle.row(next),
            Self::Random(random) => random.row(index, rows.unwrap_or(1)),
        }
    }
}

/// Any object for each operation, whatever the others have.
pub struct Random {
    seed: u64,
}

impl Random {
    pub const SETTING: &str = "load.op.randomItems";
    pub const NO_OBJECTS: &str =
        "load.op.randomItems needs an object for each worker. Add objects, or use fewer workers";

    pub fn is_asked(v: &Value) -> bool {
        v["load"]["op"]["randomItems"] == true
    }

    pub fn new() -> Self {
        Self {
            seed: fastrand::u64(..),
        }
    }

    /// SplitMix64 with the index as its counter, so that an operation has the
    /// same object whenever somebody asks.
    #[inline(always)]
    fn row(&self, index: u64, rows: u64) -> u64 {
        let n = (self.seed).wrapping_add(index.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let n = n ^ (n >> 31);
        ((u128::from(n) * u128::from(rows)) >> 64) as u64
    }
}

pub struct Shuffle {
    full: Vec<u32>,
    tail: Vec<u32>,
    tail_start: u64,
}

impl Shuffle {
    pub fn validate(batch: u64) -> Result<(), String> {
        if !(1..=1_000_000).contains(&batch) {
            return Err("load.op.shuffle requires load.batch.size from 1 to 1000000".into());
        }
        Ok(())
    }

    pub fn new(rows: u64, batch: u64) -> Result<Self, String> {
        Self::validate(batch)?;
        if rows == 0 {
            return Err("shuffle requires nonempty input".into());
        }
        let permutation = |len: u64| {
            let mut indices: Vec<_> = (0..len as u32).collect();
            fastrand::shuffle(&mut indices);
            indices
        };
        let width = rows.min(batch);
        let remainder = rows % width;
        Ok(Self {
            full: permutation(width),
            tail: permutation(remainder),
            tail_start: rows - remainder,
        })
    }

    pub fn row(&self, index: u64) -> u64 {
        if index >= self.tail_start {
            let row = self.tail.get((index - self.tail_start) as usize);
            return row.map_or(index, |row| self.tail_start + u64::from(*row));
        }
        let offset = index % self.full.len() as u64;
        index - offset + self.full[offset as usize] as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_batch_membership_and_every_identity() {
        for (count, batch) in [
            (1, 1),
            (7, 3),
            (9, 3),
            (31, 512000),
            (17, 1),
            (100_003, 129),
        ] {
            let order = Shuffle::new(count, batch).unwrap();
            let mut seen = vec![false; count as usize];
            for i in 0..count {
                let j = order.row(i);
                assert_eq!(i / batch, j / batch);
                assert!(!std::mem::replace(&mut seen[j as usize], true));
            }
            assert!(seen.into_iter().all(|x| x));
        }
        // Nobody knows how many new objects there will be.
        let order = Shuffle::new(u64::MAX, 7).unwrap();
        let mut rows: Vec<_> = (700..707).map(|i| order.row(i)).collect();
        rows.sort_unstable();
        assert_eq!(rows, (700..707).collect::<Vec<_>>());
        assert!(Shuffle::new(0, 1).is_err());
        assert!(Shuffle::new(1, 0).is_err());
        assert!(Shuffle::new(1, 1_000_001).is_err());
    }

    #[test]
    fn each_operation_has_any_object() {
        let rows = 7;
        let random = Random { seed: 1 };
        let chosen: Vec<_> = (0..70_000).map(|i| random.row(i, rows)).collect();
        // It stays the same one.
        assert!((0..70_000).all(|i| random.row(i, rows) == chosen[i as usize]));
        let near =
            |count: usize, parts: usize| (count * parts).abs_diff(chosen.len()) * 10 < chosen.len();
        for a in 0..rows {
            let seen = chosen.iter().filter(|row| **row == a).count();
            assert!(near(seen, 7), "{a}: {seen}");
            // It says nothing about the next one.
            for b in 0..rows {
                let pairs = chosen.windows(2).filter(|pair| *pair == [a, b]);
                assert!(near(pairs.count(), 49), "{a} {b}");
            }
        }
        let other = Random { seed: 2 };
        assert!((0..100).any(|i| other.row(i, rows) != chosen[i as usize]));
        assert!((0..100).all(|i| random.row(i, 1) == 0));
        assert!((0..100).any(|i| random.row(i, u64::MAX) > u64::MAX / 2));
    }
}
