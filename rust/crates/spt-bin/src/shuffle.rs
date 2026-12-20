//! Selection is indexed by global operation number. No mutable shuffle queue
//! or per-lane copies are needed, even for disk-backed inventories.
pub struct Shuffle {
    full: Vec<u32>,
    tail: Vec<u32>,
    tail_start: u64,
}

impl Shuffle {
    pub fn validate(batch: u64) -> Result<(), String> {
        if !(1..=1_000_000).contains(&batch) {
            return Err("shuffle requires input and load.batch.size from 1 to 1000000".into());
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
            return self.tail_start + self.tail[(index - self.tail_start) as usize] as u64;
        }
        let offset = index % self.full.len() as u64;
        index - offset + self.full[offset as usize] as u64
    }
}

#[cfg(test)]
mod tests {
    use super::Shuffle;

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
        assert!(Shuffle::new(0, 1).is_err());
        assert!(Shuffle::new(1, 0).is_err());
        assert!(Shuffle::new(1, 1_000_001).is_err());
    }
}
