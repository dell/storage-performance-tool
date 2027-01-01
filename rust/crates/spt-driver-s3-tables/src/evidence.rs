//! What `tables.metrics.log` says about a step.
use std::{fmt, str::FromStr};

/// Times are those of the epoch in milliseconds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Evidence {
    /// How often a commit was repeated because of another one.
    pub retries: u64,
    pub start_ms: u64,
    /// 0 if the compaction did not end in time.
    pub complete_ms: u64,
    pub duration_ms: u64,
    pub before: u64,
    pub after: u64,
}

const NAMES: [&str; 6] = [
    "snapshot_commit_retries",
    "compaction_start_ms",
    "compaction_complete_ms",
    "compaction_duration_ms",
    "compaction_files_before",
    "compaction_files_after",
];

impl Evidence {
    fn values(&self) -> [u64; 6] {
        let Self {
            retries,
            start_ms,
            complete_ms,
            duration_ms,
            before,
            after,
        } = *self;
        [retries, start_ms, complete_ms, duration_ms, before, after]
    }

    /// Of a step with another participant or compaction. They wait for the same
    /// table, and that is over when the last of them has seen it. One without a
    /// start has failed before that.
    pub fn join(self, other: Self) -> Self {
        let starts = [self.start_ms, other.start_ms].into_iter();
        let start_ms = starts.filter(|start| *start > 0).min().unwrap_or(0);
        let ended = self.complete_ms > 0 && other.complete_ms > 0;
        let complete_ms = [0, self.complete_ms.max(other.complete_ms)][usize::from(ended)];
        Self {
            retries: self.retries + other.retries,
            start_ms,
            complete_ms,
            duration_ms: complete_ms.saturating_sub(start_ms),
            before: self.before.max(other.before),
            after: self.after.max(other.after),
        }
    }
}

impl fmt::Display for Evidence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (place, (name, value)) in NAMES.iter().zip(self.values()).enumerate() {
            let comma = if place > 0 { "," } else { "" };
            write!(f, "{comma}{name}={value}")?;
        }
        Ok(())
    }
}

impl FromStr for Evidence {
    type Err = &'static str;

    fn from_str(line: &str) -> Result<Self, Self::Err> {
        const WRONG: &str = "invalid metrics of tables";
        let mut parts = line.split(',');
        let mut values = [0; 6];
        for (name, value) in NAMES.iter().zip(&mut values) {
            let part = parts.next().and_then(|part| part.split_once('='));
            let (found, number) = part.filter(|(found, _)| found == name).ok_or(WRONG)?;
            debug_assert_eq!(found, *name);
            *value = number.parse().map_err(|_| WRONG)?;
        }
        if parts.next().is_some() {
            return Err(WRONG);
        }
        let [retries, start_ms, complete_ms, duration_ms, before, after] = values;
        Ok(Self {
            retries,
            start_ms,
            complete_ms,
            duration_ms,
            before,
            after,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_is_that_of_v5_and_can_be_read() {
        let line = "snapshot_commit_retries=1,compaction_start_ms=2,compaction_complete_ms=9,compaction_duration_ms=7,compaction_files_before=5,compaction_files_after=4";
        let one: Evidence = line.parse().unwrap();
        assert_eq!(one.to_string(), line);
        for wrong in [
            "",
            "x=1",
            &line[1..],
            &format!("{line},a=1"),
            &line[..line.len() - 1],
        ] {
            assert!(wrong.parse::<Evidence>().is_err(), "{wrong}");
        }
        let writer = Evidence {
            retries: 3,
            ..Evidence::default()
        };
        assert_eq!(
            writer.join(writer).to_string(),
            Evidence {
                retries: 6,
                ..writer
            }
            .to_string()
        );
        // A participant that failed before its start never saw the end.
        let (failed, unfinished) = (
            Evidence::default(),
            Evidence {
                complete_ms: 0,
                duration_ms: 0,
                ..one
            },
        );
        assert_eq!(
            (failed.join(one), one.join(failed)),
            (unfinished, unfinished)
        );
        let late = Evidence {
            start_ms: 1,
            complete_ms: 11,
            ..one
        };
        let both = one.join(late);
        assert_eq!(
            (both.start_ms, both.complete_ms, both.duration_ms),
            (1, 11, 10)
        );
        let never = Evidence {
            complete_ms: 0,
            ..one
        };
        assert_eq!(
            (never.join(one).complete_ms, one.join(never).duration_ms),
            (0, 0)
        );
    }
}
