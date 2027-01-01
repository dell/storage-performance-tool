//! How many objects a delete step may fail to delete. This is not the limit of
//! failed operations that other steps have. It stops the step, but requests on
//! their way can still add to it.
use super::journal::End;
use serde_json::Value;
use std::time::Duration;

/// The settings `load.op.failureBudget`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Policy {
    /// Otherwise the number counts.
    pub percentage: bool,
    pub max_failed: u64,
    pub max_percent: f64,
    /// From the start of a step, its percentage says too little for so long.
    pub grace: Duration,
}

/// What became of requests and their objects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    /// Requests that deleted all their objects, or only some.
    pub full: u64,
    pub partial: u64,
    /// Those that deleted none, and those that the end of the step cut off.
    pub failed: u64,
    pub cut: u64,
    /// Requests with as many objects as configured.
    pub whole: u64,
    /// Objects, in the same order.
    pub accepted: u64,
    /// The service refused them, or did not answer.
    pub refused: u64,
    /// The answer about them cannot be right.
    pub broken: u64,
    pub unresolved: u64,
}

impl Tally {
    /// Add a request for `objects`, of which one can have up to `most`. Returns
    /// how many are deleted, and how many are known not to be.
    pub fn count(&mut self, end: &End<'_>, objects: u64, most: u64) -> [u64; 2] {
        self.whole += u64::from(objects == most);
        let (requests, accepted, lost) = match end {
            End::Answered(refused) => match refused.len() as u64 {
                0 => (&mut self.full, objects, 0),
                n if n < objects => (&mut self.partial, objects - n, n),
                _ => (&mut self.failed, 0, objects),
            },
            End::Failed(_) | End::Broken(_) => (&mut self.failed, 0, objects),
            End::Unresolved => (&mut self.cut, 0, 0),
        };
        *requests += 1;
        self.accepted += accepted;
        match end {
            End::Broken(_) => self.broken += lost,
            End::Unresolved => self.unresolved += objects,
            _ => self.refused += lost,
        }
        [accepted, lost]
    }

    pub fn requests(&self) -> u64 {
        self.full + self.partial + self.failed + self.cut
    }

    pub fn attempted(&self) -> u64 {
        self.accepted + self.refused + self.broken + self.unresolved
    }

    pub fn cells(&self) -> [u64; 9] {
        [
            self.full,
            self.partial,
            self.failed,
            self.cut,
            self.whole,
            self.accepted,
            self.refused,
            self.broken,
            self.unresolved,
        ]
    }

    pub fn of(cells: [u64; 9]) -> Self {
        let [
            full,
            partial,
            failed,
            cut,
            whole,
            accepted,
            refused,
            broken,
            unresolved,
        ] = cells;
        Self {
            full,
            partial,
            failed,
            cut,
            whole,
            accepted,
            refused,
            broken,
            unresolved,
        }
    }

    /// `None` if the sum is not a number that the evidence can have.
    pub fn sum(all: impl IntoIterator<Item = Self>) -> Option<Self> {
        let mut sum = [0u64; 9];
        for tally in all {
            for (sum, n) in sum.iter_mut().zip(tally.cells()) {
                *sum = sum
                    .checked_add(n)
                    .filter(|sum| *sum <= i64::MAX as u64 / 16)?;
            }
        }
        Some(Self::of(sum))
    }

    /// Refused objects among those whose end is known.
    pub fn percent(&self) -> f64 {
        match self.accepted + self.refused {
            0 => 0.,
            known => 100. * self.refused as f64 / known as f64,
        }
    }
}

/// How a delete step has ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Clean,
    WithinBudget,
    Failed,
}

impl Outcome {
    /// The value in the metrics.
    pub fn name(self) -> &'static str {
        match self {
            Self::Clean => "completed_cleanly",
            Self::WithinBudget => "completed_within_failure_budget",
            Self::Failed => "failed",
        }
    }
}

const EXCEEDED: &str = "failed-object budget exceeded; scheduling must stop and dispatched requests drain; the threshold is a stop trigger, not a hard cap";
/// The same of a percentage that the last requests have made good again.
const STICKY: &str = "failed-object budget exceeded; scheduling must stop and dispatched requests drain; the threshold is a stop trigger, not a hard cap; the failure remains sticky; final counters were captured after the coordinated drain";

impl Policy {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let budget = &v["load"]["op"]["failureBudget"];
        let key = |name: &str| format!("load.op.failureBudget.{name}");
        let percentage = match budget["mode"].as_str().unwrap_or_default().trim() {
            "fixed" => false,
            "percentage" => true,
            _ => return Err(format!("{} must be fixed or percentage", key("mode"))),
        };
        let whole = |name: &str| {
            let number = &budget[name];
            number
                .as_u64()
                .or_else(|| number.as_str()?.parse().ok())
                .filter(|n| i64::try_from(*n).is_ok())
                .ok_or_else(|| format!("{} must be a whole number of at least zero", key(name)))
        };
        let max_percent = &budget["maxFailurePercent"];
        let max_percent = max_percent
            .as_f64()
            .or_else(|| max_percent.as_str()?.parse().ok())
            .filter(|n| (0. ..=100.).contains(n))
            .ok_or_else(|| {
                let key = key("maxFailurePercent");
                format!("{key} must be between 0 and 100 inclusive")
            })?;
        Ok(Self {
            percentage,
            max_failed: whole("maxFailedObjects")?,
            max_percent,
            grace: Duration::from_secs(whole("graceSeconds")?),
        })
    }

    /// Whether more objects failed than allowed, after `elapsed`, or at the end.
    pub fn is_exceeded(&self, tally: &Tally, elapsed: Option<Duration>) -> bool {
        if !self.percentage {
            return tally.refused > self.max_failed;
        }
        let judged = self.max_percent == 0. || elapsed.is_none_or(|time| time >= self.grace);
        judged && tally.percent() > self.max_percent
    }

    /// Judge a step that is over, by the first rule of v5 that applies.
    /// `known` says whether all objects are accounted for, and `verified` whether
    /// no check found an object wrong, or nothing. The budget has `stopped` the
    /// step even if the percentage is good again after its last requests.
    pub fn judge(
        &self,
        tally: &Tally,
        known: bool,
        verified: bool,
        stopped: bool,
    ) -> (Outcome, &'static str) {
        let failure = if !verified {
            "inventory validation, verification correctness, or inconclusive failures are outside operational budget room"
        } else if tally.broken > 0 {
            "protocol or correctness object failures are outside operational budget room"
        } else if !known {
            "terminal object counters are incomplete or do not reconcile"
        } else if tally.unresolved > 0 {
            "unresolved object identities make the result inconclusive"
        } else if self.is_exceeded(tally, None) {
            EXCEEDED
        } else if tally.full == 0 || tally.accepted == 0 {
            "zero fully successful requests or zero accepted object deletes makes the run invalid"
        } else if stopped {
            STICKY
        } else if tally.refused > 0 {
            return (Outcome::WithinBudget, "completed within failure budget");
        } else {
            return (Outcome::Clean, "completed cleanly");
        };
        (Outcome::Failed, failure)
    }

    /// The line about the step in its log.
    pub fn explain(&self, tally: &Tally, (outcome, reason): (Outcome, &str)) -> String {
        let name = match outcome {
            Outcome::Clean => "COMPLETED_CLEANLY",
            Outcome::WithinBudget => "COMPLETED_WITHIN_BUDGET",
            Outcome::Failed => "FAILED",
        };
        let trigger = match reason {
            EXCEEDED | STICKY => "",
            _ => "; the threshold is a stop trigger, not a hard cap",
        };
        format!(
            "{self}, operational failed objects={}, accepted objects={}, observed failure percent={:?}%, outcome={name}, reason={reason}{trigger}",
            tally.refused,
            tally.accepted,
            tally.percent(),
        )
    }
}

impl std::fmt::Display for Policy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if !self.percentage {
            return write!(f, "fixed failed-object limit {}", self.max_failed);
        }
        write!(f, "failed-object percentage limit {:?}% ", self.max_percent)?;
        if self.max_percent == 0. {
            return f.write_str("enforced immediately");
        }
        // As Java writes a duration.
        let seconds = self.grace.as_secs();
        f.write_str("after PT")?;
        for (n, unit) in [
            (seconds / 3600, 'H'),
            (seconds / 60 % 60, 'M'),
            (seconds % 60, 'S'),
        ] {
            if n > 0 || (seconds == 0 && unit == 'S') {
                write!(f, "{n}{unit}")?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn policy(budget: Value) -> Result<Policy, String> {
        let mut all = json!({"mode":"fixed","maxFailedObjects":100000,"maxFailurePercent":0.0,"graceSeconds":30});
        for (key, value) in budget.as_object().unwrap() {
            all[key] = value.clone();
        }
        Policy::parse(&json!({"load":{"op":{"failureBudget":all}}}))
    }

    fn tally(accepted: u64, refused: u64) -> Tally {
        Tally {
            full: accepted.min(1),
            partial: refused.min(1),
            accepted,
            refused,
            ..Tally::default()
        }
    }

    #[test]
    fn a_policy_has_known_settings() {
        for (wrong, key) in [
            (json!({"mode":"none"}), "mode"),
            (json!({"maxFailedObjects":-1}), "maxFailedObjects"),
            (json!({"maxFailurePercent":100.5}), "maxFailurePercent"),
            (json!({"maxFailurePercent":-1}), "maxFailurePercent"),
            (json!({"graceSeconds":1.5}), "graceSeconds"),
        ] {
            let error = policy(wrong).unwrap_err();
            assert!(
                error.contains(&format!("failureBudget.{key} must")),
                "{error}"
            );
        }
        for (budget, text) in [
            (json!({}), "fixed failed-object limit 100000"),
            (
                json!({"mode":"percentage"}),
                "failed-object percentage limit 0.0% enforced immediately",
            ),
            (
                json!({"mode":"percentage","maxFailurePercent":50}),
                "failed-object percentage limit 50.0% after PT30S",
            ),
            (
                json!({"mode":"percentage","maxFailurePercent":2.5,"graceSeconds":0}),
                "failed-object percentage limit 2.5% after PT0S",
            ),
            (
                json!({"mode":"percentage","maxFailurePercent":2.5,"graceSeconds":7320}),
                "failed-object percentage limit 2.5% after PT2H2M",
            ),
        ] {
            assert_eq!(policy(budget).unwrap().to_string(), text);
        }
    }

    #[test]
    fn a_percentage_counts_after_its_grace_time() {
        let fixed = policy(json!({"maxFailedObjects":2})).unwrap();
        assert!(!fixed.is_exceeded(&tally(0, 2), None));
        assert!(fixed.is_exceeded(&tally(1000, 3), Some(Duration::ZERO)));
        let half = policy(json!({"mode":"percentage","maxFailurePercent":50})).unwrap();
        let after = |seconds| Some(Duration::from_secs(seconds));
        assert!(!half.is_exceeded(&tally(1, 2), after(29)));
        assert!(half.is_exceeded(&tally(1, 2), after(30)));
        assert!(half.is_exceeded(&tally(1, 2), None));
        assert!(!half.is_exceeded(&tally(2, 2), None));
        assert!(!half.is_exceeded(&tally(0, 0), None));
        let none = policy(json!({"mode":"percentage"})).unwrap();
        assert!(none.is_exceeded(&tally(1000, 1), after(0)));
    }

    #[test]
    fn only_refused_objects_have_a_budget() {
        let policy = policy(json!({"maxFailedObjects":5})).unwrap();
        let judge = |tally: &Tally| policy.judge(tally, true, true, false).0;
        assert_eq!(judge(&tally(7, 0)), Outcome::Clean);
        assert_eq!(judge(&tally(7, 5)), Outcome::WithinBudget);
        assert_eq!(judge(&tally(7, 6)), Outcome::Failed);
        assert_eq!(judge(&tally(0, 0)), Outcome::Failed);
        for wrong in [
            Tally {
                broken: 1,
                ..tally(7, 0)
            },
            Tally {
                unresolved: 1,
                ..tally(7, 0)
            },
            // No request deleted everything that it had to.
            Tally {
                full: 0,
                ..tally(7, 1)
            },
        ] {
            assert_eq!(judge(&wrong), Outcome::Failed);
        }
        for [known, verified, stopped] in [
            [true, false, false],
            [false, true, false],
            [true, true, true],
        ] {
            let (outcome, _) = policy.judge(&tally(7, 1), known, verified, stopped);
            assert_eq!(outcome, Outcome::Failed);
        }
        for (failed, stopped, end) in [
            (6, true, "not a hard cap"),
            (5, true, "after the coordinated drain"),
            (
                5,
                false,
                "within failure budget; the threshold is a stop trigger, not a hard cap",
            ),
        ] {
            let tally = tally(6, failed);
            let text = policy.explain(&tally, policy.judge(&tally, true, true, stopped));
            assert!(text.ends_with(end), "{text}");
            assert_eq!(text.matches("hard cap").count(), 1);
        }
        assert_eq!(
            policy.explain(&tally(6, 1), policy.judge(&tally(6, 1), true, true, false)),
            "fixed failed-object limit 5, operational failed objects=1, accepted objects=6, observed failure percent=14.285714285714286%, outcome=COMPLETED_WITHIN_BUDGET, reason=completed within failure budget; the threshold is a stop trigger, not a hard cap"
        );
    }

    #[test]
    fn a_sum_of_workers_stays_a_number() {
        let sum = Tally::sum([tally(3, 1), tally(4, 0)]).unwrap();
        assert_eq!((sum.accepted, sum.refused, sum.full), (7, 1, 2));
        assert_eq!(sum.attempted(), 8);
        assert!(Tally::sum([tally(u64::MAX, 0), tally(1, 0)]).is_none());
        assert!(Tally::sum([tally(i64::MAX as u64, 0)]).is_none());
    }
}
