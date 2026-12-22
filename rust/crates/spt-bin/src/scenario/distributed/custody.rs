//! Validate a worker's terminal accounting before using any counts.
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid worker custody";

#[derive(Default, Debug)]
pub(super) struct Counts {
    pub selected: u64,
    pub accepted: u64,
    pub failed: u64,
    pub unattempted: u64,
    pub unresolved: u64,
}

impl Counts {
    pub fn read(value: &Value, idle: bool) -> Result<Self> {
        let number = |key: &str| value[key].as_u64().ok_or(INVALID);
        let counts = Self {
            selected: number("selected")?,
            accepted: number("accepted")?,
            failed: number("failed")?,
            unattempted: number("unattempted")?,
            unresolved: number("unresolved")?,
        };
        let attempted = counts
            .accepted
            .checked_add(counts.failed)
            .and_then(|n| n.checked_add(counts.unresolved))
            .ok_or(INVALID)?;
        let terminal = value["terminally_reconciled"].as_bool().ok_or(INVALID)?;
        let stop = value["stop"].as_str().ok_or(INVALID)?;
        if attempted.checked_add(counts.unattempted) != Some(counts.selected)
            || attempted != number("attempted")?
            || number("in_custody")? != 0
            || (terminal && counts.unresolved != 0)
            || if idle {
                stop != "Idle" || counts.selected != 0 || !terminal
            } else {
                !matches!(
                    stop,
                    "Exhausted" | "FailureLimit" | "Cancelled" | "Deadline" | "Error"
                )
            }
        {
            return Err(INVALID);
        }
        Ok(counts)
    }

    pub fn include(&mut self, c: &Self) -> Result<()> {
        // Each partition is bounded by its independently checked selection.
        self.selected = self
            .selected
            .checked_add(c.selected)
            .ok_or("fleet custody overflow")?;
        self.accepted += c.accepted;
        self.failed += c.failed;
        self.unattempted += c.unattempted;
        self.unresolved += c.unresolved;
        Ok(())
    }

    pub fn json(&self, reconciled: bool, stop: &str) -> Value {
        json!({
            "selected":self.selected, "attempted":self.selected-self.unattempted,
            "accepted":self.accepted, "failed":self.failed, "unattempted":self.unattempted,
            "unresolved":self.unresolved, "terminally_reconciled":reconciled,
            "in_custody":0, "stop":stop
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custody_is_checked_even_when_the_worker_reports_success() {
        let counts = Counts {
            selected: 6,
            accepted: 2,
            failed: 1,
            unattempted: 2,
            unresolved: 1,
        };
        let row = counts.json(false, "Cancelled");
        assert_eq!(Counts::read(&row, false).unwrap().selected, 6);
        for (key, value) in [
            ("selected", json!(5)),
            ("attempted", json!(5)),
            ("unresolved", json!(0)),
            ("in_custody", json!(1)),
            ("terminally_reconciled", json!(true)),
            ("accepted", json!(u64::MAX)),
            ("stop", json!("Idle")),
        ] {
            let mut bad = row.clone();
            bad[key] = value;
            assert!(Counts::read(&bad, false).is_err());
        }
        let empty = Counts::default().json(true, "Idle");
        assert!(Counts::read(&empty, true).is_ok());
        assert!(Counts::read(&empty, false).is_err());
        let mut total = Counts::default();
        total.include(&counts).unwrap();
        let max = Counts {
            selected: u64::MAX,
            accepted: u64::MAX,
            ..Default::default()
        };
        assert!(total.include(&max).is_err());
        assert_eq!(total.selected, 6);
    }
}
