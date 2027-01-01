//! Validate a worker's terminal accounting before using any counts.
use crate::driver::listing::Found;
use crate::scenario::loads::worst;
use serde_json::{Value, json};
use spt_core::Stop;
use spt_engine::CustodyTotals;

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "invalid worker custody";

#[derive(Clone, Default, Debug, PartialEq)]
pub(super) struct Counts {
    pub selected: u64,
    pub accepted: u64,
    pub failed: u64,
    pub unattempted: u64,
    pub unresolved: u64,
    /// Only for a LIST step, whose operations are pages.
    pub found: Option<Found>,
    /// Only for a load that repeats the items that it lists.
    pub listed: Option<u64>,
}

impl Counts {
    /// The successes that the metrics of the step count.
    pub fn succeeded(&self) -> Option<u64> {
        self.found.map_or(Some(self.accepted), Found::entries)
    }

    pub fn totals(&self) -> CustodyTotals {
        CustodyTotals {
            selected: self.selected,
            accepted: self.accepted,
            failed: self.failed,
            unattempted: self.unattempted,
            unresolved: self.unresolved,
            in_custody: 0,
        }
    }

    /// The rows that the successful operations left.
    pub fn rows(&self) -> u64 {
        let found = self.found.map(|found| found.objects);
        found.or(self.listed).unwrap_or(self.accepted)
    }

    /// Those of a worker, and of each of the `loads` that it had of the step.
    pub fn of_step(value: &Value, loads: usize, idle: bool) -> Result<(Self, Vec<Self>)> {
        let exact = |value: &Value| -> Result<_> {
            let counts = Self::read(value, idle)?;
            let terminal = value["terminally_reconciled"] == true;
            let stop = value["stop"].as_str().ok_or(INVALID)?;
            Ok((counts.json(terminal, stop), counts))
        };
        let (mut known, counts) = exact(value)?;
        if idle || loads == 1 {
            let all = vec![counts.clone(); usize::from(!idle)];
            return if known == *value {
                Ok((counts, all))
            } else {
                Err(INVALID)
            };
        }
        let parts = value["loads"].as_array().ok_or(INVALID)?;
        let mut all = Vec::with_capacity(loads);
        let mut sum = Sum::default();
        let mut stops = Vec::with_capacity(loads);
        for part in parts {
            let (known, counts) = exact(part)?;
            if known != *part {
                return Err(INVALID);
            }
            sum.include(&counts, part)?;
            stops.extend(part["stop"].as_str().and_then(Stop::from_name));
            all.push(counts);
        }
        let stop = worst(stops.into_iter()).name();
        known["loads"] = value["loads"].clone();
        if all.len() != loads
            || sum.counts != counts
            || sum.terminal != (value["terminally_reconciled"] == true)
            || value["stop"] != stop
            || known != *value
        {
            return Err(INVALID);
        }
        Ok((counts, all))
    }

    pub fn read(value: &Value, idle: bool) -> Result<Self> {
        let number = |key: &str| value[key].as_u64().ok_or(INVALID);
        let counts = Self {
            selected: number("selected")?,
            accepted: number("accepted")?,
            failed: number("failed")?,
            unattempted: number("unattempted")?,
            unresolved: number("unresolved")?,
            found: Found::read(value),
            listed: value["listed"].as_u64(),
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
            || counts.listed > Some(counts.accepted)
            || (terminal && counts.unresolved != 0)
            || if idle {
                stop != "Idle" || counts.selected != 0 || !terminal
            } else {
                Stop::from_name(stop).is_none()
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
        if let Some(listed) = c.listed {
            // No more than the accepted ones.
            *self.listed.get_or_insert_default() += listed;
        }
        if let Some(found) = c.found {
            let total = self.found.get_or_insert_default();
            let add = |a: u64, b: u64| a.checked_add(b).ok_or("fleet custody overflow");
            total.objects = add(total.objects, found.objects)?;
            total.delete_markers = add(total.delete_markers, found.delete_markers)?;
        }
        Ok(())
    }

    pub fn json(&self, reconciled: bool, stop: &str) -> Value {
        let mut custody = json!({
            "selected":self.selected, "attempted":self.selected-self.unattempted,
            "accepted":self.accepted, "failed":self.failed, "unattempted":self.unattempted,
            "unresolved":self.unresolved, "terminally_reconciled":reconciled,
            "in_custody":0, "stop":stop
        });
        if let Some(found) = self.found {
            found.describe(&mut custody);
        }
        if let Some(listed) = self.listed {
            custody["listed"] = json!(listed);
        }
        custody
    }
}

/// What the workers say together, of a step or of one of its loads.
pub(super) struct Sum {
    pub counts: Counts,
    pub terminal: bool,
    /// Why those stopped that had something to do.
    pub cause: Option<String>,
}

impl Default for Sum {
    fn default() -> Self {
        Self {
            counts: Counts::default(),
            terminal: true,
            cause: None,
        }
    }
}

impl Sum {
    /// Add what `custody` says, which has these counts.
    pub fn include(&mut self, counts: &Counts, custody: &Value) -> Result<()> {
        self.counts.include(counts)?;
        self.terminal &= custody["terminally_reconciled"] == true;
        let stop = custody["stop"].as_str().ok_or(INVALID)?;
        if stop != "Idle" {
            self.cause = Some(match self.cause.take() {
                Some(other) if other != stop => "Mixed".into(),
                _ => stop.into(),
            });
        }
        Ok(())
    }

    pub fn json(&self) -> Value {
        let stop = self.cause.as_deref().unwrap_or("Idle");
        self.counts.json(self.terminal, stop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_loads_of_a_worker_must_add_up_to_its_step() {
        let part = |accepted, unresolved| Counts {
            selected: 5,
            accepted,
            unattempted: 5 - accepted - unresolved,
            unresolved,
            ..Default::default()
        };
        let mut both = part(5, 0);
        both.include(&part(3, 1)).unwrap();
        let mut row = both.json(false, "Deadline");
        row["loads"] = json!([
            part(5, 0).json(true, "Exhausted"),
            part(3, 1).json(false, "Deadline")
        ]);
        let read = |row: &Value, loads| Counts::of_step(row, loads, false);
        assert_eq!(read(&row, 2).unwrap(), (both, vec![part(5, 0), part(3, 1)]));
        assert!(read(&row, 3).is_err());
        assert!(read(&row, 1).is_err());
        for (key, value) in [
            ("/stop", json!("Exhausted")),
            ("/loads/1/stop", json!("ByteLimit")),
            ("/loads/0/accepted", json!(4)),
            ("/loads/1/terminally_reconciled", json!(true)),
            ("/loads/0", part(4, 0).json(true, "Exhausted")),
            ("/loads/0/stop", json!("Idle")),
            ("/loads", json!(null)),
        ] {
            let mut bad = row.clone();
            *bad.pointer_mut(key).unwrap() = value;
            assert!(read(&bad, 2).is_err(), "{key}");
        }
        row["loads"][0]["more"] = json!(1);
        assert!(read(&row, 2).is_err());
        let idle = Counts::default().json(true, "Idle");
        let (counts, loads) = Counts::of_step(&idle, 2, true).unwrap();
        assert_eq!((counts.selected, loads.len()), (0, 0));
    }

    #[test]
    fn custody_is_checked_even_when_the_worker_reports_success() {
        let counts = Counts {
            selected: 6,
            accepted: 2,
            failed: 1,
            unattempted: 2,
            unresolved: 1,
            ..Default::default()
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

    #[test]
    fn a_listing_counts_names_besides_its_pages() {
        let found = |objects, delete_markers| Counts {
            selected: 2,
            accepted: 2,
            found: Some(Found {
                objects,
                delete_markers,
            }),
            ..Default::default()
        };
        let mut total = Counts::default();
        for (objects, delete_markers) in [(7, 3), (0, 0), (5, 1)] {
            let row = found(objects, delete_markers).json(true, "Exhausted");
            total.include(&Counts::read(&row, false).unwrap()).unwrap();
        }
        assert_eq!((total.accepted, total.rows()), (6, 12));
        assert_eq!(total.succeeded(), Some(16));
        assert_eq!(found(u64::MAX, 1).succeeded(), None);
        assert!(total.include(&found(u64::MAX, 0)).is_err());
    }
}
