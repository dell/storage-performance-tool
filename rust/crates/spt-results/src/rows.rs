//! The tables that an engine writes: totals of a step, its steady window, and
//! the counts of each worker.
use csv::{ReaderBuilder, StringRecord};
use std::{collections::HashMap, path::Path};

/// Operations in the order of a report.
pub(crate) const MIXED: [&str; 4] = ["READ", "STAT", "CREATE", "DELETE"];

/// The name of an operation in a report.
pub(crate) fn operation(name: &str) -> String {
    let name = name.trim().to_uppercase();
    match &*name {
        "GET" => "READ",
        "HEAD" => "STAT",
        "PUT" | "WRITE" => "CREATE",
        _ => return name,
    }
    .into()
}

struct Table {
    columns: HashMap<String, usize>,
    rows: Vec<StringRecord>,
}

impl Table {
    fn read(path: &Path) -> Result<Self, String> {
        let text = crate::read(path).map_err(|e| e.to_string())?;
        let mut source = ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .from_reader(&*text);
        let mut rows = source
            .records()
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        if rows.is_empty() {
            return Err("it is empty".into());
        }
        let header = rows.remove(0);
        if rows.iter().any(|row| row.len() < header.len()) {
            return Err("a row is cut off".into());
        }
        let columns = header
            .iter()
            .enumerate()
            .map(|(i, name)| (name.trim().to_owned(), i));
        Ok(Self {
            columns: columns.collect(),
            rows,
        })
    }

    /// Each row, if the table has these columns.
    fn cells<'a>(
        &'a self,
        needed: &[&str],
    ) -> Result<impl Iterator<Item = Cells<'a>> + use<'a>, String> {
        let missing = needed
            .iter()
            .filter(|name| !self.columns.contains_key(**name));
        let missing: Vec<_> = missing.copied().collect();
        if !missing.is_empty() {
            return Err(format!("it has no column {}", missing.join(", ")));
        }
        Ok(self.rows.iter().map(|row| Cells(self, row)))
    }
}

struct Cells<'a>(&'a Table, &'a StringRecord);

impl Cells<'_> {
    fn text(&self, name: &str) -> &str {
        let cell = self.0.columns.get(name).and_then(|i| self.1.get(*i));
        cell.unwrap_or_default().trim()
    }
    /// An empty cell is a zero, as is that of a column that an older engine
    /// does not have.
    fn count(&self, name: &str) -> Result<u64, String> {
        match self.text(name) {
            "" => Ok(0),
            // So large that no sum of them fits is no count.
            text => Some(text)
                .and_then(|text| text.parse().ok())
                .filter(|count: &u64| *count < 1 << 56)
                .ok_or_else(|| format!("{name} has the value {text}")),
        }
    }
    fn number(&self, name: &str) -> Result<f64, String> {
        match self.text(name) {
            "" => Ok(0.0),
            text => Some(text.trim_end_matches('%'))
                .and_then(|text| text.parse().ok())
                .filter(|value: &f64| value.is_finite())
                .ok_or_else(|| format!("{name} has the value {text}")),
        }
    }
}

/// The totals of one operation type.
#[derive(Debug, Default, Clone)]
pub(crate) struct Totals {
    pub operation: String,
    pub nodes: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub bytes: u64,
    pub seconds: f64,
    pub rate: f64,
    pub bandwidth: f64,
    /// In milliseconds, as are the following ones.
    pub mean_latency: f64,
    pub latency: f64,
    pub ttfb: f64,
}

const COLUMNS: [&str; 6] = [
    "OpType",
    "CountSucc",
    "CountFail",
    "Size",
    "TPAvg[op/s]",
    "LatencyAvg[us]",
];

/// Older engines have another name for the same number.
const BANDWIDTH: [&str; 2] = ["BWAvg[MiB/s]", "BWAvg[MB/s]"];

impl Totals {
    fn parse(cells: &Cells) -> Result<Self, String> {
        let bandwidth = BANDWIDTH
            .into_iter()
            .find(|name| cells.0.columns.contains_key(*name))
            .ok_or("it has no column BWAvg[MiB/s]")?;
        Ok(Self {
            operation: operation(cells.text("OpType")),
            nodes: cells.count("NodeCount")?,
            succeeded: cells.count("CountSucc")?,
            failed: cells.count("CountFail")?,
            bytes: cells.count("Size")?,
            seconds: cells.number("StepDuration[s]")?,
            rate: cells.number("TPAvg[op/s]")?,
            bandwidth: cells.number(bandwidth)?,
            mean_latency: cells.number("LatencyAvg[us]")? / 1000.0,
            latency: cells.number("LatencyQ_0.5[us]")? / 1000.0,
            ttfb: cells.number("TtfbQ_0.5[us]").unwrap_or(0.0) / 1000.0,
        })
    }

    pub(crate) fn read(path: &Path) -> Result<Vec<Self>, String> {
        let table = Table::read(path)?;
        let rows = table.cells(&COLUMNS)?.map(|cells| Self::parse(&cells));
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        if rows.is_empty() {
            return Err("it has no rows".into());
        }
        Ok(rows)
    }
}

/// What the steady window of one operation type was worth. In the order in
/// which the worst of several counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Window {
    Valid,
    Short,
    NotReached,
    Incomplete,
}

#[derive(Debug, Clone)]
pub(crate) struct Steady {
    pub operation: String,
    pub window: Window,
    pub rate: f64,
    pub bandwidth: f64,
    pub trend: Option<f64>,
    pub variation: Option<f64>,
}

impl Steady {
    pub(crate) fn read(path: &Path) -> Result<Vec<Self>, String> {
        let table = Table::read(path)?;
        let needed = ["SteadyTrend[%]", "SteadyCV", "SteadyStatus"];
        table
            .cells(&[&COLUMNS[..], &needed[..]].concat())?
            .map(|cells| {
                let Totals {
                    operation,
                    rate,
                    bandwidth,
                    ..
                } = Totals::parse(&cells)?;
                let window = match cells.text("SteadyStatus") {
                    "valid" => Window::Valid,
                    "short" => Window::Short,
                    "not-reached" => Window::NotReached,
                    "incomplete" => Window::Incomplete,
                    other => return Err(format!("SteadyStatus has the value {other}")),
                };
                // An empty cell is no measured zero.
                let empty = |name| cells.text(name).is_empty();
                let moved = BANDWIDTH.iter().all(|name| empty(name));
                if window <= Window::Short && (empty("TPAvg[op/s]") || moved) {
                    return Err("a window has no rate".into());
                }
                let known = |name| {
                    cells
                        .text(name)
                        .parse()
                        .ok()
                        .filter(|n: &f64| n.is_finite())
                };
                let (trend, variation) = (known("SteadyTrend[%]"), known("SteadyCV"));
                Ok(Self {
                    operation,
                    window,
                    rate,
                    bandwidth,
                    trend,
                    variation,
                })
            })
            .collect()
    }
}

/// What became of the operations that a worker was given.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub(crate) struct Counts {
    pub selected: u64,
    pub accepted: u64,
    pub failed: u64,
    pub unattempted: u64,
    pub unresolved: u64,
}

impl Counts {
    pub(crate) fn read(path: &Path) -> Result<Vec<Self>, String> {
        let table = Table::read(path)?;
        let names = [
            "selected",
            "accepted",
            "failed",
            "unattempted",
            "unresolved",
        ];
        table
            .cells(&names)?
            .map(|cells| {
                let [selected, accepted, failed, unattempted, unresolved] =
                    names.map(|name| cells.count(name));
                Ok(Self {
                    selected: selected?,
                    accepted: accepted?,
                    failed: failed?,
                    unattempted: unattempted?,
                    unresolved: unresolved?,
                })
            })
            .collect()
    }

    pub(crate) fn sum(all: &[Self]) -> Self {
        all.iter().fold(Self::default(), |sum, one| Self {
            selected: sum.selected.saturating_add(one.selected),
            accepted: sum.accepted.saturating_add(one.accepted),
            failed: sum.failed.saturating_add(one.failed),
            unattempted: sum.unattempted.saturating_add(one.unattempted),
            unresolved: sum.unresolved.saturating_add(one.unresolved),
        })
    }
}

/// What the reads of parts of objects came to, in one context of a worker.
#[derive(Debug, Clone)]
pub(crate) struct Ranges {
    pub run: u64,
    pub worker: String,
    pub context: u64,
    /// All of its operations are over.
    pub terminal: bool,
    pub size: u64,
    /// None for a random one.
    pub offset: Option<u64>,
    pub alignment: u64,
    pub counts: [u64; RANGE_COUNTS.len()],
}

pub(crate) const RANGE_COUNTS: [&str; 11] = [
    "selected",
    "accepted",
    "failed",
    "unattempted",
    "unresolved",
    "requests_sent",
    "successful_bytes",
    "local_selection_errors",
    "http_failures",
    "response_validation_failures",
    "transport_failures",
];

impl Ranges {
    pub(crate) fn read(path: &Path, step: &str) -> Result<Vec<Self>, String> {
        let table = Table::read(path)?;
        let policy = [
            "schema_version",
            "engine_run_id",
            "step_id",
            "worker_id",
            "context_index",
        ];
        let rest = ["terminal", "size", "fixed_offset", "alignment", "overflow"];
        let rows = table.cells(&[&policy[..], &rest[..], &RANGE_COUNTS[..]].concat())?;
        let rows = rows.map(|cells| -> Result<Self, String> {
            if cells.text("schema_version") != "1" || cells.text("step_id") != step {
                return Err("it belongs to another step or schema".into());
            }
            if cells.text("overflow") != "false" {
                return Err("its counters have overflowed".into());
            }
            let mut counts = [0; RANGE_COUNTS.len()];
            for (count, name) in counts.iter_mut().zip(RANGE_COUNTS) {
                *count = cells.count(name)?;
            }
            let row = Self {
                run: cells.count("engine_run_id")?,
                worker: cells.text("worker_id").into(),
                context: cells.count("context_index")?,
                terminal: cells.text("terminal") == "true",
                size: cells.count("size")?,
                offset: match cells.text("fixed_offset") {
                    "" => None,
                    _ => Some(cells.count("fixed_offset")?),
                },
                alignment: cells.count("alignment")?,
                counts,
            };
            let [
                selected,
                accepted,
                failed,
                unattempted,
                unresolved,
                _,
                bytes,
                ..,
            ] = row.counts;
            let ended = [failed, unattempted, unresolved];
            let ended = ended
                .iter()
                .try_fold(accepted, |sum, n| sum.checked_add(*n));
            if accepted.checked_mul(row.size) != Some(bytes)
                || row.terminal && ended != Some(selected)
            {
                return Err("its counts do not add up".into());
            }
            Ok(row)
        });
        let rows = rows.collect::<Result<Vec<_>, _>>()?;
        if rows.is_empty() {
            return Err("it has no rows".into());
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn with<T>(text: &str, read: impl Fn(&Path) -> Result<T, String>) -> Result<T, String> {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.csv");
        fs::write(&path, text).unwrap();
        read(&path)
    }

    #[test]
    fn totals_of_old_engines_can_be_read() {
        let header = "OpType,CountSucc,CountFail,Size,TPAvg[op/s],BWAvg[MB/s],LatencyAvg[us],LatencyQ_0.5[us]";
        let rows = with(
            &format!("{header}\n\"PUT\",5,1,,2.5,0.5,1500,\n"),
            Totals::read,
        )
        .unwrap();
        let [row] = &rows[..] else { panic!("{rows:?}") };
        assert_eq!(
            (&*row.operation, row.succeeded, row.failed, row.bytes),
            ("CREATE", 5, 1, 0)
        );
        assert_eq!(
            (row.bandwidth, row.mean_latency, row.latency),
            (0.5, 1.5, 0.0)
        );
        for (text, error) in [
            ("", "it is empty"),
            (header, "it has no rows"),
            (
                "OpType,Size",
                "it has no column CountSucc, CountFail, TPAvg[op/s], LatencyAvg[us]",
            ),
            (
                &format!("{header}\nREAD,x,0,0,0,0,0,0"),
                "CountSucc has the value x",
            ),
            (
                &format!("{header}\nREAD,9223372036854775808,0,0,0,0,0,0"),
                "CountSucc has the value 9223372036854775808",
            ),
            (
                &format!("{header}\nREAD,1,0,0,NaN,0,0,0"),
                "TPAvg[op/s] has the value NaN",
            ),
        ] {
            assert_eq!(with(text, Totals::read).unwrap_err(), error);
        }
    }

    #[test]
    fn counts_of_ranges_add_up() {
        let names = ["schema_version,engine_run_id,step_id,worker_id,context_index,terminal,size,fixed_offset,alignment,overflow", &RANGE_COUNTS.join(",")].join(",");
        let read = |row: &str| with(&format!("{names}\n{row}\n"), |path| Ranges::read(path, "s"));
        let rows = read("1,7,s,0,0,true,10,,1,false,5,3,1,1,0,4,30,0,1,0,0").unwrap();
        assert_eq!(
            (rows[0].run, rows[0].offset, rows[0].counts[5]),
            (7, None, 4)
        );
        for (row, error) in [
            (
                "1,7,s,0,0,true,10,,1,false,6,3,1,1,0,4,30,0,1,0,0",
                "its counts do not add up",
            ),
            (
                "1,7,s,0,0,false,10,,1,false,6,3,1,1,0,4,31,0,1,0,0",
                "its counts do not add up",
            ),
            (
                "1,7,t,0,0,true,10,,1,false,5,3,1,1,0,4,30,0,1,0,0",
                "it belongs to another step or schema",
            ),
        ] {
            assert_eq!(read(row).unwrap_err(), error);
        }
    }
}
