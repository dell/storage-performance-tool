//! Bind evidence to the authenticated session and the original step plan.
use super::{
    Load, counted,
    custody::{Counts, End},
    deletes::{Deletion, Removed},
    paths::Moved,
    ranges,
};
use crate::{
    artifacts::{HEADER, event_route, event_source},
    driver::{
        integrity::{Proof, Settings},
        paths::{Planned, evidence::Requests},
    },
};
use serde_json::Value;
use spt_build_info::EngineBuildInfo;
use spt_cluster::{fleet::Evidence, session::Artifact};
use spt_core::{OpType, Stop};
use spt_metrics::native::{Contribution, Measurement};
use spt_results::DriverStats;
use std::{
    fs::File,
    io::{Read, Seek},
};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "inconsistent worker evidence";
const MISSING: &str = "missing worker evidence";

pub(super) struct Expected<'a> {
    pub index: usize,
    pub run: i64,
    pub id: &'a str,
    pub loads: &'a [Load],
    pub build: &'a EngineBuildInfo,
    pub idle: bool,
    /// Only for a step in metadata mode.
    pub integrity: Option<&'a Settings>,
    /// Only for a step that deletes what a manifest lists.
    pub deletes: Option<&'a Deletion>,
    /// No worker did its work, since one of them misses an object.
    pub withheld: bool,
}

impl Expected<'_> {
    /// The NICs that the worker uses for a load.
    pub fn paths(&self, load: usize) -> Option<&Planned> {
        self.loads[load].paths[self.index].as_ref()
    }

    /// Whether the worker lists the objects of any load.
    fn lists(&self) -> bool {
        self.loads.iter().any(|load| load.output.is_some())
    }
}

pub(super) struct Receipt {
    pub paths: Option<Vec<u8>>,
    pub counts: Counts,
    /// Of each load, unless the worker had nothing to do.
    pub loads: Vec<Counts>,
    /// The objects that it lists for each load.
    pub kept: Vec<u64>,
    pub custody: Value,
    pub measurement: Contribution,
    pub events: Option<Value>,
    pub state: &'static str,
    /// A size limit got no closer, and so the worker has failed.
    pub stalled: bool,
    /// The listing ended without some of the names, and so has failed.
    pub gap: bool,
    pub proof: Proof,
    pub corrupt: u64,
    /// The rows of the loads that read ranges, with the number of the worker.
    pub ranges: String,
    pub removed: Option<Removed>,
    /// What its driver has counted, for each row.
    pub counted: Vec<Option<DriverStats>>,
}

fn file(evidence: &mut Evidence, kind: Artifact) -> Result<File> {
    evidence.files.remove(&kind).ok_or(MISSING)
}

fn json(evidence: &mut Evidence, kind: Artifact) -> Result<Value> {
    serde_json::from_reader(file(evidence, kind)?).map_err(|_| INVALID)
}

/// Each load with an S3 client has a context with its place in the step.
fn valid_contexts(events: &Value, expected: &Expected<'_>) -> bool {
    let Some(contexts) = events["contexts"].as_array() else {
        return false;
    };
    let mut next = 0;
    let mut total = 0u64;
    contexts.iter().all(|s3| {
        let index = s3["context_index"].as_u64().unwrap_or(u64::MAX);
        let loops = s3["event_loops"].as_u64().unwrap_or_default();
        let valid = s3.as_object().is_some_and(|o| o.len() == 5)
            && (next..expected.loads.len() as u64).contains(&index)
            && s3["route"] == event_route(expected.paths(index as usize).is_some())
            && loops > 0
            && s3["driver_threads"]
                .as_u64()
                .is_some_and(|n| s3["source"] == event_source(n));
        next = index.saturating_add(1);
        total = total.saturating_add(loops);
        valid
    }) && events["event_loops"] == total
}

/// Whether a worker's list of finished items has a row for each of `rows`.
fn check_items(expected: &Expected<'_>, e: &mut Evidence, rows: u64) -> Result<()> {
    let n = match e.files.get_mut(&Artifact::Items) {
        // An idle worker has no rows and not even a header.
        Some(items) if expected.lists() && expected.integrity.is_some() => {
            if expected.idle {
                items.metadata().map_err(|_| INVALID)?.len()
            } else {
                Proof::count(items).map_err(|_| INVALID)?
            }
        }
        Some(items) if expected.lists() => {
            let source = items.try_clone().map_err(|_| INVALID)?;
            let n = spt_data::visit_inventory(source, |_, line| {
                if !line.ends_with(b"\n") {
                    return Err(INVALID.to_string());
                }
                Ok(())
            })
            .map_err(|_| INVALID)?;
            items.rewind().map_err(|_| INVALID)?;
            n
        }
        None if !expected.lists() => return Ok(()),
        _ => return Err(INVALID),
    };
    if n == rows { Ok(()) } else { Err(INVALID) }
}

/// The sum of a count over the terminal rows of a step.
fn sum<'a>(rows: impl IntoIterator<Item = &'a Value>, count: &str) -> Result<u64> {
    rows.into_iter().try_fold(0u64, |sum, row| {
        let n = row.pointer(count).and_then(Value::as_u64);
        sum.checked_add(n.ok_or(INVALID)?).ok_or(INVALID)
    })
}

fn sum_up(counts: &[u64]) -> Result<u64> {
    let mut counts = counts.iter();
    counts
        .try_fold(0u64, |sum, n| sum.checked_add(*n))
        .ok_or(INVALID)
}

impl Receipt {
    pub fn read(expected: &Expected<'_>, e: &mut Evidence) -> Result<Self> {
        let custody = json(e, Artifact::Custody)?;
        let n = expected.loads.len();
        let (counts, loads) = Counts::of_step(&custody, n, expected.idle)?;
        let end = End::read(&custody)?;
        let op = expected.loads[0].op;
        // Such a step has no other load.
        if counts.found.is_some() != (op == OpType::List) {
            return Err(INVALID);
        }
        let succeeded = counts.succeeded().ok_or(INVALID)?;
        let paths = e.files.remove(&Artifact::NicPaths);
        if expected.idle {
            check_items(expected, e, 0)?;
            if !e.success || e.files.keys().any(|kind| *kind != Artifact::Items) {
                return Err(INVALID);
            }
            return Ok(Self {
                ranges: ranges::idle(expected),
                paths: super::paths::check(expected, paths, &vec![Moved::default(); n])?,
                counts,
                loads,
                kept: vec![0; n],
                custody,
                measurement: Contribution::Idle,
                events: None,
                state: "COMPLETED",
                stalled: false,
                gap: false,
                proof: Proof::default(),
                corrupt: 0,
                removed: Removed::idle(expected),
                counted: Vec::new(),
            });
        }
        let build: EngineBuildInfo =
            serde_json::from_reader(file(e, Artifact::Build)?).map_err(|_| INVALID)?;
        let row = json(e, Artifact::Terminal)?;
        let events = json(e, Artifact::EventLoops)?;
        // A stalled size limit fails the worker even with reconciled successes.
        let mut stops = custody["loads"].as_array().into_iter().flatten();
        let stalled = |custody: &Value| custody["stop"] == Stop::NoByteProgress.name();
        let stalled = stalled(&custody) || stops.any(stalled);
        let rows = super::super::rows(&row);
        let planned = expected.loads.iter().flat_map(|load| {
            let ops = load.ops.iter();
            ops.map(move |op| (&*load.id, *op))
        });
        let (ids, ops): (Vec<_>, Vec<_>) = planned.unzip();
        let state = &rows.first().ok_or(INVALID)?["state"];
        // The worker's log says why. Lost lines make a step fail as well, and hide
        // nothing that it knows of. Only a listing that selects objects has to
        // come to its end.
        let cut_short = custody["stop"] == Stop::Script.name();
        let known = counts.found.is_some_and(|found| found.gap);
        let ended = custody["stop"] == Stop::Exhausted.name() && counts.accepted > 0;
        let gap = op == OpType::List
            && state == "FAILED"
            && (known || cut_short && expected.integrity.is_some() || ended && !counts.lost)
            && end.terminal;
        // Only the controller judges what became of the objects.
        let removes = expected.deletes.is_some();
        let withheld = expected.withheld && counts.selected == 0;
        let state = match state.as_str() {
            Some("COMPLETED")
                if e.success
                    && !stalled
                    && !counts.lost
                    && !expected.withheld
                    && (counts.accepted > 0 || removes || cut_short && counts.failed == 0)
                    && end.reconciled =>
            {
                "COMPLETED"
            }
            Some("STOPPED") if !e.success => "STOPPED",
            Some("FAILED")
                if !e.success
                    && (stalled
                        || gap
                        || removes
                        || counts.lost
                        || counts.accepted == 0
                        || !end.reconciled) =>
            {
                "FAILED"
            }
            _ => return Err(INVALID),
        };
        let run_id = expected.run.to_string();
        if &build != expected.build
            || rows.len() != ids.len()
            || rows.iter().zip(ids).any(|(row, id)| {
                row["step_id"] != id
                    || row["run_id"].as_str() != Some(&run_id)
                    || row["terminal"] != true
                    || row["state"] != state
            })
            || events["schema_version"] != 1
            || events["worker_id"] != "0"
            || events["engine_run_id"] != expected.run
            || events["step_id"] != expected.id
            || !events["hardware_threads"].as_u64().is_some_and(|n| n > 0)
            || events.as_object().is_none_or(|o| o.len() != 7)
            || !valid_contexts(&events, expected)
            || (custody["stop"] == Stop::Cancelled.name() && state != "STOPPED")
            || (custody["stop"] == Stop::Error.name() && end.reconciled && !withheld)
        {
            return Err(INVALID);
        }
        let measurement =
            Measurement::read(file(e, Artifact::Statistics)?, succeeded, counts.failed)?;
        measurement.check_terminal(rows, &ops)?;
        let drivers = (0..n).map(|i| {
            let rdma = expected.paths(i).is_some_and(|paths| paths.rdma.is_some());
            (rdma, expected.loads[i].ops.len())
        });
        let counted = counted::read(rows, drivers).ok_or(INVALID)?;
        let mut moved = Vec::with_capacity(n);
        let mut kept = Vec::with_capacity(n);
        let mut others = rows;
        for (i, (load, counts)) in expected.loads.iter().zip(&loads).enumerate() {
            let bound = expected.paths(i).is_some();
            let (cells, retries) = (load.cells && bound, load.retries && bound);
            let (rows, rest) = others.split_at(load.ops.len());
            others = rest;
            let of = |wanted: &'static [OpType]| {
                let rows = rows.iter().zip(&load.ops);
                let rows = rows.filter(move |(_, op)| wanted.contains(op));
                sum(rows.map(|(row, _)| row), "/operations/success_count")
            };
            let proper = match &counts.requests {
                // Each operation that succeeds has a request with data.
                Some(of) if cells => [of.succeeded, of.payloads] == [counts.accepted; 2],
                // All others have failed.
                Some(of) if retries => of.succeeded == counts.accepted,
                Some(_) => load.splits,
                None => !cells && !retries,
            };
            if !proper {
                return Err(INVALID);
            }
            let once = load.output.is_some() && load.once && expected.integrity.is_none();
            if counts.listed.is_some() != once
                || Some(sum(rows, "/operations/success_count")?) != counts.succeeded()
                || sum(rows, "/operations/failed_count")? != counts.failed
            {
                return Err(INVALID);
            }
            moved.push(Moved {
                counts: counts.clone(),
                bytes: sum(rows, "/bandwidth/bytes_total")?,
                // Nothing else has a payload.
                payloads: match &counts.requests {
                    Some(requests) => requests.payloads,
                    None => of(&[OpType::Create, OpType::Read])?,
                },
                requests: counts.requests.map(|requests| match (cells, retries) {
                    (true, true) => Requests::Repeated(requests.failed),
                    (true, false) => Requests::Single(requests.failed),
                    (false, true) => Requests::Retried(requests.failed),
                    (false, false) => Requests::Parts(requests),
                }),
            });
            kept.push(match &load.output {
                None => 0,
                // Of a mixed step, only the objects that it created leave a row.
                Some(_) if load.ops.len() > 1 => of(&[OpType::Create])?,
                Some(_) => counts.rows(),
            });
        }
        check_items(expected, e, sum_up(&kept)?)?;
        let ranges = e.files.remove(&Artifact::RangeRead);
        let ranges = ranges::check(expected, ranges, &custody, &mut moved)?;
        let kinds = [Artifact::DeleteJournal, Artifact::DeleteMarks];
        let files = kinds.map(|kind| e.files.remove(&kind));
        let removed = Removed::check(expected, files, &counts, &custody["stop"])?;
        if let Some(removed) = &removed {
            moved[0].requests = Some(Requests::Repeated(removed.done.attempts));
        }
        let mut proof = Proof {
            rows: None,
            failures: e.files.remove(&Artifact::IntegrityFailures),
            performance: e.files.remove(&Artifact::IntegrityPerformance),
        };
        let corrupt = sum(rows, "/operations/corrupt_count")?;
        if let Some(settings) = expected.integrity {
            proof
                .check(
                    settings,
                    op,
                    [counts.accepted, counts.failed, corrupt],
                    end.terminal,
                )
                .map_err(|_| INVALID)?;
            if expected.lists() {
                proof.rows = Some(file(e, Artifact::Items)?);
            }
        } else if corrupt > 0 || proof.failures.is_some() || proof.performance.is_some() {
            return Err(INVALID);
        }
        let receipt = Self {
            ranges,
            proof,
            corrupt,
            paths: super::paths::check(expected, paths, &moved)?,
            counts,
            loads,
            kept,
            custody,
            measurement: Contribution::Measured(measurement),
            events: Some(events),
            state,
            stalled,
            gap,
            removed,
            counted,
        };
        let mut lifecycle = String::new();
        file(e, Artifact::Lifecycle)?
            .take(4096)
            .read_to_string(&mut lifecycle)
            .map_err(|_| INVALID)?;
        if lifecycle != format!("{HEADER}\n{}", receipt.lifecycle(expected, 0)) {
            return Err(INVALID);
        }
        Ok(receipt)
    }

    /// The row of this worker, if it is at `index`.
    pub fn lifecycle(&self, expected: &Expected<'_>, index: usize) -> String {
        let c = &self.counts;
        let (run, id, contexts) = (expected.run, expected.id, expected.loads.len());
        let terminal = &self.custody["terminally_reconciled"];
        format!(
            "1,{run},{id},{index},{contexts},{terminal},{},{},{},{},{},{},0,0,0\n",
            c.selected,
            c.accepted,
            c.failed,
            c.unattempted,
            c.unresolved,
            c.accepted + c.failed
        )
    }
}
