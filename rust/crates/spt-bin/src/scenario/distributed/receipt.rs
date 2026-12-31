//! Bind evidence to the authenticated session and the original step plan.
use super::custody::Counts;
use crate::{
    artifacts::{HEADER, event_route, event_source},
    driver::{
        integrity::{Proof, Settings},
        paths::Planned,
    },
};
use serde_json::Value;
use spt_build_info::EngineBuildInfo;
use spt_cluster::{fleet::Evidence, session::Artifact};
use spt_core::{OpType, Stop};
use spt_metrics::native::{Contribution, Measurement};
use std::{
    fs::File,
    io::{Read, Seek},
};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "inconsistent worker evidence";
const MISSING: &str = "missing worker evidence";

pub(super) struct Expected<'a> {
    pub paths: Option<&'a Planned>,
    pub index: usize,
    pub run: i64,
    pub id: &'a str,
    pub op: OpType,
    /// What the step measures. A mixed step has several.
    pub ops: &'a [OpType],
    pub build: &'a EngineBuildInfo,
    pub idle: bool,
    pub output: bool,
    /// Only for a step in metadata mode.
    pub integrity: Option<&'a Settings>,
}

pub(super) struct Receipt {
    pub paths: Option<Vec<u8>>,
    pub counts: Counts,
    pub custody: Value,
    pub measurement: Contribution,
    pub events: Option<Value>,
    pub state: &'static str,
    /// The listing ended without some of the names, and so has failed.
    pub gap: bool,
    pub proof: Proof,
    pub corrupt: u64,
}

fn file(evidence: &mut Evidence, kind: Artifact) -> Result<File> {
    evidence.files.remove(&kind).ok_or(MISSING)
}

fn json(evidence: &mut Evidence, kind: Artifact) -> Result<Value> {
    serde_json::from_reader(file(evidence, kind)?).map_err(|_| INVALID)
}

fn valid_contexts(events: &Value, bound: bool) -> bool {
    let Some(contexts) = events["contexts"].as_array() else {
        return false;
    };
    match contexts.as_slice() {
        [] => events["event_loops"] == 0,
        [s3] => {
            s3.as_object().is_some_and(|o| o.len() == 5)
                && s3["context_index"] == 0
                && s3["route"] == event_route(bound)
                && s3["event_loops"] == events["event_loops"]
                && s3["event_loops"].as_u64().is_some_and(|n| n > 0)
                && s3["driver_threads"]
                    .as_u64()
                    .is_some_and(|n| s3["source"] == event_source(n))
        }
        _ => false,
    }
}

/// Whether a worker's list of finished items has a row for each of `rows`.
fn check_items(expected: &Expected<'_>, e: &mut Evidence, rows: u64) -> Result<()> {
    let n = match e.files.get_mut(&Artifact::Items) {
        // An idle worker has no rows and not even a header.
        Some(items) if expected.output && expected.integrity.is_some() => {
            if expected.idle {
                items.metadata().map_err(|_| INVALID)?.len()
            } else {
                Proof::count(items).map_err(|_| INVALID)?
            }
        }
        Some(items) if expected.output => {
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
        None if !expected.output => return Ok(()),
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

impl Receipt {
    pub fn read(expected: &Expected<'_>, e: &mut Evidence) -> Result<Self> {
        let custody = json(e, Artifact::Custody)?;
        let counts = Counts::read(&custody, expected.idle)?;
        if custody
            != counts.json(
                custody["terminally_reconciled"] == true,
                custody["stop"].as_str().ok_or(INVALID)?,
            )
        {
            return Err(INVALID);
        }
        if counts.found.is_some() != (expected.op == OpType::List) {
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
                paths: super::paths::check(expected, paths, &counts, [0; 2])?,
                counts,
                custody,
                measurement: Contribution::Idle,
                events: None,
                state: "COMPLETED",
                gap: false,
                proof: Proof::default(),
                corrupt: 0,
            });
        }
        let build: EngineBuildInfo =
            serde_json::from_reader(file(e, Artifact::Build)?).map_err(|_| INVALID)?;
        let row = json(e, Artifact::Terminal)?;
        let events = json(e, Artifact::EventLoops)?;
        // A stalled size limit fails the worker even with reconciled successes.
        let stalled = custody["stop"] == Stop::NoByteProgress.name();
        let rows = super::rows(&row);
        let of = |wanted: &'static [OpType]| {
            let rows = rows.iter().zip(expected.ops);
            rows.filter(move |(_, op)| wanted.contains(op))
                .map(|(row, _)| row)
        };
        let state = &rows.first().ok_or(INVALID)?["state"];
        // The worker's log says why.
        let gap = expected.ops == [OpType::List]
            && state == "FAILED"
            && custody["stop"] == Stop::Exhausted.name()
            && counts.accepted > 0
            && custody["terminally_reconciled"] == true;
        let state = match state.as_str() {
            Some("COMPLETED")
                if e.success
                    && !stalled
                    && counts.accepted > 0
                    && custody["terminally_reconciled"] == true =>
            {
                "COMPLETED"
            }
            Some("STOPPED") if !e.success => "STOPPED",
            Some("FAILED")
                if !e.success
                    && (stalled
                        || gap
                        || counts.accepted == 0
                        || custody["terminally_reconciled"] == false) =>
            {
                "FAILED"
            }
            _ => return Err(INVALID),
        };
        let run_id = expected.run.to_string();
        if &build != expected.build
            || rows.iter().any(|row| {
                row["step_id"] != expected.id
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
            || !valid_contexts(&events, expected.paths.is_some())
            || (custody["stop"] == Stop::Cancelled.name() && state != "STOPPED")
            || (custody["stop"] == Stop::Error.name() && custody["terminally_reconciled"] == true)
        {
            return Err(INVALID);
        }
        let measurement =
            Measurement::read(file(e, Artifact::Statistics)?, succeeded, counts.failed)?;
        measurement.check_terminal(rows, expected.ops)?;
        // Of a mixed step, only the objects that it created leave a row.
        let left = if expected.ops.len() > 1 {
            sum(of(&[OpType::Create]), "/operations/success_count")?
        } else {
            counts.rows()
        };
        check_items(expected, e, left)?;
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
                    expected.op,
                    [counts.accepted, counts.failed, corrupt],
                    custody["terminally_reconciled"] == true,
                )
                .map_err(|_| INVALID)?;
            if expected.output {
                proof.rows = Some(file(e, Artifact::Items)?);
            }
        } else if corrupt > 0 || proof.failures.is_some() || proof.performance.is_some() {
            return Err(INVALID);
        }
        let receipt = Self {
            proof,
            corrupt,
            paths: super::paths::check(
                expected,
                paths,
                &counts,
                [
                    sum(rows, "/bandwidth/bytes_total")?,
                    // Nothing else has a payload.
                    sum(
                        of(&[OpType::Create, OpType::Read]),
                        "/operations/success_count",
                    )?,
                ],
            )?,
            counts,
            custody,
            measurement: Contribution::Measured(measurement),
            events: Some(events),
            state,
            gap,
        };
        let mut lifecycle = String::new();
        file(e, Artifact::Lifecycle)?
            .take(4096)
            .read_to_string(&mut lifecycle)
            .map_err(|_| INVALID)?;
        if lifecycle
            != format!(
                "{HEADER}\n{}",
                receipt.lifecycle(expected.run, expected.id, 0)
            )
        {
            return Err(INVALID);
        }
        Ok(receipt)
    }

    pub fn lifecycle(&self, run: i64, id: &str, index: usize) -> String {
        let c = &self.counts;
        let terminal = &self.custody["terminally_reconciled"];
        format!(
            "1,{run},{id},{index},1,{terminal},{},{},{},{},{},{},0,0,0\n",
            c.selected,
            c.accepted,
            c.failed,
            c.unattempted,
            c.unresolved,
            c.accepted + c.failed
        )
    }
}
