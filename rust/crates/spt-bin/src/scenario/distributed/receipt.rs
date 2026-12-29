//! Bind evidence to the authenticated session and the original step plan.
use super::custody::Counts;
use crate::artifacts::HEADER;
use serde_json::Value;
use spt_build_info::EngineBuildInfo;
use spt_cluster::{fleet::Evidence, session::Artifact};
use spt_core::Stop;
use spt_metrics::native::{Contribution, Measurement};
use std::{
    fs::File,
    io::{Read, Seek},
};

type Result<T> = std::result::Result<T, &'static str>;
const INVALID: &str = "inconsistent worker evidence";
const MISSING: &str = "missing worker evidence";

pub(super) struct Expected<'a> {
    pub paths: Option<&'a super::paths::Endpoints>,
    pub index: usize,
    pub run: i64,
    pub id: &'a str,
    pub op: spt_core::OpType,
    pub build: &'a EngineBuildInfo,
    pub idle: bool,
    pub output: bool,
}

pub(super) struct Receipt {
    pub paths: Option<Vec<u8>>,
    pub counts: Counts,
    pub custody: Value,
    pub measurement: Contribution,
    pub events: Option<Value>,
    pub state: &'static str,
}

fn file(evidence: &mut Evidence, kind: Artifact) -> Result<File> {
    evidence.files.remove(&kind).ok_or(MISSING)
}

fn json(evidence: &mut Evidence, kind: Artifact) -> Result<Value> {
    serde_json::from_reader(file(evidence, kind)?).map_err(|_| INVALID)
}

fn valid_contexts(events: &Value) -> bool {
    let Some(contexts) = events["contexts"].as_array() else {
        return false;
    };
    match contexts.as_slice() {
        [] => events["event_loops"] == 0,
        [s3] => {
            s3.as_object().is_some_and(|o| o.len() == 5)
                && s3["context_index"] == 0
                && s3["route"] == "s3"
                && s3["event_loops"] == events["event_loops"]
                && s3["event_loops"].as_u64().is_some_and(|n| n > 0)
                && matches!(s3["source"].as_str(), Some("configured" | "auto"))
                && (s3["driver_threads"].is_u64()
                    || s3["driver_threads"]
                        .as_str()
                        .is_some_and(|s| s.parse::<u64>().is_ok()))
        }
        _ => false,
    }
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
        match e.files.get_mut(&Artifact::Items) {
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
                if n != counts.accepted {
                    return Err(INVALID);
                }
            }
            None if !expected.output => {}
            _ => return Err(INVALID),
        }
        let paths = e.files.remove(&Artifact::NicPaths);
        if expected.idle {
            if !e.success || e.files.keys().any(|kind| *kind != Artifact::Items) {
                return Err(INVALID);
            }
            return Ok(Self {
                paths: super::paths::check(expected, paths, &counts, 0)?,
                counts,
                custody,
                measurement: Contribution::Idle,
                events: None,
                state: "COMPLETED",
            });
        }
        let build: EngineBuildInfo =
            serde_json::from_reader(file(e, Artifact::Build)?).map_err(|_| INVALID)?;
        let row = json(e, Artifact::Terminal)?;
        let events = json(e, Artifact::EventLoops)?;
        // A stalled size limit fails the worker even with reconciled successes.
        let stalled = custody["stop"] == Stop::NoByteProgress.name();
        let state = match row["state"].as_str() {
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
                        || counts.accepted == 0
                        || custody["terminally_reconciled"] == false) =>
            {
                "FAILED"
            }
            _ => return Err(INVALID),
        };
        let run_id = expected.run.to_string();
        if &build != expected.build
            || row["step_id"] != expected.id
            || row["run_id"].as_str() != Some(&run_id)
            || row["op_type"] != expected.op.as_str()
            || row["terminal"] != true
            || row["operations"]["success_count"] != counts.accepted
            || row["operations"]["failed_count"] != counts.failed
            || events["schema_version"] != 1
            || events["worker_id"] != "0"
            || events["engine_run_id"] != expected.run
            || events["step_id"] != expected.id
            || !events["hardware_threads"].as_u64().is_some_and(|n| n > 0)
            || events.as_object().is_none_or(|o| o.len() != 7)
            || !valid_contexts(&events)
            || (custody["stop"] == Stop::Cancelled.name() && state != "STOPPED")
            || (custody["stop"] == Stop::Error.name() && custody["terminally_reconciled"] == true)
        {
            return Err(INVALID);
        }
        let measurement = Measurement::read(
            file(e, Artifact::Statistics)?,
            counts.accepted,
            counts.failed,
        )?;
        measurement.check_terminal(&row)?;
        let receipt = Self {
            paths: super::paths::check(
                expected,
                paths,
                &counts,
                row["bandwidth"]["bytes_total"].as_u64().ok_or(INVALID)?,
            )?,
            counts,
            custody,
            measurement: Contribution::Measured(measurement),
            events: Some(events),
            state,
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
