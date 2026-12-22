//! Dedicated authenticated worker entry point. No scenario or CLI parsing.
use super::{PreparedStep, ValidatedStep, settings};
use spt_cluster::session::{Artifact, Finished, Prepared, StepInput};
use std::{
    fs::File,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tempfile::TempDir;

pub struct Participant {
    step: Option<PreparedStep>,
    root: TempDir,
    output: bool,
}

/// Validate the same settings as a local step, without consulting a profile
/// or evaluating an expression. Only the process chooses the result paths.
pub fn prepare(input: StepInput, stop: &AtomicBool) -> Option<Participant> {
    if stop.load(Ordering::Acquire) {
        return None;
    }
    let config = input.config;
    config.check_participant().ok()?;
    settings::verify(config.values(), true).ok()?;
    let op = settings::operation(config.values()).ok()?;
    let inventory = input
        .inventory
        .map(|data| data.prepare(&config, op))
        .transpose()
        .ok()?;
    let root = tempfile::Builder::new()
        .prefix("spt-step-")
        .tempdir_in("/tmp")
        .ok()?;
    let mut validated = ValidatedStep::resolved(
        &config,
        root.path().to_owned(),
        true,
        input.precondition,
        inventory,
    )
    .ok()?;
    if input.output {
        validated.output = Some(root.path().join("items.csv"));
    }
    let step = validated.open(true).ok()?;
    if stop.load(Ordering::Acquire) {
        return None;
    }
    Some(Participant {
        step,
        root,
        output: input.output,
    })
}

impl Prepared for Participant {
    fn execute(self, stop: &AtomicBool) -> Finished {
        self.run(stop).unwrap_or_else(|| Finished::new(false))
    }
}

impl Participant {
    fn run(self, stop: &AtomicBool) -> Option<Finished> {
        let Self { step, root, output } = self;
        let Some(step) = step else {
            let mut finished = Finished::new(true);
            if output {
                finished
                    .attach(Artifact::Items, tempfile::tempfile().ok()?)
                    .ok()?;
            }
            let mut evidence = tempfile::tempfile().ok()?;
            let idle = serde_json::json!({
                "selected":0, "attempted":0, "accepted":0, "failed":0,
                "unattempted":0, "unresolved":0, "in_custody":0,
                "terminally_reconciled":true, "stop":"Idle"
            });
            serde_json::to_writer(&mut evidence, &idle).ok()?;
            finished.attach(Artifact::Custody, evidence).ok()?;
            return Some(finished);
        };
        let directory = root.path().join("log").join(&step.id);
        let last = Arc::new(Mutex::new(None));
        let row = last.clone();
        let publish: spt_api::Publisher = Arc::new(move |value| *row.lock().unwrap() = Some(value));
        let success = step.execute(stop, &publish).is_ok();
        let mut result = Finished::new(success);
        if let Some(row) = last.lock().unwrap().take()
            && matches!(
                row["state"].as_str(),
                Some("COMPLETED" | "FAILED" | "STOPPED")
            )
        {
            let mut file = tempfile::tempfile().ok()?;
            serde_json::to_writer(&mut file, &row).ok()?;
            result.attach(Artifact::Terminal, file).ok()?;
        }
        for (kind, name) in [
            (Artifact::Custody, "custody.json"),
            (Artifact::Lifecycle, "operation.lifecycle.csv"),
            (Artifact::Build, "engine.build.json"),
            (Artifact::EventLoops, "event.loops.json"),
            (Artifact::Messages, "messages.log"),
            (Artifact::Errors, "errors.log"),
            (Artifact::Total, "metrics.total.csv"),
            (Artifact::Steady, "metrics.steady.total.csv"),
            (Artifact::Periodic, "metrics.csv"),
            (Artifact::Result, "result.xml"),
        ] {
            let optional = matches!(
                kind,
                Artifact::Total | Artifact::Steady | Artifact::Periodic | Artifact::Result
            );
            match File::open(directory.join(name)) {
                Ok(file) => result.attach(kind, file).ok()?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && (!success || optional) => {
                    continue;
                }
                Err(_) => return None,
            }
        }
        if output {
            result
                .attach(
                    Artifact::Items,
                    File::open(root.path().join("items.csv")).ok()?,
                )
                .ok()?;
        }
        // Unlink names before returning. Only the registered descriptors survive.
        root.close().ok()?;
        Some(result)
    }
}
