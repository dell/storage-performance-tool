//! Dedicated authenticated worker entry point. No scenario or CLI parsing.
use super::{
    PreparedStep, Received, Resolved, Share, StepError, ValidatedStep, driver, integrity, listing,
    settings,
};
use crate::driver::{buckets, split, tables};
use spt_cluster::{
    inventory::Inventory,
    session::{Artifact, Finished, Prepared, Progress, SETUP_LIMIT, StepInput},
};
use spt_core::{
    OpType, StepKind,
    trace::{TIMING, TRACE},
};
use spt_engine::Control;
use spt_integrity::tables::{FAILURES, PERFORMANCE};
use std::{
    fs::File,
    io::{self, Seek, SeekFrom, Write},
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tempfile::TempDir;

pub struct Participant {
    step: Option<PreparedStep>,
    idle_paths: Option<File>,
    root: TempDir,
    /// Whether the controller wants the finished objects of each load.
    outputs: Vec<bool>,
    progress: Progress,
    /// Of the steps at the same time, on the first processors.
    taken: usize,
}

const STOPPED: &str = "the worker was stopped";
const INVALID: &str = "the worker got a step that it cannot run";

/// Prepare the step, or say in `report` why there is none.
pub fn prepare(
    input: StepInput,
    stop: &AtomicBool,
    workspace: &Path,
    report: &Mutex<Vec<u8>>,
) -> Option<Participant> {
    let prepared = resolve(input, stop, workspace);
    prepared
        .map_err(|reason| {
            *report.lock().unwrap() = buckets::Report::rejection(reason).encode(SETUP_LIMIT);
        })
        .ok()
}

/// Validate the same settings as a local step, without consulting a profile
/// or evaluating an expression. Only the process chooses the result paths.
fn resolve(input: StepInput, stop: &AtomicBool, workspace: &Path) -> Result<Participant, String> {
    let stopped = || stop.load(Ordering::Acquire);
    if stopped() {
        return Err(STOPPED.into());
    }
    let (kind, idle, taken) = (input.kind, input.idle(), input.taken);
    if !kind.allows(input.loads.len()) {
        return Err(INVALID.into());
    }
    let mut configs = Vec::with_capacity(input.loads.len());
    let mut received = Vec::with_capacity(input.loads.len());
    let mut outputs = Vec::with_capacity(input.loads.len());
    for load in input.loads {
        let config = load.config;
        config.check_participant()?;
        settings::verify(config.values(), true)?;
        let op = settings::operation(config.values(), kind)?;
        let canonical = integrity::Settings::parse(config.values(), op, kind)?.is_some();
        let prepare = |data: Option<Inventory>| {
            data.map(|data| match kind {
                StepKind::Mixed => data.prepare_until(&config, OpType::Read, stop),
                _ if canonical => data.prepare_manifest(&config, op, stop),
                _ => data.prepare_until(&config, op, stop),
            })
            .transpose()
            .map_err(|e| StepError::from(e).message())
        };
        received.push(Received {
            items: prepare(load.inventory)?,
            deletes: prepare(load.deletes)?,
            listed: load.output,
        });
        outputs.push(load.output);
        configs.push(config);
    }
    let root = tempfile::Builder::new()
        .prefix("spt-step-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(workspace)
        .map_err(|_| "cannot create the directory of the step")?;
    let resolved = Resolved::received(kind, configs).ok_or(INVALID)?;
    let run = resolved.config.values()["run"]["id"]
        .as_i64()
        .ok_or(INVALID)?;
    let home = root.path().to_owned();
    let mut validated =
        ValidatedStep::resolved(&resolved, home, true, received).map_err(StepError::message)?;
    // An empty shard has no object from which to infer a bucket. It
    // still has to resolve and bind every path before voting Prepared.
    let mut bound = Vec::new();
    for (i, load) in validated.loads.iter_mut().enumerate().filter(|_| idle) {
        if let Some(target) = load.target.take()
            && let Some(paths) = target
                .idle_paths(&mut load.limits, &stopped)
                .map_err(StepError::message)?
        {
            bound.push((i, paths));
        }
    }
    let idle_paths = (!bound.is_empty())
        .then(|| driver::paths::evidence::idle(run, &validated.id, &bound))
        .transpose()
        .map_err(|_| "cannot write the paths of an idle worker")?;
    let step = validated.open(true, &stopped).map_err(StepError::message)?;
    if idle != step.is_none() {
        return Err(INVALID.into());
    }
    if stopped() {
        return Err(STOPPED.into());
    }
    Ok(Participant {
        step,
        idle_paths,
        root,
        outputs,
        progress: Progress::default(),
        taken,
    })
}

impl Prepared for Participant {
    fn setup(mut self, provision: bool, stop: &AtomicBool, report: &mut Vec<u8>) -> Option<Self> {
        let targets = self.step.iter_mut().flat_map(PreparedStep::targets);
        let found = driver::check(targets.collect(), provision, stop).ok()?;
        let ready = found.refusal.is_none();
        *report = found.encode(SETUP_LIMIT);
        ready.then_some(self)
    }

    fn adjust(mut self, stop: &AtomicBool, report: &mut Vec<u8>) -> Option<Self> {
        let mut changed = driver::buckets::Report::default();
        let targets = self.step.iter_mut().flat_map(PreparedStep::targets);
        let done = driver::adjust(targets.collect(), stop, &mut changed);
        *report = changed.encode(SETUP_LIMIT);
        done.ok()?;
        Some(self)
    }

    fn validate(mut self, stop: &AtomicBool) -> Option<Self> {
        if let Some(step) = &mut self.step {
            step.validate(stop).ok()?;
        }
        Some(self)
    }

    fn missing(&self) -> u64 {
        self.step.as_ref().map_or(0, PreparedStep::missing)
    }

    fn progress(&self) -> Option<Progress> {
        Some(self.progress.clone())
    }

    fn operation_wait(&self) -> Option<u64> {
        let loads = &self.step.as_ref()?.loads;
        loads.iter().map(|load| load.limits.drain.as_secs()).max()
    }

    fn execute(self, stop: &AtomicBool) -> Finished {
        self.run(stop, false)
            .unwrap_or_else(|| Finished::new(false))
    }

    fn withhold(self, stop: &AtomicBool) -> Finished {
        self.run(stop, true).unwrap_or_else(|| Finished::new(false))
    }
}

impl Participant {
    fn run(self, stop: &AtomicBool, withheld: bool) -> Option<Finished> {
        let Self {
            step,
            idle_paths,
            root,
            outputs,
            progress,
            taken,
        } = self;
        let Some(step) = step else {
            let mut finished = Finished::new(true);
            if let Some(file) = idle_paths {
                finished.attach(Artifact::NicPaths, file).ok()?;
            }
            if outputs.contains(&true) {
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
        let targets = step.loads.iter().filter_map(|load| load.target.as_ref());
        let bound = targets.into_iter().any(|target| target.paths.is_some());
        let directory = root.path().join("log").join(&step.id);
        let last = Arc::new(Mutex::new(None));
        let row = last.clone();
        let publish: spt_api::Publisher = Arc::new(move |value| *row.lock().unwrap() = Some(value));
        let mut statistics = tempfile::tempfile().ok()?;
        let mut buckets = tempfile::tempfile().ok()?;
        let files = outputs.iter().map(|wanted| {
            let file = wanted.then(|| tempfile::tempfile_in(root.path()));
            file.transpose()
        });
        let items: Vec<Option<File>> = files.collect::<Result<_, _>>().ok()?;
        let copies = items.iter().map(|file| {
            let copy = file.as_ref().map(File::try_clone);
            copy.transpose()
        });
        let mut deletes = None;
        let told = progress.clone();
        let control = Control {
            cancel: stop,
            signals: told.signals(),
            taken,
        };
        let share = Share {
            statistics: &mut statistics,
            buckets: &mut buckets,
            items: copies.collect::<Result<_, _>>().ok()?,
            progress,
            deletes: &mut deletes,
            withheld,
        };
        let outcome = step.execute_share(control, &publish, Some(share));
        let success = outcome.is_ok();
        // Only expose known local diagnoses. Storage errors and peer text
        // may contain private data and must never be copied verbatim.
        let failure = outcome.as_ref().err().map(String::as_str);
        let reason = match failure {
            Some("cannot write integrity evidence") => Some("Cannot write integrity evidence."),
            Some(
                known @ (driver::paths::CLEANUP
                | listing::UNREAD
                | listing::LEFT_OUT
                | super::CUT_SHORT
                | spt_data::UNLISTABLE),
            ) => Some(known),
            _ => None,
        };
        if let Some(reason) = reason {
            let mut errors = File::options()
                .append(true)
                .open(directory.join("errors.log"))
                .ok()?;
            writeln!(errors, "{reason}").ok()?;
        }
        let mut result = Finished::new(success);
        if bound {
            result
                .attach(
                    Artifact::NicPaths,
                    File::open(directory.join("nic.paths.csv")).ok()?,
                )
                .ok()?;
        }
        if statistics.metadata().ok()?.len() > 0 {
            result.attach(Artifact::Statistics, statistics).ok()?;
        }
        if buckets.metadata().ok()?.len() > 0 {
            result.attach(Artifact::Buckets, buckets).ok()?;
        }
        if let Some([journal, marks]) = deletes {
            result.attach(Artifact::DeleteJournal, journal).ok()?;
            result.attach(Artifact::DeleteMarks, marks).ok()?;
        }
        if let Some(row) = last.lock().unwrap().take()
            && matches!(
                super::rows(&row)[0]["state"].as_str(),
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
            (Artifact::IntegrityFailures, FAILURES),
            (Artifact::IntegrityPerformance, PERFORMANCE),
            (Artifact::RangeRead, "range.read.csv"),
            (Artifact::Multipart, split::PARTS),
            (Artifact::MultipartLifecycle, split::LIFECYCLE),
            (Artifact::Tables, tables::METRICS),
            (Artifact::OpTrace, TRACE),
            (Artifact::Timing, TIMING),
        ] {
            // The controller knows which integrity evidence it needs.
            let optional = matches!(
                kind,
                Artifact::Total
                    | Artifact::Steady
                    | Artifact::Periodic
                    | Artifact::Result
                    | Artifact::IntegrityFailures
                    | Artifact::IntegrityPerformance
                    | Artifact::RangeRead
                    | Artifact::Multipart
                    | Artifact::MultipartLifecycle
                    | Artifact::Tables
                    | Artifact::OpTrace
                    | Artifact::Timing
            );
            match File::open(directory.join(name)) {
                Ok(file) => result.attach(kind, file).ok()?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && (!success || optional) => {
                    continue;
                }
                Err(_) => return None,
            }
        }
        // One list after the other. The controller knows how long each is.
        let mut lists = items.into_iter().flatten();
        if let Some(mut items) = lists.next() {
            for mut list in lists {
                items.seek(SeekFrom::End(0)).ok()?;
                list.rewind().ok()?;
                io::copy(&mut list, &mut items).ok()?;
            }
            result.attach(Artifact::Items, items).ok()?;
        }
        // Unlink names before returning. Only the registered descriptors survive.
        root.close().ok()?;
        Some(result)
    }
}
