//! Dedicated authenticated worker entry point. No scenario or CLI parsing.
use super::{
    PreparedStep, Received, Resolved, Share, ValidatedStep, driver, integrity, listing, settings,
};
use crate::driver::buckets;
use spt_cluster::{
    inventory::Inventory,
    session::{Artifact, Finished, Prepared, Progress, SETUP_LIMIT, StepInput},
};
use spt_core::{OpType, StepKind};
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
}

/// Validate the same settings as a local step, without consulting a profile
/// or evaluating an expression. Only the process chooses the result paths.
pub fn prepare(input: StepInput, stop: &AtomicBool, workspace: &Path) -> Option<Participant> {
    if stop.load(Ordering::Acquire) {
        return None;
    }
    let (kind, idle) = (input.kind, input.idle());
    if !kind.allows(input.loads.len()) {
        return None;
    }
    let mut configs = Vec::with_capacity(input.loads.len());
    let mut received = Vec::with_capacity(input.loads.len());
    let mut outputs = Vec::with_capacity(input.loads.len());
    for load in input.loads {
        let config = load.config;
        config.check_participant().ok()?;
        settings::verify(config.values(), true, kind).ok()?;
        let op = settings::operation(config.values(), kind).ok()?;
        let canonical = integrity::Settings::parse(config.values(), op, kind)
            .ok()?
            .is_some();
        let prepare = |data: Option<Inventory>| {
            data.map(|data| match kind {
                StepKind::Mixed => data.prepare_until(&config, OpType::Read, stop),
                _ if canonical => data.prepare_manifest(&config, op, stop),
                _ => data.prepare_until(&config, op, stop),
            })
            .transpose()
            .ok()
        };
        received.push(Received {
            items: prepare(load.inventory)?,
            deletes: prepare(load.deletes)?,
        });
        outputs.push(load.output);
        configs.push(config);
    }
    let root = tempfile::Builder::new()
        .prefix("spt-step-")
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(workspace)
        .ok()?;
    let resolved = Resolved::received(kind, configs)?;
    let run = resolved.config.values()["run"]["id"].as_i64()?;
    let home = root.path().to_owned();
    let mut validated = ValidatedStep::resolved(&resolved, home, true, received).ok()?;
    // An empty shard has no object from which to infer a bucket. It
    // still has to resolve and bind every path before voting Prepared.
    let mut bound = Vec::new();
    for (i, load) in validated.loads.iter_mut().enumerate().filter(|_| idle) {
        if let Some(target) = load.target.take()
            && let Some(paths) = target
                .idle_paths(&mut load.limits, &|| stop.load(Ordering::Acquire))
                .ok()?
        {
            bound.push((i, paths));
        }
    }
    let idle_paths = (!bound.is_empty())
        .then(|| driver::paths::evidence::idle(run, &validated.id, &bound))
        .transpose()
        .ok()?;
    let step = validated
        .open(true, &|| stop.load(Ordering::Acquire))
        .ok()?;
    if idle != step.is_none() {
        return None;
    }
    if stop.load(Ordering::Acquire) {
        return None;
    }
    Some(Participant {
        step,
        idle_paths,
        root,
        outputs,
        progress: Progress::default(),
    })
}

impl Prepared for Participant {
    fn setup(mut self, provision: bool, stop: &AtomicBool, report: &mut Vec<u8>) -> Option<Self> {
        // First those that can create a bucket. The others may need it.
        let targets = self.step.iter_mut().flat_map(PreparedStep::targets);
        let mut targets: Vec<_> = targets.filter(|target| !target.trusted()).collect();
        targets.sort_by_key(|target| !target.creates());
        let mut found = buckets::Report::default();
        let mut ready = true;
        for target in targets {
            let Ok(one) = target.check(provision, stop) else {
                ready = false;
                break;
            };
            found.add(one);
            if found.refusal.is_some() {
                ready = false;
                break;
            }
        }
        *report = found.encode(SETUP_LIMIT);
        ready.then_some(self)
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
        let share = Share {
            statistics: &mut statistics,
            buckets: &mut buckets,
            items: copies.collect::<Result<_, _>>().ok()?,
            progress,
            deletes: &mut deletes,
            withheld,
        };
        let outcome = step.execute_share(stop, &publish, Some(share));
        let success = outcome.is_ok();
        // Only expose known local diagnoses. Storage errors and peer text
        // may contain private data and must never be copied verbatim.
        let failure = outcome.as_ref().err().map(String::as_str);
        let reason = match failure {
            Some("cannot write integrity evidence") => Some("Cannot write integrity evidence."),
            Some(known @ (driver::paths::CLEANUP | listing::UNREAD | listing::LEFT_OUT)) => {
                Some(known)
            }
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
