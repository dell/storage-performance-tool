//! Prepare once per step. Keep paths, scenario evaluation and output on
//! the controller. Scatter and collection use blocking files off-runtime.
mod custody;
mod paths;
mod receipt;

use super::*;
use custody::Counts;
use receipt::{Expected, Receipt};
use spt_build_info::EngineBuildInfo;
use spt_cluster::{
    LinearPlan,
    fleet::Evidence,
    session::{Artifact, StepInput},
};
use spt_core::WorkerFile;
use spt_integrity::{Completion, publish};
use spt_metrics::native::Contribution;
use std::{fs, io, path::Path};

pub struct DistributedStep<'a> {
    paths: Vec<Option<driver::paths::Planned>>,
    timeout: Option<std::time::Duration>,
    slices: Slices<'a>,
    inputs: Vec<StepInput>,
    /// The lists of existing objects: the input of the step, and what a
    /// mixed step deletes.
    sources: [Option<PathBuf>; 2],
    /// The same lists, to find out where their objects are.
    lists: [Option<ItemPlan>; 2],
    /// The storage has buckets.
    buckets: bool,
    /// Every engine of the step needs an object of the first list.
    each_reads: bool,
    warning: Option<String>,
    integrity: Option<integrity::Settings>,
    home: PathBuf,
    id: String,
    run: i64,
    op: OpType,
    /// What the step measures. A mixed step has several.
    ops: Vec<OpType>,
    redacted: Value,
    metrics: MetricsConfig,
    concurrency: usize,
    output: Option<PathBuf>,
    kind: StepKind,
}

/// How the loads of a step are split over its participants.
pub struct Slices<'a> {
    kind: StepKind,
    loads: Vec<LinearPlan<'a>>,
}

impl<'a> Slices<'a> {
    pub fn new(step: &'a Resolved) -> Result<Self, StepError> {
        let loads = step.each().iter().map(LinearPlan::new);
        let loads = loads.collect::<Result<Vec<_>, _>>()?;
        let same = |load: &LinearPlan| load.participants() == loads[0].participants();
        if !loads.iter().all(same) {
            return Err("every load of a step needs the same load.step.node.addrs".into());
        }
        Ok(Self {
            kind: step.kind,
            loads,
        })
    }

    fn participants(&self) -> &[String] {
        self.loads[0].participants()
    }

    /// Check one participant's slices with the driver and runtime limits. The
    /// controller keeps every path of its own, and judges how many objects all
    /// workers have together.
    fn participant(
        &self,
        slices: Vec<Config>,
        home: &Path,
    ) -> Result<(Resolved, ValidatedStep), StepError> {
        let mut step = Resolved::received(self.kind, slices).ok_or("invalid step input")?;
        let checked = ValidatedStep::resolved(&step, home.to_owned(), true, Vec::new())?;
        for slice in step.each_mut() {
            slice.merge(
                &json!({"item-input-file":null,"item-output-file":null,"run-scenario":null,
                "load-op-delete-input-file":null,
                "storage-integrity-output-requireExactCount":false,
                "storage-integrity-selection-requireNonEmpty":false}),
            )?;
            slice.check_participant()?;
        }
        Ok((step, checked))
    }

    /// Whether a host can take the place `index`. Each load takes its NIC Set
    /// from `sets`. An exact count can leave the last places without work.
    pub fn fits<'s>(
        &self,
        index: usize,
        sets: impl Iterator<Item = &'s [String]>,
        home: &Path,
    ) -> bool {
        // Always take them, the next step needs those that follow.
        let sets: Vec<_> = sets.take(self.loads.len()).collect();
        if index >= self.participants().len() {
            return true;
        }
        let slices = self.loads.iter().zip(sets);
        let slices = slices.map(|(load, set)| load.slice_with(index, set));
        slices
            .collect::<Result<_, _>>()
            .is_ok_and(|slices| self.participant(slices, home).is_ok())
    }
}

impl<'a> DistributedStep<'a> {
    pub fn validate(step: &'a Resolved, home: &Path) -> Result<Self, StepError> {
        let step = Self::plan(step, home)?;
        step.check_seeds()?;
        Ok(step)
    }

    /// Like `validate`, but do not judge seeds that an expression draws. The
    /// admitted fleet draws new ones.
    pub fn possible(step: &'a Resolved, home: &Path) -> bool {
        Self::plan(step, home).is_ok_and(|step| {
            step.slices.loads.iter().any(LinearPlan::draws_seeds) || step.check_seeds().is_ok()
        })
    }

    fn check_seeds(&self) -> Result<(), &'static str> {
        // Only a mixed step creates objects beside its input.
        if self.sources[0].is_some() && self.kind != StepKind::Mixed {
            return Ok(());
        }
        spt_cluster::fleet::validate(&self.inputs)
    }

    fn plan(step: &'a Resolved, home: &Path) -> Result<Self, StepError> {
        if step.kind.several() {
            return Err("a step of several loads cannot use workers in this build".into());
        }
        let slices = Slices::new(step)?;
        let (config, kind) = (&step.config, step.kind);
        let v = config.values();
        let run = v["run"]["id"].as_i64().ok_or("invalid run id")?;
        let id = v["load"]["step"]["id"]
            .as_str()
            .ok_or("missing step id")?
            .to_string();
        spt_config::validate_step_id(&id)?;
        let op = settings::operation(v, kind)?;
        let integrity = integrity::Settings::parse(v, op, kind)?;
        let mut sources = [None, None];
        let mut lists = [None, None];
        let mut buckets = false;
        let mut each_reads = false;
        let mut warning = None;
        let mut ops = vec![op];
        let mut output = None;
        let mut inputs = Vec::new();
        let mut concurrency = 0;
        let mut paths = Vec::new();
        for i in 0..slices.participants().len() {
            let parts = slices.loads.iter().map(|load| load.slice(i));
            let (slice, mut checked) =
                slices.participant(parts.collect::<Result<_, _>>()?, home)?;
            let checked = checked.loads.pop().expect("a step has a load");
            paths.push(
                checked
                    .target
                    .as_ref()
                    .and_then(driver::TargetSettings::planned),
            );
            concurrency = checked.limits.concurrency;
            if i == 0 {
                // Every slice has the same files.
                lists = match checked.mixed {
                    Some(mixed) => {
                        ops = mixed.operations();
                        each_reads = mixed.reads();
                        warning = mixed::ignored_rate(v);
                        sources = mixed.files();
                        mixed.lists(checked.items)
                    }
                    None => {
                        let source = v["item"]["input"]["file"].as_str();
                        sources[0] = source.filter(|p| !p.is_empty()).map(PathBuf::from);
                        [Some(checked.items), None]
                    }
                };
                buckets = checked.target.is_some();
                output = checked.output;
            }
            inputs.push(StepInput {
                config: slice.config,
                inventory: None,
                deletes: None,
                output: output.is_some(),
                kind,
            });
        }
        let timeout = paths
            .iter()
            .any(Option::is_some)
            .then(|| spt_cluster::fleet::preparation_timeout(v))
            .transpose()?;
        Ok(Self {
            timeout,
            paths,
            sources,
            lists,
            buckets,
            each_reads,
            warning,
            ops,
            slices,
            inputs,
            home: home.to_owned(),
            id,
            run,
            op,
            redacted: config.redacted(),
            metrics: MetricsConfig::parse(v).map_err(|e| e.to_string())?,
            concurrency,
            output,
            integrity,
            kind,
        })
    }

    pub fn prepare(
        mut self,
        build: &EngineBuildInfo,
        cancel: &AtomicBool,
    ) -> Result<(Vec<StepInput>, Collection), String> {
        if build.schema_version != 2 || build.status() != spt_build_info::RecordStatus::Complete {
            return Err("incomplete worker build identity".into());
        }
        let exists = |path: &Path| path.symlink_metadata().is_ok();
        if self.output.as_ref().is_some_and(|path| {
            exists(path) || (self.integrity.is_some() && exists(&Completion::path(path)))
        }) {
            return Err("cannot create fresh item output".into());
        }
        let deadline = self
            .timeout
            .map(|d| {
                Instant::now()
                    .checked_add(d)
                    .ok_or("invalid preparation timeout")
            })
            .transpose()?;
        let check = || {
            if cancel.load(Relaxed) {
                Err("run cancelled".to_owned())
            } else if deadline.is_some_and(|end| Instant::now() >= end) {
                Err("worker preparation timed out".to_owned())
            } else {
                Ok(())
            }
        };
        check()?;
        let sources = self.sources.iter().zip(&self.lists).zip([false, true]);
        let mixed = self.kind == StepKind::Mixed;
        for ((source, items), deletes) in sources.filter(|_| mixed) {
            let Some((source, items)) = source.as_ref().zip(items.as_ref()) else {
                continue;
            };
            let shares = self.slices.loads[0].scatter_existing(source, items, cancel, |path| {
                check()?;
                if self.buckets {
                    driver::bucket_name(path)?;
                }
                Ok(())
            });
            let shares = shares.map_err(|reason| match check() {
                Err(stopped) => stopped,
                Ok(()) => mixed::unusable(deletes, reason),
            })?;
            let mut empty = shares.iter().map(|share| share.description().rows == 0);
            if !deletes && self.each_reads && empty.any(|share| share) {
                return Err(mixed::NO_POOL.into());
            }
            if deletes && empty.all(|share| share) {
                return Err(mixed::NO_DELETES.into());
            }
            for (input, share) in self.inputs.iter_mut().zip(shares) {
                let list = if deletes {
                    &mut input.deletes
                } else {
                    &mut input.inventory
                };
                *list = Some(share);
            }
        }
        if let [Some(source), _] = self.sources
            && !mixed
        {
            let mut path = String::new();
            let mut bucket = None;
            let mut one_bucket = |path: &str| {
                let name = driver::bucket_name(path)?;
                if bucket.get_or_insert_with(|| name.to_owned()) != name {
                    return Err("native S3 requires one target bucket".to_owned());
                }
                Ok(())
            };
            let shards = if let Some(integrity) = &mut self.integrity {
                let origin = integrity.origin.take();
                let scattered =
                    self.slices.loads[0].scatter_manifest(&source, origin.as_ref(), |record| {
                        check()?;
                        record.path(&mut path);
                        one_bucket(&path)
                    })?;
                integrity.selected = Some(scattered.1);
                scattered.0
            } else {
                let file = spt_data::open_inventory(&source)
                    .map_err(|_| "cannot open controller inventory")?;
                self.slices.loads[0].scatter_checked(file, cancel, |index, row| {
                    check()?;
                    if self.buckets
                        && let Some(items) = &self.lists[0]
                    {
                        items.preview_path(Some((index, row)), &mut path)?;
                        one_bucket(&path)?;
                    }
                    Ok(())
                })?
            };
            for (input, shard) in self.inputs.iter_mut().zip(shards) {
                input.inventory = Some(shard);
            }
        }
        check()?;
        let slots = self
            .slices
            .participants()
            .iter()
            .zip(&self.inputs)
            .map(|(name, input)| (name.clone(), input.idle()))
            .collect();
        let dir = artifacts::open_for_engine(&self.home, &self.id, &[self.redacted], build)?;
        if let Some(warning) = &self.warning {
            mixed::warn(&dir, &self.id, warning)?;
        }
        let created = self.output.clone().filter(|_| mixed);
        let fresh = |path: PathBuf| match &self.integrity {
            // The manifest appears only when it is complete.
            Some(_) => publish::unnamed(integrity::directory(&path))
                .ok()
                .map(|_| Output::Manifest(path)),
            None => File::create_new(path)
                .ok()
                .map(|file| Output::Items(BufWriter::new(file))),
        };
        let output = self
            .output
            .map(|path| fresh(path).ok_or("cannot create fresh item output"))
            .transpose()?;
        let collection = Collection {
            deadline,
            paths: self.paths,
            build: build.clone(),
            slots,
            entry: None,
            series: None,
            dir,
            run: self.run,
            id: self.id,
            op: self.op,
            ops: self.ops,
            metrics: self.metrics,
            concurrency: self.concurrency,
            output,
            created,
            integrity: self.integrity,
            kind: self.kind,
        };
        Ok((self.inputs, collection))
    }
}

/// Where the items of a step go on the controller.
enum Output {
    Items(BufWriter<File>),
    Manifest(PathBuf),
}

impl Output {
    fn manifest(&self) -> Option<&Path> {
        match self {
            Self::Items(_) => None,
            Self::Manifest(path) => Some(path),
        }
    }
}

pub struct Collection {
    deadline: Option<Instant>,
    paths: Vec<Option<driver::paths::Planned>>,
    build: EngineBuildInfo,
    slots: Vec<(String, bool)>,
    entry: Option<spt_metrics::native::StepMetrics>,
    series: Option<io::Result<File>>,
    dir: PathBuf,
    run: i64,
    id: String,
    op: OpType,
    ops: Vec<OpType>,
    metrics: MetricsConfig,
    concurrency: usize,
    output: Option<Output>,
    /// Where a mixed step lists the objects that it created.
    created: Option<PathBuf>,
    integrity: Option<integrity::Settings>,
    kind: StepKind,
}

impl Collection {
    fn failed_admission(&self, reason: &str) -> io::Result<()> {
        let mut errors = File::options()
            .append(true)
            .open(self.dir.join("errors.log"))?;
        writeln!(errors, "NIC admission failed: {reason}. No worker started.")?;
        for (i, plan) in self.paths.iter().enumerate() {
            if plan.is_some() {
                paths::missing(
                    &self.dir.join(WorkerFile::NicPaths.name(i)),
                    self.run,
                    &self.id,
                    i,
                )?;
            }
        }
        Ok(())
    }

    /// The REST listener publishes the entry's own share separately.
    pub fn include_entry(&mut self, input: &StepInput) -> Result<(), String> {
        self.entry = Some(
            MetricsConfig::parse(input.config.values())
                .map_err(|e| e.to_string())?
                .start_mixed(&self.id, &self.ops, self.concurrency, 1),
        );
        Ok(())
    }

    /// Poll the coalesced cuts outside the worker RPC tasks. Results and
    /// terminal publication always come from independently checked files.
    pub async fn observe<S: spt_cluster::fleet::Session>(
        &mut self,
        fleet: &mut spt_cluster::fleet::Fleet<S>,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        publish: &Publisher,
    ) -> Result<spt_cluster::fleet::Execution, &'static str> {
        let nodes: Vec<_> = self.slots.iter().map(|(name, _)| name.clone()).collect();
        let mut metrics = self
            .metrics
            .clone()
            .start_mixed(&self.id, &self.ops, self.concurrency, 1)
            .with_node_id(&nodes[0]);
        let start = OnceLock::new();
        let (run, updates) = fleet.observed_at(inputs, cancel, self.deadline, Some(&start));
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                result = &mut run => {
                    if let Err(reason) = &result && self.deadline.is_some() {
                        self.failed_admission(reason).map_err(|_| "cannot publish NIC admission failure")?;
                    }
                    return result;
                },
                _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {
                    let Some(&started) = start.get() else { continue };
                    let cuts: Vec<_> = updates.iter().map(|rx| rx.borrow().clone()).collect();
                    if let Some((row, periodic)) = metrics.observe_fleet(&nodes, &cuts, started) {
                        let entry = self.entry.as_ref().and_then(|m| m.live_node(cuts[0].as_deref()?));
                        publish(pair(entry, row));
                        if self.kind != StepKind::Precondition && let Some(line) = periodic {
                            self.record(line).await;
                        }
                    }
                }
            }
        }
    }

    // Keep the series private until receipt validation. An I/O failure must
    // never abandon the fleet future or skip collection of survivor evidence.
    async fn record(&mut self, line: String) {
        if matches!(self.series, Some(Err(_))) {
            return;
        }
        let previous = self.series.take();
        let dir = self.dir.clone();
        self.series = Some(
            tokio::task::spawn_blocking(move || {
                let mut file = match previous {
                    Some(result) => result?,
                    None => tempfile::tempfile_in(dir)?,
                };
                writeln!(file, "{line}")?;
                Ok(file)
            })
            .await
            .unwrap_or_else(|error| Err(io::Error::other(error))),
        );
    }
}

fn pair(entry: Option<Value>, fleet: Value) -> Value {
    match entry {
        Some(node) => Value::Array([rows(&node), rows(&fleet)].concat()),
        None => fleet,
    }
}

fn persist(path: &Path, data: &Value) -> io::Result<()> {
    let file = File::create_new(path)?;
    serde_json::to_writer(file, data).map_err(io::Error::other)
}

fn copy_files(dir: &Path, i: usize, evidence: &mut Evidence, valid: bool) -> io::Result<()> {
    for (kind, file_name) in [
        (Artifact::Errors, WorkerFile::Errors),
        (Artifact::Messages, WorkerFile::Messages),
        (Artifact::Total, WorkerFile::Total),
        (Artifact::Steady, WorkerFile::Steady),
        (Artifact::Periodic, WorkerFile::Periodic),
        (Artifact::Result, WorkerFile::Result),
    ] {
        // Even an early setup failure can have a safe worker diagnosis.
        if !valid && kind != Artifact::Errors {
            continue;
        }
        if let Some(mut file) = evidence.files.remove(&kind) {
            let mut out = File::create_new(dir.join(file_name.name(i)))?;
            io::copy(&mut file, &mut out)?;
        }
    }
    Ok(())
}

impl Collection {
    pub fn finish(
        self,
        slots: Vec<Result<Evidence, &'static str>>,
        started: SystemTime,
        publish: &Publisher,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        self.collect(slots, started, publish, cancel)
            .map_err(|_| "cannot publish distributed step evidence".to_owned())?
    }

    fn collect(
        self,
        slots: Vec<Result<Evidence, &'static str>>,
        started: SystemTime,
        publish: &Publisher,
        cancel: &AtomicBool,
    ) -> io::Result<Result<(), String>> {
        let cancelled = cancel.load(Relaxed);
        let Self {
            build,
            slots: planned,
            deadline: _,
            paths,
            mut entry,
            series,
            dir,
            run,
            id,
            op,
            ops,
            metrics,
            concurrency,
            mut output,
            created,
            integrity,
            kind,
        } = self;
        let mut proofs = Vec::new();
        let mut corrupt = 0;
        let mut errors = File::options().append(true).open(dir.join("errors.log"))?;
        if planned.len() != slots.len() {
            writeln!(errors, "Unexpected number of worker receipts.")?;
            return Ok(Err("incomplete worker evidence".into()));
        }
        let mut inputs = Vec::with_capacity(slots.len());
        let mut totals = Counts::default();
        let mut complete = true;
        let mut terminal = true;
        let mut stopped = cancelled;
        let mut stalled = false;
        let mut gap = false;
        let mut cause: Option<String> = None;
        let mut entry_row = None;
        let mut lifecycle = format!("{}\n", artifacts::HEADER);
        for (i, ((name, idle), slot)) in planned.into_iter().zip(slots).enumerate() {
            let expected = Expected {
                index: i,
                paths: paths[i].as_ref(),
                run,
                id: &id,
                op,
                ops: &ops,
                build: &build,
                idle,
                output: output.is_some(),
                integrity: integrity.as_ref(),
            };
            let failure = match &slot {
                Err(
                    reason @ ("worker start cancelled"
                    | "worker step drain timed out"
                    | "worker evidence transfer timed out"),
                ) => *reason,
                _ => "worker session lost",
            };
            let mut worker = slot.ok();
            let result = if let Some(e) = &mut worker {
                let receipt = Receipt::read(&expected, e);
                copy_files(&dir, i, e, receipt.is_ok())?;
                receipt
            } else {
                Err(failure)
            };
            let mut receipt = match result {
                Ok(receipt) => receipt,
                Err(reason) => {
                    writeln!(errors, "Worker {i}: {reason}.")?;
                    if expected.paths.is_some() {
                        paths::missing(&dir.join(WorkerFile::NicPaths.name(i)), run, &id, i)?;
                    }
                    complete = false;
                    inputs.push((name, Contribution::Missing));
                    continue;
                }
            };
            if let Some(csv) = &receipt.paths {
                File::create_new(dir.join(WorkerFile::NicPaths.name(i)))?.write_all(csv)?;
            }
            let row = receipt.lifecycle(run, &id, i);
            lifecycle.push_str(&row);
            fs::write(
                dir.join(WorkerFile::Lifecycle.name(i)),
                format!("{}\n{row}", artifacts::HEADER),
            )?;
            if let Some(mut events) = receipt.events {
                events["worker_id"] = json!(i.to_string());
                persist(&dir.join(WorkerFile::EventLoops.name(i)), &events)?;
            }
            persist(&dir.join(WorkerFile::Custody.name(i)), &receipt.custody)?;
            let reason = receipt.custody["stop"].as_str().unwrap();
            if !idle {
                if cause.as_ref().is_some_and(|prior| prior != reason) {
                    cause = Some("Mixed".into());
                } else {
                    cause = Some(reason.into());
                }
            }
            stopped |= receipt.state == "STOPPED";
            // The other workers cannot make up a share that never moved.
            stalled |= receipt.custody["stop"] == Stop::NoByteProgress.name();
            gap |= receipt.gap;
            terminal &= receipt.custody["terminally_reconciled"] == true;
            if let Err(reason) = totals.include(&receipt.counts) {
                return Ok(Err(reason.into()));
            }
            receipt
                .proof
                .keep(&dir, i, output.as_ref().and_then(Output::manifest))?;
            proofs.push((name.clone(), receipt.proof));
            corrupt += receipt.corrupt;
            if let Some(Output::Items(out)) = &mut output {
                let Some(mut file) = worker
                    .as_mut()
                    .and_then(|e| e.files.remove(&Artifact::Items))
                else {
                    return Ok(Err("missing worker inventory".into()));
                };
                io::copy(&mut file, out)?;
            }
            if i == 0
                && let Some(engine) = &mut entry
                && let Contribution::Measured(m) = &mut receipt.measurement
            {
                let mut row = m.node_json(engine, started);
                set_state(&mut row, receipt.state);
                entry_row = Some(row);
            }
            inputs.push((name, receipt.measurement));
        }
        if let Some(Output::Items(out)) = &mut output {
            out.flush()?;
        }
        let metrics = match metrics.aggregate(&id, &ops, concurrency, started, inputs) {
            Ok(value) => value,
            Err(reason) => {
                writeln!(errors, "{reason}")?;
                return Ok(Err(reason.into()));
            }
        };
        let whole = complete && terminal && !stopped && !stalled && !gap;
        let mut ok = whole && (totals.accepted > 0 || cause.is_none());
        let mut row = metrics.json();
        if complete {
            let stop = cause.as_deref().unwrap_or("Idle");
            persist(&dir.join("custody.json"), &totals.json(terminal, stop))?;
            fs::write(dir.join("operation.lifecycle.csv"), lifecycle)?;
            if kind != StepKind::Precondition {
                metrics.write_artifacts(&dir)?;
                let open = || -> io::Result<File> {
                    let mut file = File::create_new(dir.join("metrics.csv"))?;
                    writeln!(file, "{}", spt_metrics::METRICS_CSV_HEADER)?;
                    Ok(file)
                };
                if let Some(recorded) = series {
                    use io::Seek;
                    let mut file = recorded?;
                    file.rewind()?;
                    io::copy(&mut file, &mut open()?)?;
                } else if let Some(row) = metrics.periodic_fallback() {
                    writeln!(open()?, "{row}")?;
                }
            }
        }
        // The other results are on disk, so that a failure here hides none.
        let mut unproven = None;
        if let Some(settings) = &integrity {
            let end = integrity::Outcome {
                succeeded: totals.rows(),
                delete_markers: totals.found.unwrap_or_default().delete_markers,
                failed: totals.failed,
                complete: whole,
            };
            let manifest = output.as_ref().and_then(Output::manifest);
            if let Err(reason) =
                integrity::merge(settings, op, &dir, manifest, proofs, &end, cancel)
            {
                writeln!(errors, "{reason}")?;
                unproven = ok.then_some(reason);
                ok = false;
            }
        }
        if corrupt > 0 {
            let read = totals.accepted + totals.failed;
            writeln!(errors, "{}", integrity::damage(corrupt, read))?;
        }
        if let Some(path) = created.filter(|_| whole) {
            mixed::conclude(&dir, &id, &path, &row).map_err(io::Error::other)?;
        }
        // A protective Halt on surviving workers is not an operator stop.
        let state = if cancelled || (complete && stopped) {
            "STOPPED"
        } else if ok {
            "COMPLETED"
        } else {
            "FAILED"
        };
        set_state(&mut row, state);
        publish(pair(entry_row, row));
        if let Some(reason) = unproven {
            return Ok(Err(reason));
        }
        if ok {
            Ok(Ok(()))
        } else {
            let error = if !complete {
                "incomplete worker evidence"
            } else if stopped {
                "run cancelled"
            } else if !terminal {
                "step ended with unreconciled operations"
            } else if stalled {
                NO_PROGRESS
            } else if gap {
                "the listing of a worker is not whole, and its log says why"
            } else {
                "no successful operations"
            };
            writeln!(errors, "{error}")?;
            Ok(Err(error.into()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_controller_opens_item_files() {
        let home = tempfile::tempdir().unwrap();
        let file = home.path().join("source.csv");
        let mut base = Config::load().unwrap();
        base.merge(&json!({
            "storage-driver-type":"dummy-mock","load-step-node-addrs":["other"],
            "load-step-id":"read","load-op-type":"read","run-id":7,
            "item-input-file":file,"load-op-recycle-mode":false,
            "run-scenario":"plan.js","item-data-size":"1KiB"
        }))
        .unwrap();
        let step = Resolved::ordinary(base);
        let plan = DistributedStep::validate(&step, home.path()).unwrap();
        assert!(!home.path().join("log").exists());
        fs::write(&file, "object,0,1024,0/0\n").unwrap();
        // Source archives lack Git metadata. Use an explicit complete fixture.
        let build = EngineBuildInfo {
            revision: "a".repeat(40),
            source_dirty: Some(false),
            ..crate::build()
        };
        let (inputs, collection) = plan.prepare(&build, &AtomicBool::new(false)).unwrap();
        assert_eq!(collection.slots.len(), 2);
        assert!(!collection.slots[0].1);
        assert!(collection.slots[1].1);
        for input in inputs {
            let bytes = input.config.encode_participant().unwrap();
            assert!(!bytes.windows(10).any(|s| s == b"source.csv"));
            assert!(!bytes.windows(7).any(|s| s == b"plan.js"));
        }
    }
}
