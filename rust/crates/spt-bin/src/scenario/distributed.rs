//! Prepare once per step. Keep paths, scenario evaluation and output on
//! the controller. Scatter and collection use blocking files off-runtime.
mod custody;
mod deletes;
mod logs;
mod objects;
mod paths;
mod ranges;
mod receipt;

use super::*;
use crate::driver::{buckets, ranges::evidence::HEADER as RANGES, tables::Merged};
use custody::Sum;
use deletes::Deletion;
use logs::Logs;
use objects::Objects;
use receipt::{Expected, Receipt};
use spt_build_info::EngineBuildInfo;
use spt_cluster::{
    LinearPlan,
    fleet::{BUCKETS, Evidence, Observer, REJECTED, UNSTORED},
    session::{Artifact, LoadInput, StepInput},
};
use spt_core::{Signals, WorkerFile};
use spt_integrity::{Completion, publish};
use spt_metrics::native::{BucketSource, Contribution, FleetRow, FleetRows, StepMetrics};
use std::{collections::HashSet, fs, io, path::Path, time::Duration};

pub struct DistributedStep<'a> {
    timeout: Option<Duration>,
    slices: Slices<'a>,
    inputs: Vec<StepInput>,
    loads: Vec<Load>,
    /// What each load works on.
    objects: Vec<Objects>,
    warning: Option<String>,
    /// What to say about the weights of the loads.
    weights: Option<String>,
    integrity: Option<integrity::Settings>,
    /// Only for a step that deletes what a manifest lists.
    deletes: Option<Deletion>,
    home: PathBuf,
    id: String,
    run: i64,
    documents: Vec<Value>,
    metrics: Vec<MetricsConfig>,
}

/// What the controller expects of a load. A step has one, unless its kind
/// says otherwise.
struct Load {
    /// Of the step, unless a weighted load has its own.
    id: String,
    op: OpType,
    /// What it measures. A mixed step has several.
    ops: Vec<OpType>,
    concurrency: usize,
    output: Option<PathBuf>,
    /// It can work on an object more than once.
    repeats: bool,
    /// That, and it lists each of them once.
    once: bool,
    /// At the end, it does not wait for its operations.
    leaves: bool,
    /// It repeats them as often as its count or size says, however long that
    /// takes.
    endless: bool,
    /// Which part of each object it reads, if not all of it.
    range: Option<driver::ranges::Settings>,
    /// It sends large objects in parts.
    splits: bool,
    /// Its operations do so on a bound route.
    cells: bool,
    /// It tries failed operations again.
    retries: bool,
    /// For each participant, the names that it generates for objects which the
    /// step changes, and how many.
    names: Vec<(Names, Option<u64>)>,
    /// Beside the others it gets no operation.
    disabled: bool,
    /// For each participant, if it chooses the NICs of the load.
    paths: Vec<Option<driver::paths::Planned>>,
}

/// What one node measures, or all of them together.
fn metrics<'a>(configs: impl Iterator<Item = &'a Config>) -> Result<Vec<MetricsConfig>, String> {
    configs
        .map(|config| {
            let v = config.values();
            let metrics = MetricsConfig::parse(v).map_err(|e| e.to_string())?;
            driver::buckets::measure(metrics, v)
        })
        .collect()
}

/// The rows that the loads of a step have together, on the nodes with these
/// `inputs`. The operations and the objects are split on their own, so a node
/// can have fewer of one than of the other.
fn rows(
    kind: StepKind,
    loads: &[Load],
    mut configs: Vec<MetricsConfig>,
    inputs: &[StepInput],
) -> Result<FleetRows, String> {
    if let ([config], [load]) = (&*configs, loads)
        && !kind.several()
    {
        let rows = FleetRows::of_step(config, &load.id, &load.ops, load.concurrency);
        return Ok(rows);
    }
    let nodes = inputs.iter().map(|input| {
        let mut shares = metrics(input.loads.iter().map(|share| &share.config))?;
        let of_loads = shares.iter_mut().zip(loads).zip(&input.loads);
        loads::bound(
            kind,
            of_loads.map(|((share, load), input)| {
                if load.disabled {
                    share.leave_out();
                }
                let objects = input.inventory.as_ref();
                let objects = objects.map(|list| list.description().rows);
                (share, objects, load.repeats)
            }),
        );
        Ok(shares)
    });
    let nodes = nodes.collect::<Result<Vec<_>, String>>()?;
    for (n, config) in configs.iter_mut().enumerate() {
        let shares: Vec<_> = nodes.iter().map(|node| &node[n]).collect();
        config.bound_by(&shares);
    }
    let rows = loads.iter().zip(configs).map(|(load, config)| FleetRow {
        config,
        step: load.id.clone(),
        op: load.op,
        concurrency: load.concurrency,
    });
    Ok(FleetRows::of_loads(rows.collect()))
}

/// How the loads of a step are split over its participants.
pub struct Slices<'a> {
    kind: StepKind,
    loads: Vec<LinearPlan<'a>>,
}

impl<'a> Slices<'a> {
    pub fn new(step: &'a Resolved) -> Result<Self, StepError> {
        let mut loads = Vec::new();
        for load in step.each() {
            loads.push(match step.kind {
                StepKind::Pipeline => LinearPlan::after(load, &loads)?,
                StepKind::Mixed => LinearPlan::mixed(load)?,
                _ => LinearPlan::new(load)?,
            });
        }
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
        step.check_seeds(|_| true)?;
        Ok(step)
    }

    /// Like `validate`, but do not judge seeds that an expression draws. The
    /// admitted fleet draws new ones.
    pub fn possible(step: &'a Resolved, home: &Path) -> bool {
        Self::plan(step, home).is_ok_and(|step| {
            step.check_seeds(|load| !step.slices.loads[load].draws_seeds())
                .is_ok()
        })
    }

    /// Judge the seeds of each load that `counts`.
    fn check_seeds(&self, counts: impl Fn(usize) -> bool) -> Result<(), StepError> {
        let mixed = self.slices.kind == StepKind::Mixed;
        for (n, objects) in self.objects.iter().enumerate() {
            // Only a mixed step creates objects beside its input.
            if counts(n) && (mixed || !objects.has_input()) {
                spt_cluster::fleet::validate_seeds(&self.inputs, n)?;
            }
            if counts(n) {
                check_names(&self.loads[n].names)?;
            }
        }
        Ok(())
    }

    fn plan(step: &'a Resolved, home: &Path) -> Result<Self, StepError> {
        let slices = Slices::new(step)?;
        let (configs, kind) = (step.each(), step.kind);
        if configs.iter().any(|v| spt_core::has_users(v.values())) {
            return Err("storage.auth.file is unavailable with workers".into());
        }
        let run = &step.config.values()["run"]["id"];
        let run = run.as_i64().ok_or("invalid run id")?;
        let id = step_id(&step.config)?;
        let mut loads: Vec<Load> = Vec::with_capacity(configs.len());
        let mut objects = Vec::with_capacity(configs.len());
        let mut inputs = Vec::new();
        let mut warning = None;
        let mut weights = None;
        let mut deletes = None;
        for i in 0..slices.participants().len() {
            let parts = slices.loads.iter().map(|load| load.slice(i));
            let (slice, checked) = slices.participant(parts.collect::<Result<_, _>>()?, home)?;
            if i == 0 {
                weights = loads::explain_weights(kind, &checked.loads);
            }
            for (n, mut load) in checked.loads.into_iter().enumerate() {
                let names = load.names();
                let paths = load.target.as_ref();
                let paths = paths.and_then(driver::TargetSettings::planned);
                if i == 0 {
                    let v = configs[n].values();
                    let mut ops = vec![load.op];
                    if let Some(mixed) = &load.mixed {
                        ops = mixed.operations();
                        warning = mixed::ignored_rate(v);
                    }
                    loads.push(Load {
                        id: load.id.clone(),
                        op: load.op,
                        ops,
                        concurrency: load.limits.concurrency,
                        output: load.output.clone(),
                        repeats: load.recycle && load.items.has_inventory(),
                        once: load.recycle
                            && load.items.has_inventory()
                            && !load.duplicates
                            && !load.random,
                        leaves: load.limits.leaves,
                        endless: load.recycle && load.limits.duration.is_none(),
                        range: load.ranges,
                        splits: load.split.is_some(),
                        cells: load.cells.is_some(),
                        retries: load.retries.is_some(),
                        names: Vec::new(),
                        disabled: load.is_disabled(),
                        paths: Vec::new(),
                    });
                    if let Some(settings) = load.deletes.take() {
                        let config = slice.each()[n].clone();
                        deletes = Some(Deletion::new(settings, config, load.limits));
                    }
                    objects.push(Objects::of(load, v, slices.participants().len())?);
                }
                loads[n].paths.push(paths);
                loads[n].names.extend(names);
            }
            if kind == StepKind::Pipeline && loads.last().is_some_and(|load| load.output.is_some())
            {
                objects[0].listed = true;
            }
            let given = slice.into_each().into_iter().zip(&loads);
            let given = given.map(|(config, load)| LoadInput {
                output: load.output.is_some(),
                ..LoadInput::new(config)
            });
            inputs.push(StepInput {
                kind,
                loads: given.collect(),
                taken: 0,
            });
        }
        let mut timeout = None;
        for (load, config) in loads.iter().zip(configs) {
            if load.paths.iter().any(Option::is_some) {
                let wanted = spt_cluster::fleet::preparation_timeout(config.values())?;
                timeout = timeout.max(Some(wanted));
            }
        }
        let integrity = match configs {
            [config] if !kind.several() && deletes.is_none() => {
                integrity::Settings::parse(config.values(), loads[0].op, kind)?
            }
            _ => None,
        };
        Ok(Self {
            timeout,
            metrics: metrics(configs.iter())?,
            slices,
            inputs,
            loads,
            objects,
            warning,
            weights,
            integrity,
            deletes,
            home: home.to_owned(),
            id,
            run,
            documents: step.documents(),
        })
    }

    /// How many threads it has on each host, as far as the controller knows.
    pub fn threads(step: &Resolved) -> usize {
        let threads = |load: &Config| {
            let driver = &load.values()["storage"]["driver"];
            let given = |n: &Value| n.as_u64().filter(|n| *n > 0);
            let threads =
                given(&driver["threads"]).map_or(settings::DEFAULT_SHARDS, |n| n as usize);
            // Each needs an operation.
            let lanes = given(&driver["limit"]["concurrency"]);
            lanes.map_or(threads, |lanes| threads.min(lanes as usize))
        };
        step.each().iter().map(threads).sum()
    }

    pub fn prepare<'c>(
        self,
        build: &EngineBuildInfo,
        control: impl Into<Control<'c>>,
    ) -> Result<(Vec<StepInput>, Collection), String> {
        let Control { cancel, taken, .. } = control.into();
        if build.schema_version != 2 || build.status() != spt_build_info::RecordStatus::Complete {
            return Err("incomplete worker build identity".into());
        }
        let Self {
            timeout,
            slices,
            mut inputs,
            mut loads,
            mut objects,
            warning,
            weights,
            mut integrity,
            mut deletes,
            home,
            id,
            run,
            documents,
            metrics,
        } = self;
        let kind = slices.kind;
        let exists = |path: &Path| path.symlink_metadata().is_ok();
        if loads
            .iter()
            .filter_map(|load| load.output.as_ref())
            .any(|path| exists(path) || (integrity.is_some() && exists(&Completion::path(path))))
        {
            return Err("cannot create fresh item output".into());
        }
        let deadline = timeout
            .map(|d| {
                Instant::now()
                    .checked_add(d)
                    .ok_or("invalid preparation timeout")
            })
            .transpose()?;
        let check = || {
            if cancel.load(Relaxed) {
                Err(CANCELLED.to_owned())
            } else if deadline.is_some_and(|end| Instant::now() >= end) {
                Err("worker preparation timed out".to_owned())
            } else {
                Ok(())
            }
        };
        check()?;
        let mixed = kind == StepKind::Mixed;
        for (n, (objects, plan)) in objects.iter_mut().zip(&slices.loads).enumerate() {
            let [items, deletes] = if let Some(deletes) = &mut deletes {
                [Some(deletes.scatter(objects, plan, cancel, &check)?), None]
            } else if mixed {
                objects.scatter_mixed(plan, cancel, &check)?
            } else {
                objects.scatter(plan, integrity.as_mut(), cancel, &check)?
            };
            for (input, share) in inputs.iter_mut().zip(items.into_iter().flatten()) {
                input.loads[n].inventory = Some(share);
            }
            for (input, share) in inputs.iter_mut().zip(deletes.into_iter().flatten()) {
                input.loads[n].deletes = Some(share);
            }
        }
        check()?;
        if kind == StepKind::Pipeline
            && loads[1..].iter().any(|load| load.endless)
            && inputs.iter().any(StepInput::idle)
        {
            // Its share would be lost.
            return Err("recycling without a time limit requires an item per participant".into());
        }
        if kind == StepKind::Weighted {
            // A worker that has work runs only the loads that got a share.
            for (i, input) in inputs.iter().enumerate().filter(|(_, input)| !input.idle()) {
                for (load, input) in loads.iter_mut().zip(&input.loads) {
                    if input.is_empty() {
                        load.paths[i] = None;
                    }
                }
            }
        }
        inputs.iter_mut().for_each(|input| input.taken = taken);
        let names = slices.participants().iter().zip(&inputs);
        let slots = names.map(|(name, input)| (name.clone(), input.idle()));
        let slots = slots.collect();
        let dir = artifacts::open_for_engine(&home, &id, &documents, build)?;
        let ids = loads.iter().map(|load| &load.id);
        let recorded = integrity.is_some();
        let lists = loads.iter().filter_map(|load| load.output.as_deref());
        let lists = lists.map(|list| (list, recorded));
        let beside = loads::open_beside(&dir, &id, ids, lists, &documents)?;
        if let Some(warning) = &warning {
            mixed::warn(&dir, &id, warning)?;
        }
        if let Some(deletes) = &mut deletes {
            deletes.retain(&dir)?;
        }
        for (load, objects) in loads.iter().zip(&objects) {
            artifacts::note(&dir, &load.id, &objects.notes)
                .map_err(|_| "cannot write the notes of the step")?;
        }
        loads::note_weights(&dir, weights)?;
        let created = loads[0].output.clone().filter(|_| mixed);
        let fresh = |path: &PathBuf| match &integrity {
            // The manifest appears only when it is complete.
            Some(_) => publish::unnamed(integrity::directory(path))
                .ok()
                .map(|_| Output::Manifest(path.clone())),
            None => File::create_new(path)
                .ok()
                .map(|file| Output::Items(BufWriter::new(file))),
        };
        let outputs = loads.iter().map(|load| {
            let file = load.output.as_ref().map(fresh);
            file.map(|file| file.ok_or("cannot create fresh item output"))
                .transpose()
        });
        let metrics = rows(kind, &loads, metrics, &inputs)?;
        let collection = Collection {
            deadline,
            build: build.clone(),
            slots,
            entry: None,
            series: None,
            outputs: outputs.collect::<Result<_, _>>()?,
            dir,
            beside,
            run,
            id,
            loads,
            metrics,
            created,
            integrity,
            deletes,
            withheld: false,
            kind,
        };
        Ok((inputs, collection))
    }
}

/// Where the items of a step go on the controller.
enum Output {
    Items(BufWriter<File>),
    Manifest(PathBuf),
}

/// Only a step with one load writes a manifest.
fn manifest(outputs: &[Option<Output>]) -> Option<&Path> {
    match outputs {
        [Some(Output::Manifest(path))] => Some(path),
        _ => None,
    }
}

/// Add what a worker lists to the files of the loads, of which `kept` has the
/// number of rows.
fn keep(mut file: File, kept: &[u64], outputs: &mut [Option<Output>]) -> io::Result<()> {
    let lists = kept.iter().zip(outputs);
    let mut lists: Vec<_> = lists
        .filter_map(|(rows, output)| match output {
            Some(Output::Items(out)) => Some((*rows, out)),
            _ => None,
        })
        .collect();
    if let [(_, out)] = &mut *lists {
        io::copy(&mut file, out)?;
        return Ok(());
    }
    let mut lists = lists.into_iter().filter(|(rows, _)| *rows > 0);
    let mut list = lists.next();
    spt_data::visit_inventory(file, |_, line| {
        let (rows, out) = list.as_mut().ok_or("a worker lists too much")?;
        out.write_all(line).map_err(|e| e.to_string())?;
        *rows -= 1;
        if *rows == 0 {
            list = lists.next();
        }
        Ok(())
    })
    .map_err(io::Error::other)?;
    Ok(())
}

pub struct Collection {
    deadline: Option<Instant>,
    build: EngineBuildInfo,
    slots: Vec<(String, bool)>,
    entry: Option<StepMetrics>,
    series: Option<io::Result<File>>,
    dir: PathBuf,
    /// The directories of the loads with IDs of their own.
    beside: Vec<(String, PathBuf)>,
    run: i64,
    id: String,
    loads: Vec<Load>,
    metrics: FleetRows,
    /// Of each load.
    outputs: Vec<Option<Output>>,
    /// Where a mixed step lists the objects that it created.
    created: Option<PathBuf>,
    integrity: Option<integrity::Settings>,
    deletes: Option<Deletion>,
    /// No worker did its work, since one of them misses an object.
    withheld: bool,
    kind: StepKind,
}

impl Collection {
    fn failed_admission(&self, reason: &str) -> io::Result<()> {
        let mut errors = File::options()
            .append(true)
            .open(self.dir.join("errors.log"))?;
        writeln!(errors, "No worker started: {reason}.")?;
        (0..self.slots.len()).try_for_each(|i| self.missing_paths(i))
    }

    /// Say that worker `i` did not tell what its NICs did.
    fn missing_paths(&self, i: usize) -> io::Result<()> {
        let loads = self.loads.iter().enumerate();
        let bound = loads.filter(|(_, load)| load.paths[i].is_some());
        let bound: Vec<_> = bound.map(|(n, _)| n.to_string()).collect();
        if bound.is_empty() {
            return Ok(());
        }
        let path = self.dir.join(WorkerFile::NicPaths.name(i));
        paths::missing(&path, self.run, &self.id, i, &bound.join(";"))
    }

    /// The REST listener publishes the entry's own share separately.
    pub fn include_entry(&mut self, input: &StepInput) -> Result<(), String> {
        let configs = input.loads.iter().map(|load| &load.config);
        let input = std::slice::from_ref(input);
        self.entry = Some(rows(self.kind, &self.loads, metrics(configs)?, input)?.start());
        Ok(())
    }

    /// Poll the coalesced cuts outside the worker RPC tasks. Results and
    /// terminal publication always come from independently checked files.
    pub async fn observe<S: spt_cluster::fleet::Session>(
        &mut self,
        fleet: &mut spt_cluster::fleet::Fleet<S>,
        inputs: Vec<StepInput>,
        cancel: Arc<AtomicBool>,
        signals: &Signals,
        publish: &Publisher,
    ) -> Result<spt_cluster::fleet::Execution, String> {
        let nodes: Vec<_> = self.slots.iter().map(|(name, _)| name.clone()).collect();
        let mut metrics = self.metrics.start().with_node_id(&nodes[0]);
        const SHOWN: Duration = Duration::from_millis(500);
        /// The scenario can wait for the start of the step.
        const TICK: Duration = Duration::from_millis(20);
        // It has to notice sooner that a delete step cannot succeed.
        let period = match &self.deletes {
            Some(_) => Duration::from_millis(100),
            None => SHOWN,
        };
        let mut shown = Instant::now();
        let mut looked = Instant::now();
        let mut told = None;
        let observer = match &self.deletes {
            Some(deletes) => Observer::hearing(inputs.len(), deletes.ear()),
            None => Observer::new(inputs.len()),
        };
        let watch = Some(observer.clone());
        let (run, updates) = fleet.observed_at(inputs, cancel, self.deadline, watch);
        tokio::pin!(run);
        loop {
            tokio::select! {
                biased;
                result = &mut run => {
                    // The last numbers came with the end.
                    if let Some(deletes) = &self.deletes {
                        deletes.is_over(&observer.details());
                    }
                    if let Err(reason) = &result && self.deadline.is_some() {
                        self.failed_admission(reason).map_err(|_| "cannot publish NIC admission failure")?;
                    }
                    self.withheld = observer.is_withheld();
                    let told = told.unwrap_or_else(|| self.tell(&observer));
                    if result.is_err() {
                        self.discard();
                    }
                    return match result {
                        Ok(done) => told.map(|()| done),
                        Err(reason @ (BUCKETS | REJECTED)) => {
                            Err(self.refused(reason, &nodes, &observer)?)
                        }
                        Err(reason) => Err(reason.into()),
                    };
                },
                _ = tokio::time::sleep(TICK) => {
                    let Some(started) = observer.started() else { continue };
                    // Otherwise no operation begins.
                    if !observer.is_withheld() {
                        signals.begin();
                    }
                    if signals.leave().is_some() {
                        observer.leave();
                    }
                    if looked.elapsed() < period {
                        continue;
                    }
                    looked = Instant::now();
                    told.get_or_insert_with(|| self.tell(&observer));
                    let details = observer.details();
                    if let Some(deletes) = &self.deletes
                        && (deletes.is_over(&details) || deletes.is_dry(&details))
                    {
                        observer.end();
                    }
                    if shown.elapsed() < SHOWN {
                        continue;
                    }
                    shown = Instant::now();
                    let cuts: Vec<_> = updates.iter().map(|rx| rx.borrow().clone()).collect();
                    if let Some((mut row, periodic)) = metrics.observe_fleet(&nodes, &cuts, started) {
                        let mut entry = self.entry.as_ref().and_then(|m| m.live_node(cuts[0].as_deref()?));
                        if let Some(deletes) = &self.deletes {
                            deletes.describe(&mut row, &deletes.live(&details), None);
                            if let Some((entry, done)) = entry.as_mut().zip(deletes.entry(&details)) {
                                deletes.describe_entry(entry, done);
                            }
                        }
                        publish(pair(entry, row));
                        if self.kind != StepKind::Precondition && let Some(line) = periodic {
                            self.record(line).await;
                        }
                    }
                }
            }
        }
    }

    /// Remove the item lists of a step that has no results. They are empty,
    /// and would be in the way of another attempt.
    fn discard(&mut self) {
        for (load, output) in self.loads.iter().zip(&mut self.outputs) {
            if let Some(Output::Items(file)) = output.take()
                && let Some(path) = &load.output
            {
                drop(file);
                let _ = std::fs::remove_file(path);
            }
        }
    }

    /// Say which buckets the entry has found or created, and what all workers
    /// know of the versions in theirs.
    fn tell(&self, observer: &Observer) -> Result<(), String> {
        let entry = observer.setups().next().flatten();
        let Some(mut found) = entry.and_then(buckets::Report::decode) else {
            return Ok(());
        };
        for changed in observer.adjusted() {
            found.add_versions(changed.and_then(buckets::Report::decode));
        }
        found.note(&self.dir, &self.id, &self.run.into())
    }

    /// Why the workers could not prepare the step or use a bucket, which the
    /// log gets too. `reason` is what the fleet knows of it.
    fn refused(
        &self,
        reason: &str,
        nodes: &[String],
        observer: &Observer,
    ) -> Result<String, String> {
        let reports = observer.setups().zip(nodes).enumerate();
        let mut refusals = reports.filter_map(|(i, (report, node))| {
            let report = buckets::Report::decode(report?)?;
            let why = report.why()?;
            // What it says of a bucket is true for the whole step.
            Some(match (i, report.refusal) {
                (0, Some(_)) => why,
                _ => format!("{why} (worker {node})"),
            })
        });
        let reason = refusals.next().unwrap_or_else(|| reason.into());
        artifacts::complain(&self.dir, &reason).map_err(|_| "cannot write the log of the step")?;
        Ok(reason)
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
        Some(node) => Value::Array([super::rows(&node), super::rows(&fleet)].concat()),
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
        let unstored = slots
            .iter()
            .any(|slot| slot.as_ref().err() == Some(&UNSTORED));
        let result = self
            .collect(slots, started, publish, cancel)
            .map_err(|_| "cannot publish distributed step evidence".to_owned())?;
        match result {
            Err(_) if unstored => Err(UNSTORED.into()),
            result => result,
        }
    }

    fn collect(
        mut self,
        slots: Vec<Result<Evidence, &'static str>>,
        started: SystemTime,
        publish: &Publisher,
        cancel: &AtomicBool,
    ) -> io::Result<Result<(), String>> {
        let cancelled = cancel.load(Relaxed);
        let planned = std::mem::take(&mut self.slots);
        let (mut entry, series) = (self.entry.take(), self.series.take());
        let mut outputs = std::mem::take(&mut self.outputs);
        let (dir, id, run) = (&self.dir, &self.id, self.run);
        let mut proofs = Vec::new();
        let mut corrupt = 0;
        let mut errors = File::options().append(true).open(dir.join("errors.log"))?;
        if planned.len() != slots.len() {
            writeln!(errors, "Unexpected number of worker receipts.")?;
            return Ok(Err("incomplete worker evidence".into()));
        }
        let names: Vec<_> = planned.iter().map(|(name, _)| name.clone()).collect();
        let mut removed = Vec::with_capacity(slots.len());
        let mut failed = false;
        let mut inputs = Vec::with_capacity(slots.len());
        let mut stops = HashSet::new();
        let mut all = Sum::default();
        let mut each: Vec<_> = self.loads.iter().map(|_| Sum::default()).collect();
        let mut complete = true;
        let mut stopped = cancelled;
        let mut stalled = false;
        let mut gap = false;
        let mut entry_row = None;
        let mut drivers = counted::Fleet::default();
        let mut lifecycle = format!("{}\n", artifacts::HEADER);
        let mut range_rows = String::new();
        let mut logs = Logs::new(dir);
        let mut tables = Merged::default();
        let mut in_buckets = Vec::with_capacity(slots.len());
        for (i, ((name, idle), slot)) in planned.into_iter().zip(slots).enumerate() {
            let expected = Expected {
                index: i,
                run,
                id,
                loads: &self.loads,
                build: &self.build,
                idle,
                integrity: self.integrity.as_ref(),
                deletes: self.deletes.as_ref(),
                withheld: self.withheld,
            };
            let failure = match &slot {
                Err(
                    reason @ ("worker start cancelled"
                    | "worker step drain timed out"
                    | "worker evidence transfer timed out"
                    | UNSTORED),
                ) => *reason,
                _ => "worker session lost",
            };
            let mut worker = slot.ok();
            let result = if let Some(e) = &mut worker {
                let receipt = Receipt::read(&expected, e);
                copy_files(dir, i, e, receipt.is_ok())?;
                receipt
            } else {
                Err(failure)
            };
            let mut receipt = match result {
                Ok(receipt) => receipt,
                Err(reason) => {
                    writeln!(errors, "Worker {i}: {reason}.")?;
                    self.missing_paths(i)?;
                    complete = false;
                    removed.push(None);
                    inputs.push((name, Contribution::Missing));
                    continue;
                }
            };
            if let Some(csv) = &receipt.paths {
                File::create_new(dir.join(WorkerFile::NicPaths.name(i)))?.write_all(csv)?;
            }
            let row = receipt.lifecycle(&expected, i);
            lifecycle.push_str(&row);
            fs::write(
                dir.join(WorkerFile::Lifecycle.name(i)),
                format!("{}\n{row}", artifacts::HEADER),
            )?;
            if !receipt.ranges.is_empty() {
                let path = dir.join(WorkerFile::RangeRead.name(i));
                fs::write(path, format!("{RANGES}\n{}", receipt.ranges))?;
                range_rows += &receipt.ranges;
            }
            if let Some(evidence) = &mut worker {
                logs.add(i, &name, evidence)?;
                if let Some(file) = evidence.files.remove(&Artifact::Tables) {
                    tables.add(dir, i, file)?;
                }
            }
            if let Some(mut events) = receipt.events {
                events["worker_id"] = json!(i.to_string());
                persist(&dir.join(WorkerFile::EventLoops.name(i)), &events)?;
            }
            persist(&dir.join(WorkerFile::Custody.name(i)), &receipt.custody)?;
            stopped |= receipt.state == "STOPPED";
            failed |= receipt.state == "FAILED" && !self.withheld;
            removed.push(receipt.removed.take());
            // The other workers cannot make up a share that never moved.
            stalled |= receipt.stalled;
            gap |= receipt.gap;
            let loads = receipt.custody["loads"].as_array().into_iter().flatten();
            let loads = each.iter_mut().zip(receipt.loads.iter().zip(loads));
            let sums = loads.map(|(sum, (counts, custody))| sum.include(counts, custody));
            stops.extend(receipt.custody["stop"].as_str().map(str::to_owned));
            let whole = all.include(&receipt.counts, &receipt.custody);
            if let Err(reason) = sums.chain([whole]).collect::<Result<(), _>>() {
                return Ok(Err(reason.into()));
            }
            receipt.proof.keep(dir, i, manifest(&outputs))?;
            proofs.push((name.clone(), receipt.proof));
            corrupt += receipt.corrupt;
            drivers.add(&receipt.counted);
            let file = worker
                .as_mut()
                .and_then(|e| e.files.remove(&Artifact::Buckets));
            in_buckets.push(match file {
                _ if idle => BucketSource::Idle,
                Some(file) => BucketSource::File(Box::new(io::BufReader::new(file))),
                None => BucketSource::Missing("no bucket metrics"),
            });
            if outputs
                .iter()
                .flatten()
                .any(|o| matches!(o, Output::Items(_)))
            {
                let Some(file) = worker
                    .as_mut()
                    .and_then(|e| e.files.remove(&Artifact::Items))
                else {
                    return Ok(Err("missing worker inventory".into()));
                };
                keep(file, &receipt.kept, &mut outputs)?;
            }
            if i == 0
                && let Some(engine) = &mut entry
                && let Contribution::Measured(m) = &mut receipt.measurement
            {
                let mut row = m.node_json(engine, started);
                set_state(&mut row, receipt.state);
                counted::tell(&mut row, &receipt.counted);
                entry_row = Some(row);
            }
            inputs.push((name, receipt.measurement));
        }
        all.counts.lost |= logs.finish()?;
        if complete {
            tables.leave(dir)?;
        }
        for output in outputs.iter_mut().flatten() {
            if let Output::Items(out) = output {
                out.flush()?;
            }
        }
        let metrics = match self.metrics.aggregate(started, inputs) {
            Ok(value) => value,
            Err(reason) => {
                writeln!(errors, "{reason}")?;
                return Ok(Err(reason.into()));
            }
        };
        let totals = &all.counts;
        let whole = complete && all.end.reconciled && !stopped && !stalled && !gap;
        // A worker can also have come to its end before that.
        let cut_short = stops.contains(Stop::Script.name());
        if cut_short {
            artifacts::note(dir, id, &[("INFO", artifacts::CUT_SHORT.into())])?;
        }
        let nothing = all.cause.is_none() || (cut_short && totals.failed == 0);
        // Lost lines are one more reason, which hides none of the others.
        let mut good = whole && (totals.accepted > 0 || nothing);
        let mut row = metrics.json();
        if complete {
            let mut custody = all.json();
            if let [_, _, ..] = &*each {
                custody["loads"] = each.iter().map(Sum::json).collect();
            }
            persist(&dir.join("custody.json"), &custody)?;
            fs::write(dir.join("operation.lifecycle.csv"), lifecycle)?;
            if !range_rows.is_empty() {
                let text = format!("{RANGES}\n{range_rows}");
                fs::write(dir.join("range.read.csv"), text)?;
            }
            if self.kind != StepKind::Precondition && !self.withheld {
                use io::Seek;
                let mut series = series.transpose()?;
                let last = metrics.periodic_fallback();
                let beside = self.beside.iter().map(|(id, dir)| (id, dir));
                for (id, dir) in std::iter::once((id, dir)).chain(beside) {
                    metrics.write_rows(dir, id)?;
                    if let Some(file) = &mut series {
                        file.rewind()?;
                        metrics.write_series(dir, id, io::BufReader::new(file))?;
                    } else if let Some(last) = &last {
                        metrics.write_series(dir, id, last.as_bytes())?;
                    }
                }
                if metrics.have_buckets() {
                    let written = metrics.write_buckets(dir, &self.beside, in_buckets);
                    artifacts::note_buckets(dir, id, written)?;
                }
            }
        }
        // The other results are on disk, so that a failure here hides none.
        let (mut unproven, mut beside) = (None, None);
        if let Some(deletes) = &self.deletes {
            let stopped = cancelled || (complete && stopped);
            let place = (&**dir, &**id);
            let end = deletes.conclude(place, &names, &removed, stopped);
            let mut end = end.map_err(io::Error::other)?;
            deletes.describe(&mut row, &end.done, Some(&end.summary));
            if let Some((entry, removed)) = entry_row.as_mut().zip(removed[0].as_ref()) {
                deletes.conclude_entry(entry, removed, &end.summary);
            }
            good = complete && !stopped && !failed && end.is_good();
            if complete && let Some(reason) = end.error.take() {
                writeln!(errors, "{reason}")?;
                unproven = Some(reason);
            }
        }
        if let Some(settings) = &self.integrity {
            let end = integrity::Outcome {
                succeeded: totals.rows(),
                delete_markers: totals.found.unwrap_or_default().delete_markers,
                failed: totals.failed,
                complete: whole,
            };
            let (op, manifest) = (self.loads[0].op, manifest(&outputs));
            if let Err(reason) = integrity::merge(settings, op, dir, manifest, proofs, &end, cancel)
            {
                writeln!(errors, "{reason}")?;
                match good {
                    true => unproven = Some(reason),
                    // It is no news that a run which was stopped has none.
                    false => beside = (!stopped && !cancelled).then_some(reason),
                }
                good = false;
            }
        }
        if corrupt > 0 {
            let read = totals.accepted + totals.failed;
            writeln!(errors, "{}", integrity::damage(corrupt, read))?;
        }
        if let Some(path) = self.created.as_ref().filter(|_| whole) {
            // An upload in parts that was cut off creates nothing.
            let left = if self.loads[0].leaves { totals.cut } else { 0 };
            mixed::conclude(dir, id, path, &row, left).map_err(io::Error::other)?;
        }
        let ok = good && !totals.lost;
        // A protective Halt on surviving workers is not an operator stop.
        let state = if cancelled || (complete && stopped) {
            "STOPPED"
        } else if ok {
            "COMPLETED"
        } else {
            "FAILED"
        };
        set_state(&mut row, state);
        drivers.tell(&mut row, complete);
        publish(pair(entry_row, row));
        if let Some(reason) = unproven {
            if totals.lost {
                writeln!(errors, "{}", traces::LOST)?;
            }
            return Ok(traces::judge(totals.lost, Err(reason)));
        }
        if ok {
            Ok(Ok(()))
        } else {
            let result = if !complete {
                Err("incomplete worker evidence")
            } else if self.deletes.is_some() && failed {
                Err("a worker could not finish its deletes, and its log says why")
            } else if !all.end.reconciled {
                Err(super::unreconciled(stopped))
            } else if stalled {
                Err(NO_PROGRESS)
            } else if stopped && (totals.accepted > 0 || totals.failed == 0) {
                Err(CANCELLED)
            } else if gap && !stopped {
                Err("the listing of a worker is not whole, and its log says why")
            } else if stopped {
                Err("run cancelled: no successful operations")
            } else if good {
                Ok(())
            } else {
                Err("no successful operations")
            };
            let result = traces::judge(totals.lost, result.map_err(Into::into));
            if let Err(reason) = &result {
                writeln!(errors, "{reason}")?;
            }
            Ok(match beside {
                Some(other) => result.map_err(|reason| format!("{reason}; {other}")),
                None => result,
            })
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
            let bytes = input.loads[0].config.encode_participant().unwrap();
            assert!(!bytes.windows(10).any(|s| s == b"source.csv"));
            assert!(!bytes.windows(7).any(|s| s == b"plan.js"));
        }
    }
}
