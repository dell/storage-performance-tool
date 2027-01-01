use crate::{
    artifacts,
    driver::{self, Plan, Step, integrity, listing, mixed},
    settings,
};
use serde_json::{Value, json};
use spt_api::Publisher;
use spt_config::Config;
use spt_core::{OpType, StepKind};
use spt_data::{ItemError, ItemPlan};
use spt_engine::Stop;
use spt_metrics::native::MetricsConfig;
use std::{
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const NO_PROGRESS: &str =
    "size-limited step completed operations without byte progress for 30 seconds";

#[derive(Debug)]
pub enum StepError {
    Configuration(String),
    Execution(String),
}

impl From<String> for StepError {
    fn from(msg: String) -> Self {
        Self::Configuration(msg)
    }
}
impl From<&str> for StepError {
    fn from(msg: &str) -> Self {
        Self::Configuration(msg.into())
    }
}

impl StepError {
    pub fn message(self) -> String {
        match self {
            Self::Configuration(s) | Self::Execution(s) => s,
        }
    }
}

impl From<ItemError> for StepError {
    fn from(error: ItemError) -> Self {
        match error {
            ItemError::Configuration(s) => Self::Configuration(s),
            ItemError::Inventory(s) => Self::Execution(s),
        }
    }
}

/// All static checks have passed. Opening a generated inventory must wait
/// until its producing step has closed the file.
pub struct ValidatedStep {
    id: String,
    home: PathBuf,
    redacted: Value,
    items: ItemPlan,
    listing: Option<listing::Settings>,
    integrity: Option<integrity::Settings>,
    mixed: Option<mixed::Settings>,
    op: OpType,
    recycle: bool,
    batch: Option<u64>,
    mock_root: Option<String>,
    target: Option<driver::TargetSettings>,
    preparation_timeout: Option<std::time::Duration>,
    output: Option<PathBuf>,
    limits: spt_engine::Limits,
    byte_limit: Option<u64>,
    metrics: MetricsConfig,
    kind: StepKind,
}

pub struct PreparedStep {
    id: String,
    home: PathBuf,
    redacted: Value,
    plan: Plan,
    listing: Option<listing::Settings>,
    integrity: Option<integrity::Settings>,
    target: Option<driver::Target>,
    output: Option<PathBuf>,
    limits: spt_engine::Limits,
    byte_limit: Option<u64>,
    metrics: MetricsConfig,
    kind: StepKind,
}

/// Existing objects that a worker got from its controller.
#[derive(Default)]
struct Received {
    items: Option<ItemPlan>,
    /// Those that a mixed step deletes before the ones that it creates.
    deletes: Option<ItemPlan>,
}

/// A mixed step has a row for each of its operations.
fn rows(rows: &Value) -> &[Value] {
    match rows {
        Value::Array(rows) => rows,
        row => std::slice::from_ref(row),
    }
}

fn set_state(rows: &mut Value, state: &str) {
    let rows = match rows {
        Value::Array(rows) => rows.as_mut_slice(),
        row => std::slice::from_mut(row),
    };
    for row in rows {
        row["state"] = json!(state);
    }
}

/// The files that a worker gives to its controller. They have no names, so
/// nothing else can change them.
struct Share<'a> {
    statistics: &'a mut File,
    items: Option<File>,
    progress: spt_cluster::session::Progress,
}

pub struct Scenario {
    pub base: Config,
    pub home: PathBuf,
    pub trusted: bool,
    pub cancel: Arc<AtomicBool>,
    pub publish: Publisher,
}

impl Scenario {
    /// Check request policy before adding the administrator's worker list.
    pub fn check_submission(&self, config: &Config) -> Result<(), StepError> {
        if !self.trusted {
            settings::verify(config.values(), false)?;
        }
        Ok(())
    }

    pub fn script(&self, source: &str) -> Result<(), String> {
        let config = if self.trusted {
            self.base.values().clone()
        } else {
            self.base.redacted()
        };
        spt_js::execute(
            source,
            &config,
            &self.home,
            self.trusted,
            self.cancel.clone(),
            |load| {
                let (config, kind) = self
                    .resolve(&load.class, &load.config, &load.appended)
                    .map_err(StepError::message)?;
                self.validated(&config, kind)
                    .and_then(|step| step.prepare_until(&self.cancel))
                    .map_err(StepError::message)?
                    .execute(&self.cancel, &self.publish)
            },
        )
    }

    pub fn step(&self, class: &str, overlay: &Value) -> Result<(), String> {
        self.prepare(class, overlay)
            .map_err(StepError::message)?
            .execute(&self.cancel, &self.publish)
    }

    pub fn prepare(&self, class: &str, overlay: &Value) -> Result<PreparedStep, StepError> {
        self.validate(class, overlay)?.prepare_until(&self.cancel)
    }

    pub fn validate(&self, class: &str, overlay: &Value) -> Result<ValidatedStep, StepError> {
        let (config, kind) = self.resolve(class, std::slice::from_ref(overlay), &[])?;
        self.validated(&config, kind)
    }

    fn validated(&self, config: &Config, kind: StepKind) -> Result<ValidatedStep, StepError> {
        let received = Received::default();
        ValidatedStep::resolved(config, self.home.clone(), self.trusted, kind, received)
    }

    /// The settings of a step of `class`, which a script has given `overlays`
    /// and then `appended`.
    pub fn resolve(
        &self,
        class: &str,
        overlays: &[Value],
        appended: &[Value],
    ) -> Result<(Config, StepKind), StepError> {
        if self.cancel.load(Relaxed) {
            return Err(StepError::Execution("run cancelled".into()));
        }
        let mut config = self.base.for_step()?;
        let kind = match class {
            "PreconditionLoad" => StepKind::Precondition,
            "MixedLoad" => StepKind::Mixed,
            _ => StepKind::Ordinary,
        };
        let op = match class {
            "Load" | "MixedLoad" => None,
            "PreconditionLoad" | "CreateLoad" => Some("create"),
            "ReadLoad" => Some("read"),
            "DeleteLoad" => Some("delete"),
            "ListLoad" => Some("list"),
            "NoopLoad" => Some("noop"),
            _ => return Err("unsupported native load step".into()),
        };
        if let Some(name) = op {
            config.merge(&json!({"load":{"op":{"type":name}}}))?;
        }
        for overlay in overlays {
            config.merge(overlay)?;
        }
        if kind == StepKind::Precondition {
            config.merge(&json!({"output":{"metrics":{"average":{"persist":false},"summary":{"persist":false},"trace":{"persist":false}}}}))?;
        }
        if config.values()["load"]["step"]["id"].is_null() {
            let ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            config.merge(&json!({"load":{"step":{"id":format!("step-{ns}")}}}))?;
        }
        // As in v5, a mixed step runs the last load that it is given. That one
        // takes nothing from those before it, and the step stays as it is.
        let base = config.clone();
        let step = &base.values()["load"]["step"];
        for settings in appended {
            config = base.clone();
            config.merge(settings)?;
            config.merge(
                &json!({"load":{"step":{"id":step["id"],"limit":{"time":step["limit"]["time"]}}}}),
            )?;
        }
        config.check_driver()?;
        Ok((config, kind))
    }
}

impl ValidatedStep {
    fn resolved(
        config: &Config,
        home: PathBuf,
        trusted: bool,
        kind: StepKind,
        received: Received,
    ) -> Result<Self, StepError> {
        let v = config.values();
        settings::verify(v, trusted)?;
        let id = v["load"]["step"]["id"]
            .as_str()
            .ok_or("invalid load.step.id")?;
        spt_config::validate_step_id(id)?;
        let metrics = MetricsConfig::parse(v).map_err(|e| e.to_string())?;
        let op = settings::operation(v, kind)?;
        let mut integrity = integrity::Settings::parse(v, op, kind)?;
        if op == OpType::List && integrity.is_none() {
            return Err(
                "a LIST step without storage.integrity.mode=metadata is unavailable in this build"
                    .into(),
            );
        }
        let listing = (op == OpType::List)
            .then(|| listing::Settings::parse(v))
            .transpose()?;
        let mut mixed = None;
        let items = match (received.items, &mut integrity) {
            (pool, _) if kind == StepKind::Mixed => {
                let (settings, items) = mixed::Settings::parse(v, pool, received.deletes)?;
                mixed = Some(settings);
                items
            }
            (Some(items), _) => items,
            _ if listing.is_some() => ItemPlan::listing(v)?,
            (None, Some(integrity)) if op != OpType::Create => {
                ItemPlan::canonical(v, op.as_str(), integrity.origin.take())?
            }
            _ => ItemPlan::parse(v, op.as_str())?,
        };
        // The lists of a mixed step never end, and its items are always new.
        let finite = items.has_inventory() && mixed.is_none();
        let recycle = v["load"]["op"]["recycle"]["mode"] == true && mixed.is_none();
        let mut limits = settings::limits(v)?;
        if mixed.is_some() {
            limits.rate = 0.;
        }
        let bytes = settings::byte_limit(v)?;
        let byte_limit = (bytes > 0).then_some(bytes);
        // A listing that ends early would pass for a complete selection.
        for (limited, key) in [
            (limits.count.is_some(), "load.op.limit.count"),
            (limits.duration.is_some(), "load.step.limit.time"),
            (byte_limit.is_some(), "load.step.limit.size"),
        ] {
            if listing.is_some() && limited {
                return Err(format!(
                    "a metadata-mode LIST requires {key}=0. Use storage.integrity.selection.maxCount to select fewer objects"
                )
                .into());
            }
        }
        if op == OpType::Delete && (!finite || recycle) {
            return Err("cleanup requires a finite item list without recycling".into());
        }
        if limits.count.is_none() && limits.duration.is_none() && (!finite || recycle) {
            if byte_limit.is_none() {
                return Err("specify a count, duration, size limit or finite item input".into());
            }
            // A real GET measures its response, independently of the nominal size.
            let generated_empty = !finite
                && items.size() == 0
                && (op == OpType::Create || v["storage"]["driver"]["type"] == "dummy-mock");
            let bodyless = match &mixed {
                Some(mixed) => {
                    !mixed.has(OpType::Read) && (generated_empty || op != OpType::Create)
                }
                None => matches!(op, OpType::Noop | OpType::Delete) || generated_empty,
            };
            if bodyless {
                return Err("a bodyless step needs a count, duration or finite item input".into());
            }
        }
        let batch = if v["load"]["op"]["shuffle"] == true && mixed.is_none() {
            if op != OpType::Read || !finite {
                return Err("native shuffle requires a read with an item list".into());
            }
            let batch = v["load"]["batch"]["size"].as_u64().unwrap_or_default();
            crate::shuffle::Shuffle::validate(batch)?;
            Some(batch)
        } else {
            None
        };
        let output = v["item"]["output"]["file"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        // Every object that a mixed step creates has to be known to a later
        // one, which deletes them.
        let output = match kind {
            StepKind::Mixed if op != OpType::Create => None,
            StepKind::Mixed => {
                output.or_else(|| Some(home.join("log").join(id).join(mixed::OUTPUT)))
            }
            _ => output,
        };
        let target = driver::TargetSettings::from_config(v, op)?;
        if target.is_some() && !items.has_inventory() {
            let mut prefix = String::new();
            items.preview_path(None, &mut prefix)?;
            driver::bucket_name(&prefix)?;
        }
        let mock_root = (op == OpType::Create && v["storage"]["driver"]["type"] == "dummy-mock")
            .then(|| {
                let base = v["item"]["output"]["path"]
                    .as_str()
                    .unwrap_or("")
                    .trim_matches('/');
                if base.is_empty() {
                    "/".into()
                } else {
                    format!("/{base}/")
                }
            });
        if let Some(longest) = items.longest_path(limits.count) {
            if target.is_some() {
                driver::check_key(&longest)?;
            }
            let listed = output.is_some() && integrity.is_none();
            let name = driver::listed_name(&longest, mock_root.as_deref());
            if listed && name.contains(spt_data::UNLISTED) {
                return Err("item.naming.prefix and item.output.path cannot have a comma or a line break, because an item.output.file cannot list such objects".into());
            }
        }
        Ok(ValidatedStep {
            id: id.to_owned(),
            home,
            redacted: config.redacted(),
            preparation_timeout: driver::paths::requested(v)
                .then(|| spt_cluster::fleet::preparation_timeout(v))
                .transpose()?,
            items,
            listing,
            integrity,
            mixed,
            op,
            recycle,
            batch,
            mock_root,
            target,
            output,
            limits,
            byte_limit,
            metrics,
            kind,
        })
    }
}

impl ValidatedStep {
    pub fn prepare(self) -> Result<PreparedStep, StepError> {
        self.prepare_until(&AtomicBool::new(false))
    }

    pub fn prepare_until(self, cancel: &AtomicBool) -> Result<PreparedStep, StepError> {
        let Some(timeout) = self.preparation_timeout else {
            return self.open_local(&|| cancel.load(Relaxed));
        };
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or("invalid preparation timeout")?;
        // DNS, local inventory reads and memory registration can block. This
        // helper cannot open output files, provision a bucket or issue an
        // object request. Once abandoned, it stops and releases its devices.
        let abandoned = Arc::new(AtomicBool::new(false));
        let stop = abandoned.clone();
        let give_up = |reason: &str| {
            abandoned.store(true, Relaxed);
            Err(StepError::Execution(reason.into()))
        };
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("spt-prepare".to_owned())
            .spawn(move || {
                let _ = tx.send(self.open_local(&|| stop.load(Relaxed)));
            })
            .map_err(|_| StepError::Execution("cannot start NIC preparation".into()))?;
        loop {
            if cancel.load(Relaxed) {
                return give_up("run cancelled");
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return give_up("NIC preparation timed out");
            };
            match rx.recv_timeout(remaining.min(std::time::Duration::from_millis(50))) {
                Ok(result) => {
                    let mut step = result?;
                    if let Some(target) = &mut step.target {
                        target.deadline = Some(deadline);
                    }
                    return Ok(step);
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                Err(_) => return Err(StepError::Execution("NIC preparation failed".into())),
            }
        }
    }

    fn open_local(self, stop: &dyn Fn() -> bool) -> Result<PreparedStep, StepError> {
        self.open(false, stop)?
            .ok_or_else(|| StepError::Execution("empty item input".into()))
    }

    // A worker with an empty finite slice or timed input participates in the
    // barrier but never opens a lane. Standalone empty files remain errors.
    fn open(
        self,
        participant: bool,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<PreparedStep>, StepError> {
        let Self {
            id,
            home,
            redacted,
            items,
            listing,
            integrity,
            mixed,
            op,
            recycle,
            batch,
            mock_root,
            target,
            output,
            mut limits,
            byte_limit,
            preparation_timeout: _,
            metrics,
            kind,
        } = self;
        let inventory = items.has_inventory();
        let (items, mix) = match mixed {
            Some(mixed) => {
                let (items, mix) = mixed.open(items, participant, limits.concurrency, stop)?;
                (items, Some(mix))
            }
            None => (items.open_until(stop)?, None),
        };
        // Nothing to verify is a result that the run itself has to judge.
        let nothing = items.is_empty() && integrity.is_some() && !participant;
        if items.is_empty() && !nothing {
            if participant && recycle && limits.duration.is_none() {
                return Err(
                    "recycling without a time limit requires an item per participant".into(),
                );
            }
            return Ok(None);
        }
        if !recycle
            && mix.is_none()
            && let Some(rows) = items.len()
        {
            limits.count = Some(limits.count.map_or(rows, |cap| cap.min(rows)));
        }
        let batch = batch.filter(|_| !nothing);
        let target = target.filter(|_| !nothing);
        let shuffle = match (batch, items.len()) {
            (Some(batch), Some(rows)) => Some(crate::shuffle::Shuffle::new(
                rows.min(limits.count.unwrap_or(rows)),
                batch,
            )?),
            _ => None,
        };
        let target = target
            .map(|t| {
                let bucket = driver::first_bucket(&items).map_err(|e| {
                    if inventory {
                        StepError::Execution(e)
                    } else {
                        StepError::Configuration(e)
                    }
                })?;
                let mut buckets = vec![bucket];
                for list in mix.iter().flat_map(mixed::Mix::lists) {
                    let other = driver::first_bucket(list).map_err(StepError::Execution)?;
                    if !buckets.contains(&other) {
                        buckets.push(other);
                    }
                }
                let payloads = match &mix {
                    Some(mix) => mix.payloads(&items),
                    None => vec![(op, items.sizes())],
                };
                t.resolve(buckets, &payloads, &mut limits, stop)
            })
            .transpose()?;
        let plan = Plan {
            items,
            shuffle,
            op,
            output: None,
            mock_root,
            storage_error: OnceLock::new(),
            mix: mix.map(|mix| mix.with_shards(limits.shards)),
        };
        Ok(Some(PreparedStep {
            id,
            home,
            redacted,
            plan,
            listing,
            integrity,
            target,
            output,
            limits,
            byte_limit,
            metrics,
            kind,
        }))
    }
}

impl PreparedStep {
    pub fn execute(self, cancel: &AtomicBool, publish: &Publisher) -> Result<(), String> {
        self.execute_share(cancel, publish, None)
    }

    fn execute_share(
        self,
        cancel: &AtomicBool,
        publish: &Publisher,
        share: Option<Share<'_>>,
    ) -> Result<(), String> {
        if cancel.load(Relaxed) {
            return Err("run cancelled".into());
        }
        let dir = artifacts::open(&self.home, &self.id, &self.redacted)?;
        let paths = self.target.as_ref().and_then(|target| target.paths.clone());
        let run = self.redacted["run"]["id"].as_i64();
        let id = self.id.clone();
        let result = self.run(dir.clone(), cancel, publish, share);
        if result.is_err()
            && let (Some(paths), Some(run)) = (paths, run)
            && !dir.join("nic.paths.csv").exists()
        {
            // The step already failed. A cleanup failure also quarantines
            // the process, so the next RDMA step reports it.
            let _ = paths.release();
            paths
                .write(&dir, run, &id, None)
                .map_err(|_| "cannot write NIC path evidence")?;
        }
        if result.is_err()
            && let Ok(mut log) = File::options().append(true).open(dir.join("errors.log"))
        {
            let _ = writeln!(
                log,
                "Step failed or was cancelled. Check the terminal operation counts."
            );
        }
        result
    }

    fn run(
        self,
        directory: PathBuf,
        cancel: &AtomicBool,
        publish: &Publisher,
        mut share: Option<Share<'_>>,
    ) -> Result<(), String> {
        let Self {
            id,
            redacted,
            mut plan,
            listing,
            integrity,
            output,
            target,
            limits,
            byte_limit,
            metrics,
            kind,
            ..
        } = self;
        let items = share.as_mut().and_then(|share| share.items.take());
        let created = output.clone().filter(|_| plan.mix.is_some());
        let mut output = items
            .map(integrity::Destination::Share)
            .or_else(|| output.map(integrity::Destination::Manifest));
        let listing = listing
            .zip(plan.items.listed())
            .map(|(settings, place)| listing::Listing::new(settings, place));
        let evidence = integrity
            .map(|settings| {
                let output = output.take();
                integrity::Evidence::start(settings, plan.op, &directory, listing, output)
            })
            .transpose()?
            .map(Arc::new);
        if let Some(output) = output {
            let file = match output {
                integrity::Destination::Share(file) => file,
                integrity::Destination::Manifest(path) => {
                    File::create_new(path).map_err(|_| "cannot create fresh item output")?
                }
            };
            plan.output = Some(Mutex::new(BufWriter::new(file)));
        }
        let paths = target.as_ref().and_then(|target| target.paths.clone());
        let client = target.map(|t| t.connect(cancel)).transpose()?;
        let listing = evidence.as_ref().and_then(|e| e.listing.as_ref());
        if let Some((listing, client)) = listing.zip(client.as_ref()) {
            let notes = listing.seed(client, limits.concurrency, cancel)?;
            artifacts::note(&directory, &id, &notes)
                .map_err(|_| "cannot write listing evidence")?;
        }
        let metrics = match &plan.mix {
            Some(mix) => {
                let notes = mix.notes.iter().map(|note| ("INFO", note.clone()));
                artifacts::log(&directory, "messages.log", mixed::SOURCE, notes)
                    .map_err(|_| "cannot write the notes of the step")?;
                if let Some(warning) = mix.warning.as_ref().filter(|_| share.is_none()) {
                    mixed::warn(&directory, &id, warning)?;
                }
                let ops = mix.operations();
                metrics.start_mixed(&id, ops, limits.concurrency, limits.shards)
            }
            None => metrics.start(&id, plan.op, limits.concurrency, limits.shards),
        };
        let step = Arc::new(Step {
            plan: Arc::new(plan),
            client,
            byte_limit,
            paths: paths.clone(),
            metrics,
            directory,
            publish: publish.clone(),
            progress: share.as_ref().map(|share| share.progress.clone()),
            last_publish: Mutex::new(Instant::now()),
            kind,
        });
        let mut report = if let Some(paths) = paths.clone() {
            let work = driver::paths::Bound {
                step: step.clone(),
                paths,
                shards: limits.shards,
                evidence: evidence.clone(),
            };
            spt_engine::run(Arc::new(work), limits, cancel)?
        } else if let Some(evidence) = &evidence {
            let work = integrity::Checked {
                step: step.clone(),
                evidence: evidence.clone(),
            };
            if step.plan.items.is_empty() {
                spt_engine::Report {
                    stop: Stop::Exhausted,
                    totals: Default::default(),
                    error: None,
                }
            } else {
                spt_engine::run(Arc::new(work), limits, cancel)?
            }
        } else if step.plan.mix.is_some() {
            spt_engine::run(Arc::new(mixed::Mixed(step.clone())), limits, cancel)?
        } else {
            spt_engine::run(step.clone(), limits, cancel)?
        };
        // The measured time ends before the devices are released.
        step.metrics.finish();
        if let Some(paths) = &paths
            && let Err(reason) = paths.release()
        {
            report.error.get_or_insert(reason);
        }
        if let Some(share) = &share
            && let Some(cut) = step.metrics.progress()
        {
            share.progress.publish(cut);
        }
        let flushed = step
            .plan
            .output
            .as_ref()
            .map(|out| out.lock().unwrap().flush())
            .transpose();
        let listing = evidence.as_ref().and_then(|e| e.listing.as_ref());
        let found = listing.map(listing::Listing::found);
        artifacts::finish(&step, &redacted, &id, limits.shards, &report, found)
            .map_err(|_| "cannot write terminal evidence")?;
        flushed.map_err(|_| "cannot flush item handoff")?;
        let (ok, failed, _) = step.metrics.totals();
        let totals = report.totals;
        let cancelled = report.stop == Stop::Cancelled || cancel.load(Relaxed);
        // The metrics of a listing count what its pages named.
        let expected = found.map_or(Some(totals.accepted), |found| found.entries());
        let reconciled =
            totals.is_terminally_reconciled() && (Some(ok), failed) == (expected, totals.failed);
        if let Some(listing) = listing
            && reconciled
            && report.stop == Stop::Exhausted
            && failed == 0
            && let Some(reason) = listing.gap()
        {
            report.error.get_or_insert(reason.into());
        }
        let stalled = report.stop == Stop::NoByteProgress;
        let whole = !stalled && report.error.is_none() && reconciled;
        if kind != StepKind::Precondition {
            step.metrics
                .write_artifacts(&step.directory)
                .map_err(|_| "cannot write step results")?;
        }
        let shared = share.is_some();
        if let Some(share) = share {
            step.metrics.export(share.statistics)?;
        }
        // The other results are on disk, so that a failure here hides none.
        let corrupt = evidence.as_ref().map_or(0, |evidence| evidence.corrupt());
        let proven = evidence
            .map(|evidence| {
                let end = integrity::Outcome {
                    succeeded: found.map_or(ok, |found| found.objects),
                    delete_markers: found.unwrap_or_default().delete_markers,
                    failed,
                    complete: whole && !cancelled,
                };
                Arc::into_inner(evidence)
                    .ok_or("integrity evidence is still in use")?
                    .finish(&step.directory, &end, cancel)
            })
            .transpose();
        if let Err(reason) = proven {
            report.error.get_or_insert(reason);
        }
        let mut final_row = step.metrics.json();
        if let Some(path) = created.filter(|_| whole && !cancelled && !shared) {
            mixed::conclude(&step.directory, &id, &path, &final_row)?;
        }
        if let Some(reason) = step.plan.storage_error.get() {
            File::options()
                .append(true)
                .open(step.directory.join("errors.log"))
                .and_then(|mut log| {
                    writeln!(
                        log,
                        "{failed} storage operations failed. First error: {reason}"
                    )
                })
                .map_err(|_| "cannot write storage failure evidence")?;
        }
        if corrupt > 0 {
            File::options()
                .append(true)
                .open(step.directory.join("errors.log"))
                .and_then(|mut log| {
                    let read = totals.accepted + totals.failed;
                    writeln!(log, "{}", integrity::damage(corrupt, read))
                })
                .map_err(|_| "cannot write integrity failure evidence")?;
        }
        if report.stop == Stop::NoByteProgress {
            File::options()
                .append(true)
                .open(step.directory.join("errors.log"))
                .and_then(|mut log| writeln!(log, "{NO_PROGRESS}"))
                .map_err(|_| "cannot write byte progress failure evidence")?;
        }
        // No objects can be the right answer of a listing.
        let nothing = step.plan.items.is_empty() || (found.is_some() && totals.accepted > 0);
        drop(step);
        // A reconciled partial result still feeds the successful inventory
        // to subsequent phases. Qualification independently requires zero failures.
        let succeeded = whole && report.error.is_none() && (ok > 0 || nothing);
        let state = if cancelled {
            "STOPPED"
        } else if succeeded {
            "COMPLETED"
        } else {
            "FAILED"
        };
        set_state(&mut final_row, state);
        publish(final_row);
        if let Some(msg) = report.error {
            return Err(msg);
        }
        if cancelled {
            return Err("run cancelled".into());
        }
        if !reconciled {
            return Err("step ended with unreconciled operations".into());
        }
        if stalled {
            return Err(NO_PROGRESS.into());
        }
        if ok == 0 && !nothing {
            return Err(format!("step failed ({ok} succeeded, {failed} failed)"));
        }
        Ok(())
    }
}

pub mod distributed;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod participant;
