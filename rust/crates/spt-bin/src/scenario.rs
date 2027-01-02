use crate::{
    CANCELLED, UNRECONCILED, artifacts,
    driver::{
        self, Payloads, Plan, Step,
        buckets::Targets,
        by_bucket::{self, Located},
        carrier::Carrier,
        cells, deletes as removal,
        gone::Gone,
        integrity, listing, mixed, pace, ranges, retry,
        search::Searcher,
        selecting::Selecting,
        serial::{Serial, Serially},
        split, stages,
        tables::Tables,
        traces,
    },
    order::{Order, Random, Shuffle},
    settings,
};
use serde_json::{Value, json};
use spt_api::Publisher;
use spt_config::Config;
use spt_core::{MOST_LOADS, OpType, StepKind};
use spt_data::{ItemError, ItemPlan, Items, Names, Told};
use spt_engine::{Control, Stop, Workload};
use spt_metrics::native::MetricsConfig;
use spt_nic::pool::Group;
use std::{
    collections::{HashMap, HashSet},
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const CUT_SHORT: &str = "the scenario stopped a LIST that selects objects before its end";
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

/// The settings of a step.
pub struct Resolved {
    pub config: Config,
    pub kind: StepKind,
    /// The complete settings of each load, if the step has several.
    pub loads: Vec<Config>,
}

impl Resolved {
    pub fn ordinary(config: Config) -> Self {
        Self {
            config,
            kind: StepKind::Ordinary,
            loads: Vec::new(),
        }
    }

    /// What the step runs: its loads, or only itself.
    pub fn each(&self) -> &[Config] {
        if self.kind.several() {
            &self.loads
        } else {
            std::slice::from_ref(&self.config)
        }
    }

    fn each_mut(&mut self) -> &mut [Config] {
        if self.kind.several() {
            &mut self.loads
        } else {
            std::slice::from_mut(&mut self.config)
        }
    }

    fn into_each(self) -> Vec<Config> {
        if self.kind.several() {
            self.loads
        } else {
            vec![self.config]
        }
    }

    /// The loads that a worker got. As in `Scenario::resolve`, the last one
    /// names the step.
    fn received(kind: StepKind, mut loads: Vec<Config>) -> Option<Self> {
        let config = if kind.several() {
            loads.last()?.clone()
        } else {
            loads.pop()?
        };
        Some(Self {
            config,
            kind,
            loads,
        })
    }

    /// What config.yaml shows. As in v5, only weighted loads are in it.
    fn documents(&self) -> Vec<Value> {
        let weighted = self.kind == StepKind::Weighted;
        let loads = self.loads.iter().filter(|_| weighted);
        std::iter::once(&self.config)
            .chain(loads)
            .map(Config::redacted)
            .collect()
    }
}

/// The place of a load in its step.
#[derive(Clone, Copy)]
struct Place {
    kind: StepKind,
    index: usize,
    loads: usize,
    /// It ends with a load after it, which has a limit.
    ended: bool,
}

impl Place {
    /// The load before this one finds its objects.
    fn handed(self) -> bool {
        self.kind == StepKind::Pipeline && self.index > 0
    }

    /// Objects that it finishes go to the next load, and not to a file.
    fn hands_over(self) -> bool {
        self.kind == StepKind::Pipeline && self.index + 1 < self.loads
    }

    fn explain(self, error: StepError) -> StepError {
        let say = |reason| match self.kind.several() {
            true => format!("load {}: {reason}", self.index + 1),
            false => reason,
        };
        match error {
            StepError::Configuration(reason) => StepError::Configuration(say(reason)),
            StepError::Execution(reason) => StepError::Execution(say(reason)),
        }
    }
}

/// All static checks have passed. Opening a generated inventory must wait
/// until its producing step has closed the file.
pub struct ValidatedStep {
    id: String,
    home: PathBuf,
    documents: Vec<Value>,
    preparation_timeout: Option<std::time::Duration>,
    kind: StepKind,
    /// A step has one, unless its kind says otherwise.
    loads: Vec<ValidatedLoad>,
}

struct ValidatedLoad {
    /// Of the step, unless a weighted load has its own.
    id: String,
    redacted: Value,
    place: Place,
    stage: Option<stages::Settings>,
    items: ItemPlan,
    /// Somebody has to find the items first.
    search: Option<Searcher>,
    listing: Option<listing::Settings>,
    integrity: Option<integrity::Settings>,
    mixed: Option<mixed::Settings>,
    ranges: Option<ranges::Settings>,
    cells: Option<cells::Settings>,
    /// Its objects get other content each time that they come again.
    renews: bool,
    /// That, or it updates them.
    changes: bool,
    split: Option<split::Settings>,
    /// How often it tries a failed operation again.
    retries: Option<u32>,
    /// It may not fail more often than it succeeds.
    fail_rate: bool,
    deletes: Option<removal::Settings>,
    op: OpType,
    /// It never runs out of existing objects.
    recycle: bool,
    /// It takes any of them, and leaves none out.
    random: bool,
    /// An object that comes again is in the list as often.
    duplicates: bool,
    batch: Option<u64>,
    mock_root: Option<String>,
    /// The name of an object can have its version.
    versions: bool,
    /// The objects are files.
    files: bool,
    /// What the step works on, if not on objects.
    tables: Option<Arc<Tables>>,
    /// The requests are for the tags of objects.
    tags: bool,
    target: Option<driver::TargetSettings>,
    output: Option<PathBuf>,
    /// Somebody wants a list of the finished objects, in `output` or in a file
    /// that the controller of a worker writes.
    listed: bool,
    limits: spt_engine::Limits,
    byte_limit: Option<u64>,
    metrics: MetricsConfig,
    traces: traces::Wanted,
}

pub struct PreparedStep {
    id: String,
    home: PathBuf,
    documents: Vec<Value>,
    kind: StepKind,
    loads: Vec<PreparedLoad>,
    traces: traces::Traces,
}

struct PreparedLoad {
    id: String,
    redacted: Value,
    stage: Option<stages::Settings>,
    plan: Plan,
    /// It can work on an object more than once.
    repeats: bool,
    random: bool,
    /// That, and it lists each of them once.
    once: bool,
    listing: Option<listing::Settings>,
    integrity: Option<integrity::Settings>,
    target: Option<driver::Target>,
    output: Option<PathBuf>,
    limits: spt_engine::Limits,
    byte_limit: Option<u64>,
    metrics: MetricsConfig,
    /// What the log of the step says about its preparation.
    notes: Vec<artifacts::Note>,
}

/// Existing objects that a worker got from its controller.
#[derive(Default)]
struct Received {
    items: Option<ItemPlan>,
    /// Those that a mixed step deletes before the ones that it creates.
    deletes: Option<ItemPlan>,
    /// The controller wants a list of the finished ones.
    listed: bool,
}

/// A mixed step has a row for each of its operations.
fn rows(rows: &Value) -> &[Value] {
    match rows {
        Value::Array(rows) => rows,
        row => std::slice::from_ref(row),
    }
}

fn rows_mut(rows: &mut Value) -> &mut [Value] {
    match rows {
        Value::Array(rows) => rows,
        row => std::slice::from_mut(row),
    }
}

fn set_state(rows: &mut Value, state: &str) {
    for row in rows_mut(rows) {
        row["state"] = json!(state);
    }
}

/// The files that a worker gives to its controller. They have no names, so
/// nothing else can change them.
struct Share<'a> {
    statistics: &'a mut File,
    /// What it did in each of several buckets.
    buckets: &'a mut File,
    /// For each load, if it lists its objects.
    items: Vec<Option<File>>,
    progress: spt_cluster::session::Progress,
    /// Only for a step that deletes: its journal, and what it found.
    deletes: &'a mut Option<[File; 2]>,
    /// Another worker misses an object, so none does its work.
    withheld: bool,
}

pub struct Scenario {
    pub base: Config,
    pub home: PathBuf,
    pub trusted: bool,
    pub cancel: Arc<AtomicBool>,
    pub publish: Publisher,
    /// Only the objects of these buckets may be in the item lists of its steps.
    pub allowed: Option<Arc<Allowed>>,
}

/// The buckets of a replay. Its archive can name any list of this host, and a
/// step could delete what that names.
pub struct Allowed {
    /// The one of the user.
    pub bucket: String,
    /// What the steps may use besides it.
    pub others: HashSet<String>,
}

impl Allowed {
    /// What the settings of a load take their objects from.
    pub fn lists(config: &Config) -> impl Iterator<Item = &std::path::Path> {
        let (item, load) = (&config.values()["item"], &config.values()["load"]);
        let lists = [
            &item["input"]["file"],
            &load["op"]["delete"]["input"]["file"],
        ];
        let lists = lists.into_iter().filter_map(Value::as_str);
        lists.filter(|list| !list.is_empty()).map(AsRef::as_ref)
    }

    /// Refuse a `list` with objects in any other bucket.
    pub fn check(&self, base: &Config, list: &std::path::Path) -> Result<(), String> {
        let shown = list.display();
        let items = ItemPlan::existing(base.values(), &list.to_string_lossy())
            .and_then(ItemPlan::open)
            .map_err(|e| format!("the list {shown} {e}"))?;
        let buckets = items.buckets();
        let own = |name: &str| ["", &self.bucket].contains(&name) || self.others.contains(name);
        match buckets.names().iter().find(|name| !own(name)) {
            Some(other) => Err(format!(
                "the list {shown} names objects of the bucket {other:?}, and this replay is for \
                 {:?}",
                self.bucket
            )),
            None => Ok(()),
        }
    }
}

impl Scenario {
    /// Check the request policy of the settings that all steps start from.
    /// What not every kind of step allows is judged with the steps.
    pub fn check_base(&self) -> Result<(), StepError> {
        if !self.trusted {
            settings::verify(self.base.values(), false)?;
        }
        Ok(())
    }

    /// Check request policy before adding the administrator's worker list.
    pub fn check_submission(&self, step: &Resolved) -> Result<(), StepError> {
        if !self.trusted {
            for load in step.each() {
                settings::verify(load.values(), false)?;
            }
        }
        Ok(())
    }

    pub fn script(&self, source: &str) -> Result<(), String> {
        beside::script(self, self, source)
    }

    pub fn step(&self, class: &str, overlay: &Value) -> Result<(), String> {
        self.prepare(class, overlay)
            .map_err(StepError::message)?
            .execute(&self.cancel, &self.publish)
    }

    pub fn prepare(&self, class: &str, overlay: &Value) -> Result<PreparedStep, StepError> {
        self.validate(class, overlay, &[])?
            .prepare_until(&self.cancel)
    }

    /// A step that the command line has planned.
    pub fn validate(
        &self,
        class: &str,
        overlay: &Value,
        loads: &[Value],
    ) -> Result<ValidatedStep, StepError> {
        self.validated(&self.resolve(class, std::slice::from_ref(overlay), loads)?)
    }

    /// Nothing is used or created yet.
    pub fn validated(&self, step: &Resolved) -> Result<ValidatedStep, StepError> {
        ValidatedStep::resolved(step, self.home.clone(), self.trusted, Vec::new())
    }

    /// The settings of a step of `class`, which a script has given `overlays`
    /// and then `appended`.
    pub fn resolve(
        &self,
        class: &str,
        overlays: &[Value],
        appended: &[Value],
    ) -> Result<Resolved, StepError> {
        if self.cancel.load(Relaxed) {
            return Err(StepError::Execution(CANCELLED.into()));
        }
        let mut config = self.base.for_step()?;
        let kind = match class {
            "PreconditionLoad" => StepKind::Precondition,
            "MixedLoad" => StepKind::Mixed,
            "PipelineLoad" => StepKind::Pipeline,
            "WeightedLoad" => StepKind::Weighted,
            _ => StepKind::Ordinary,
        };
        let op = match class {
            "Load" | "MixedLoad" | "PipelineLoad" | "WeightedLoad" => None,
            "PreconditionLoad" | "CreateLoad" => Some("create"),
            "ReadLoad" | "ReadVerifyLoad" | "ReadRandomRangeLoad" | "ReadVerifyRandomRangeLoad" => {
                Some("read")
            }
            "UpdateLoad" | "UpdateRandomRangeLoad" => Some("update"),
            "StatLoad" => Some("stat"),
            "DeleteLoad" => Some("delete"),
            "ListLoad" => Some("list"),
            "NoopLoad" => Some("noop"),
            _ => return Err("unsupported native load step".into()),
        };
        if let Some(name) = op {
            config.merge(&json!({"load":{"op":{"type":name}}}))?;
        }
        if class.contains("Verify") {
            config.merge(&json!({"item":{"data":{"verify":true}}}))?;
        }
        if class.contains("RandomRange") {
            config.merge(&json!({"item":{"data":{"ranges":{"random":1}}}}))?;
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
        if kind.several() && !kind.allows(appended.len()) {
            return Err(
                format!("{class} needs 1 to {MOST_LOADS} loads, add each with append()").into(),
            );
        }
        // Each load lies over the settings of the step alone. As in v5, the
        // time limit is that of the step, and only weighted loads can have
        // IDs of their own. They all belong to the same run.
        let run = config.values()["run"]["id"].clone();
        let step = &config.values()["load"]["step"];
        let (id, time) = (step["id"].clone(), step["limit"]["time"].clone());
        let mut loads = Vec::with_capacity(appended.len());
        let mut own = Vec::with_capacity(appended.len());
        for settings in appended {
            let (mut load, has_path) = config.with(settings)?;
            own.push(has_path);
            load.merge(&json!({"load":{"step":{"limit":{"time":time}}},"run":{"id":run}}))?;
            if kind != StepKind::Weighted {
                load.merge(&json!({"load":{"step":{"id":id}}}))?;
            }
            loads.push(load);
        }
        match kind {
            // As in v5, a mixed step runs the last load that it is given.
            StepKind::Mixed => config = loads.pop().unwrap_or(config),
            // Likewise, the last load names the step.
            StepKind::Weighted => {
                let last = loads
                    .last()
                    .map(|load| &load.values()["load"]["step"]["id"]);
                config.merge(&json!({"load":{"step":{"id":last}}}))?;
            }
            _ => {}
        }
        if !kind.several() {
            loads.clear();
        }
        let mut known = HashMap::new();
        // The others do not need it, and neither does a load that never runs.
        let creates = |config: &Config| {
            let v = config.values();
            let weighted = kind != StepKind::Weighted
                || stages::Settings::parse(v).is_ok_and(|stage| stage.has_weight());
            settings::operation(v, kind) == Ok(OpType::Create) && weighted
        };
        let mut others = Vec::new();
        if !loads.is_empty() {
            others.push(&mut config);
        } else if creates(&config) {
            config.settle_output(&mut known)?;
        }
        // As in v5, loads share only the path that the step gives them. Once one
        // of them has evaluated it, the step and the others have it too.
        for (load, own) in loads.iter_mut().zip(own) {
            match (creates(load), own) {
                (true, true) => load.settle_output(&mut HashMap::new())?,
                (true, false) => load.settle_output(&mut known)?,
                (false, true) => {}
                (false, false) => others.push(load),
            }
        }
        for config in others {
            config.share_output(&known);
        }
        let step = Resolved {
            config,
            kind,
            loads,
        };
        for load in step.each() {
            load.check()?;
        }
        // Commands and earlier steps are done by now, and the step is next.
        if let Some(allowed) = &self.allowed {
            let lists = step.each().iter().flat_map(Allowed::lists);
            for list in lists.filter(|list| list.exists()) {
                allowed.check(&self.base, list)?;
            }
        }
        Ok(step)
    }
}

fn step_id(config: &Config) -> Result<String, StepError> {
    let id = config.values()["load"]["step"]["id"]
        .as_str()
        .ok_or("invalid load.step.id")?;
    spt_config::validate_step_id(id)?;
    Ok(id.to_owned())
}

/// Nobody has evaluated the path of new objects for a load that never runs, and
/// the text of an expression can be anything.
fn elsewhere(v: &Value) -> Option<Value> {
    let path = v["item"]["output"]["path"].as_str()?;
    spt_core::buckets::has_marker(path).then(|| {
        let mut v = v.clone();
        v["item"]["output"]["path"] = "/unused".into();
        v
    })
}

/// Whether an item list can have this name.
fn check_listed(name: &str, op: OpType) -> Result<(), String> {
    if !name.contains(spt_data::UNLISTED) {
        return Ok(());
    }
    let settings = match op {
        OpType::Create => "item.naming.prefix and item.output.path",
        _ => "item.input.path",
    };
    Err(format!(
        "{settings} cannot have a comma or a line break, nor can a name in an integrity manifest or a version there, which cannot have '/' or '~' either, because an item.output.file cannot list such objects"
    ))
}

/// Each of the names that a load generates on all hosts, up to so many on each,
/// has to be a new one, as the step changes what the objects have.
fn check_names(shares: &[(Names, Option<u64>)]) -> Result<(), String> {
    if shares.iter().any(|(names, _)| names.are_open()) {
        return Err("item.naming.prefix ends with an expression that changes, so several objects could get the same name, and the step changes the data of its objects, for which each needs a name of its own. End the prefix with a character such as '-' or '/'".into());
    }
    if spt_data::repeat_names(shares) {
        return Err("item.naming gives the same name to several objects, and the step changes the data of its objects, for which each needs a name of its own".into());
    }
    Ok(())
}

impl ValidatedStep {
    /// On a worker, `received` has the existing objects of each load.
    fn resolved(
        step: &Resolved,
        home: PathBuf,
        trusted: bool,
        received: Vec<Received>,
    ) -> Result<Self, StepError> {
        let configs = step.each();
        let mut received = received.into_iter();
        let mut loads: Vec<ValidatedLoad> = Vec::with_capacity(configs.len());
        let limited: Vec<_> = configs
            .iter()
            .map(|config| step.kind == StepKind::Pipeline && settings::is_limited(config.values()))
            .collect();
        let mut preparation_timeout = None;
        for (index, config) in configs.iter().enumerate() {
            let place = Place {
                kind: step.kind,
                index,
                loads: configs.len(),
                ended: limited[index + 1..].contains(&true),
            };
            let received = received.next().unwrap_or_default();
            let load = ValidatedLoad::resolved(config, &home, trusted, place, received)
                .map_err(|error| place.explain(error))?;
            if driver::paths::requested(config.values()) {
                let timeout = spt_cluster::fleet::preparation_timeout(config.values())?;
                preparation_timeout = preparation_timeout.max(Some(timeout));
            }
            loads.push(load);
        }
        if step.kind == StepKind::Pipeline {
            // A NOOP passes the names on as they are, so it goes by the storage
            // that the load before it works on.
            let mut files = loads[0].files;
            for load in &mut loads[1..] {
                match load.op {
                    OpType::Noop => load.files = files,
                    _ => files = load.files,
                }
            }
            // The last load lists the objects that the first one names.
            if loads.last().is_some_and(|load| load.listed) {
                loads[0].items.will_be_listed();
            }
        }
        loads::check(&loads)?;
        if step.kind == StepKind::Pipeline && loads.iter().any(|load| load.changes) {
            // The list of the first one has the objects of all, and says what
            // they have in one place.
            let acts = loads
                .iter()
                .zip(configs)
                .filter(|(load, _)| load.op != OpType::Noop);
            let mut places = acts.map(|(_, config)| {
                let driver = &config.values()["storage"]["driver"]["type"];
                // The others are all drivers of an S3 service.
                let own = driver.as_str().filter(|d| ["fs", "dummy-mock"].contains(d));
                own.unwrap_or("s3")
            });
            let place = places.next();
            if places.any(|other| Some(other) != place) {
                return Err("the loads of a pipeline that changes the data of objects cannot work in several kinds of storage, as its objects have something else in each".into());
            }
            loads[0].items.changed_once(place == Some("fs"));
        }
        for load in &loads {
            if let Some(names) = load.names() {
                check_names(&[names])?;
            }
        }
        Ok(Self {
            id: step_id(&step.config)?,
            home,
            documents: step.documents(),
            preparation_timeout,
            kind: step.kind,
            loads,
        })
    }
}

impl ValidatedLoad {
    /// Whether the other loads of its step get all the operations.
    fn is_disabled(&self) -> bool {
        self.place.kind == StepKind::Weighted && self.stage.is_some_and(|stage| !stage.has_weight())
    }

    /// The names that it generates for objects which the step changes, and how
    /// many of them.
    fn names(&self) -> Option<(Names, Option<u64>)> {
        let names = self.items.names()?;
        self.items
            .is_changed()
            .then_some((names, self.limits.count))
    }

    fn resolved(
        config: &Config,
        home: &std::path::Path,
        trusted: bool,
        place: Place,
        received: Received,
    ) -> Result<Self, StepError> {
        let v = config.values();
        let kind = place.kind;
        settings::verify(v, trusted)?;
        let id = step_id(config)?;
        let mut metrics = MetricsConfig::parse(v).map_err(|e| e.to_string())?;
        let op = settings::operation(v, kind)?;
        if place.handed() && matches!(op, OpType::Create | OpType::List) {
            let op = op.as_str();
            return Err(format!("only the first load of a pipeline can be a {op}").into());
        }
        driver::buckets::validate(v, op, kind)?;
        driver::special::validate(v, op, kind)?;
        driver::files::validate(v, op)?;
        driver::tables::validate(v, op, kind)?;
        metrics = driver::buckets::measure(metrics, v)?;
        let ranges = ranges::Settings::parse(v, op, kind)?;
        let cells = cells::Settings::parse(v, op, kind)?;
        let renews = cells::renews(v, op, kind)?;
        let split = split::Settings::parse(v, op, kind)?;
        let retries = retry::parse(v, op, kind)?;
        let deletes = removal::Settings::parse(v, op, kind)?;
        let traces = traces::Wanted::parse(v, deletes.is_some())?;
        let mut integrity = integrity::Settings::parse(v, op, kind)?;
        let mut listing = (op == OpType::List)
            .then(|| listing::Settings::parse(v))
            .transpose()?;
        // Otherwise it only measures them.
        let selects = listing.is_some() && integrity.is_some();
        if listing.is_some() && !selects {
            listing::validate(v, kind)?;
        }
        let stage = kind.several().then(|| stages::Settings::parse(v));
        let stage = stage.transpose()?;
        let never = kind == StepKind::Weighted && stage.is_some_and(|stage| !stage.has_weight());
        let elsewhere = never.then(|| elsewhere(v)).flatten();
        let mut mixed = None;
        let items = match (received.items, &mut integrity) {
            (pool, _) if kind == StepKind::Mixed => {
                let (settings, items) = mixed::Settings::parse(v, pool, received.deletes)?;
                mixed = Some(settings);
                items
            }
            (Some(items), _) => items,
            _ if place.handed() => ItemPlan::handed(v, op.as_str())?,
            _ if listing.is_some() => ItemPlan::listing(v)?,
            (None, Some(integrity)) if op != OpType::Create => {
                ItemPlan::canonical(v, op.as_str(), integrity.origin.take())?
            }
            _ => ItemPlan::parse(elsewhere.as_ref().unwrap_or(v), op.as_str())?,
        };
        if driver::files::are_used(v) {
            driver::files::check(&items, op, mixed.as_ref())?;
            if let Some(files) = items.base_directory() {
                artifacts::check_directory(home, &files)?;
            }
        }
        if deletes.is_some() {
            // It has evidence of its own.
            integrity = None;
        }
        // The loads beside it can have the same naming settings, or work on
        // objects that an earlier step with these settings has created.
        let mut items = match kind {
            StepKind::Weighted => items.apart(),
            _ => items,
        };
        // New objects never come again.
        let changes = renews && items.has_inventory() || op == OpType::Update && cells.is_some();
        // A load without operations changes none.
        if changes && !never {
            items.changed_once(driver::files::are_used(v));
        } else if !never {
            items.copied(driver::files::are_used(v));
        }
        // The lists of a mixed step never end, and its items are always new.
        let finite = items.has_inventory() && mixed.is_none();
        // So do those of a LIST step.
        let recycle =
            v["load"]["op"]["recycle"]["mode"] == true && mixed.is_none() && listing.is_none();
        let random = Random::is_asked(v) && mixed.is_none();
        if random {
            let refusal = if op != OpType::Read {
                let op = op.as_str();
                Some(format!(
                    "is only for READ, not {op}. For spt run read there is --random-objects"
                ))
            } else if recycle {
                Some(
                    "needs load.op.recycle.mode=false, as it never runs out of objects anyway"
                        .into(),
                )
            } else if v["load"]["op"]["shuffle"] == true {
                Some("is unavailable with load.op.shuffle".into())
            } else if integrity.is_some() {
                Some("is unavailable with storage.integrity.mode=metadata, which reads each object once".into())
            } else if place.handed() || place.hands_over() {
                Some(
                    "is unavailable for the loads of a pipeline, which pass their objects on"
                        .into(),
                )
            } else if !finite {
                Some("needs existing objects, such as those of item.input.file".into())
            } else {
                None
            };
            if let Some(reason) = refusal {
                return Err(format!("{} {reason}", Random::SETTING).into());
            }
        }
        let recycle = recycle || random;
        let mut limits = settings::limits(v)?;
        if mixed.is_some() {
            limits.rate = 0.;
        }
        if deletes.is_some() {
            // Its budget is about objects.
            limits.fail_limit = None;
        }
        if limits.leaves && (integrity.is_some() || deletes.is_some()) {
            return Err("load.op.wait.finish=false is unavailable for a step that has to know what became of each object, as with storage.integrity.mode=metadata or load.op.delete.standalone=true".into());
        }
        let bytes = settings::byte_limit(v)?;
        // Pages have no size.
        let byte_limit = (bytes > 0 && (listing.is_none() || selects)).then_some(bytes);
        if let Some(listing) = listing.as_mut().filter(|_| bytes > 0) {
            listing.sized = true;
        }
        // A listing that ends early would pass for a complete selection.
        for (limited, key) in [
            (limits.count.is_some(), "load.op.limit.count"),
            (limits.duration.is_some(), "load.step.limit.time"),
            (byte_limit.is_some(), "load.step.limit.size"),
        ] {
            if selects && limited {
                return Err(format!(
                    "a metadata-mode LIST requires {key}=0. Use storage.integrity.selection.maxCount to select fewer objects"
                )
                .into());
            }
        }
        let removes = op == OpType::Delete && !driver::special::has_tags(v);
        if removes && (!finite || recycle) {
            return Err("cleanup requires a finite item list without recycling".into());
        }
        // New items never repeat. A step without any limit runs until somebody
        // stops it, but one with a limit has to reach it.
        let ends = if finite { !recycle } else { place.ended };
        if byte_limit.is_some() && limits.count.is_none() && limits.duration.is_none() && !ends {
            // A real GET measures its response, independently of the nominal size.
            let generated_empty = !finite
                && items.size() == 0
                && !spt_core::uses_tables(v)
                && (op == OpType::Create || v["storage"]["driver"]["type"] == "dummy-mock");
            let bodyless = match &mixed {
                Some(mixed) => {
                    !mixed.has(OpType::Read) && (generated_empty || op != OpType::Create)
                }
                None => driver::special::is_bodyless(v, op) || generated_empty,
            };
            if bodyless {
                return Err("a bodyless step needs a count, duration or finite item input".into());
            }
        }
        let batch = if v["load"]["op"]["shuffle"] == true && mixed.is_none() {
            let refusal = if op == OpType::List {
                Some("a LIST step")
            } else if spt_core::uses_tables(v) {
                Some("the s3-tables storage driver")
            } else if place.handed() {
                Some("a load of a pipeline that gets its objects from the one before")
            } else {
                None
            };
            if let Some(what) = refusal {
                return Err(format!("load.op.shuffle is unavailable for {what}").into());
            }
            let batch = v["load"]["batch"]["size"].as_u64().unwrap_or_default();
            Shuffle::validate(batch)?;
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
                output.or_else(|| Some(home.join("log").join(&id).join(mixed::OUTPUT)))
            }
            _ => output.filter(|_| !place.hands_over()),
        };
        let duplicates = v["load"]["op"]["output"]["duplicates"] == true;
        let fail_rate = v["load"]["op"]["limit"]["fail"]["rate"] == true && deletes.is_none();
        // Only an object that comes again can have several rows.
        if duplicates && recycle && !random && finite && (output.is_some() || place.hands_over()) {
            let reason = if place.hands_over() {
                Some("a load of a pipeline that hands on the objects it repeats")
            } else if changes {
                Some(
                    "a load that changes the data of its objects, as each row would need what its object had then",
                )
            } else if integrity.is_some() {
                Some("storage.integrity.mode=metadata, whose lists have each object once")
            } else {
                None
            };
            if let Some(what) = reason {
                let text = format!("load.op.output.duplicates is unavailable for {what}");
                return Err(text.into());
            }
        }
        if mixed.is_some() && items.is_evaluated() {
            return Err("item.output.path and item.naming.prefix of a mixed step cannot have expressions such as ${...} or #{...}".into());
        }
        items.evaluate(|text| {
            let text = spt_config::Template::parse(text)?;
            Ok(Box::new(move || text.now().map_err(Into::into)))
        })?;
        let listed = output.is_some() || received.listed;
        if listed && integrity.is_none() {
            items.will_be_listed();
        }
        let target = driver::TargetSettings::from_config(v, op)?;
        let tables = Tables::open(v)?;
        let pool = match &mixed {
            Some(mixed) => mixed.pool(&items),
            None => &items,
        };
        let search = (pool.search())
            .map(|search| {
                let client = || match &target {
                    Some(target) => Ok(target.errands()),
                    None => driver::errands(v),
                };
                let into = items.copies_to();
                let searcher = Searcher::new(v, op, search, into, limits.count, client)?;
                // Any object can be the next one of these.
                Ok::<_, String>(match mixed.is_some() || random {
                    true => searcher.for_all(),
                    false => searcher,
                })
            })
            .transpose()?;
        if target.is_some() && !items.has_inventory() {
            let mut prefix = String::new();
            items.preview_path(None, &mut prefix)?;
            driver::bucket_name(&prefix)?;
        }
        let mock_root = (op == OpType::Create && v["storage"]["driver"]["type"] == "dummy-mock")
            .then(|| {
                let base = v["item"]["output"]["path"].as_str().unwrap_or("");
                let base = base.trim_matches('/');
                if base.is_empty() {
                    "/".into()
                } else {
                    format!("/{base}/")
                }
            });
        let longest = items.longest_path(limits.count);
        if target.is_some()
            && let Some(longest) = &longest
        {
            driver::check_key(longest)?;
        }
        if output.is_some()
            && integrity.is_none()
            && let Some(name) = longest.or_else(|| items.base_path())
        {
            check_listed(driver::listed_name(&name, mock_root.as_deref()), op)?;
        }
        if never {
            metrics.leave_out();
        }
        Ok(Self {
            id,
            redacted: config.redacted(),
            place,
            stage,
            items,
            search,
            listing,
            integrity,
            mixed,
            ranges,
            cells,
            renews,
            changes,
            split,
            retries,
            fail_rate,
            deletes,
            op,
            recycle,
            random,
            duplicates,
            batch,
            mock_root,
            versions: spt_core::versions::are_used(v),
            tags: target.is_some() && driver::special::has_tags(v),
            files: driver::files::are_used(v),
            tables,
            target,
            listed,
            output,
            limits,
            byte_limit,
            metrics,
            traces,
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
                return give_up(CANCELLED);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return give_up("NIC preparation timed out");
            };
            match rx.recv_timeout(remaining.min(std::time::Duration::from_millis(50))) {
                Ok(result) => {
                    let mut step = result?;
                    for target in step.targets() {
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
        let n = self.loads.len();
        let mut loads: Vec<PreparedLoad> = Vec::with_capacity(n);
        // They share the memory for payloads over RDMA.
        let moves = self.loads.iter().filter(|load| load.uses_buffers()).count();
        let group = self.kind.several().then(|| Group::new(moves));
        // The later loads of a pipeline look at the objects of the first.
        let mut views = Vec::new();
        let passed_on = self.loads.last().is_some_and(|load| load.listed);
        let traces = traces::Wanted::files(self.loads.iter().map(|load| load.traces));
        let tags = self.loads.iter().any(|load| load.tags);
        let updates = self.loads.iter().any(ValidatedLoad::updates);
        // Whether an earlier load of a pipeline looks at their buckets.
        let mut trusted = false;
        for load in self.loads {
            let place = load.place;
            // That of all loads of a pipeline.
            let versions = load.versions;
            let tags = load.tags || (place.hands_over() && tags);
            // The last load of a pipeline lists the names of the first one.
            let listed = (load.listed && load.integrity.is_none())
                || (place.hands_over() && place.index == 0 && passed_on);
            let op = load.op;
            let opened = load
                .open(
                    participant,
                    views.pop(),
                    trusted,
                    group.as_ref(),
                    &traces,
                    stop,
                )
                .map_err(|error| place.explain(error))?;
            let Some(mut load) = opened else {
                return Ok(None);
            };
            trusted |= place.hands_over() && load.target.is_some();
            if listed {
                let items = &load.plan.items;
                let base = items.base_path().unwrap_or_default();
                let worst = if items.has_unlisted(versions) {
                    ","
                } else {
                    &base
                };
                check_listed(worst, op).map_err(|reason| place.explain(reason.into()))?;
                if tags && !versions && items.has_versions(false) {
                    let reason = "an item.output.file has the versions of a manifest only with storage.object.versioning=true";
                    return Err(place.explain(reason.into()));
                }
            }
            if place.hands_over() && place.index == 0 {
                // They are taken from the end.
                let told = Told {
                    versions,
                    sizes: load.plan.files.is_some(),
                    states: updates,
                };
                views = load.plan.items.share(n - 1, told);
                views.reverse();
                load.plan.items = views.pop().expect("the view of the first load");
            }
            loads.push(load);
        }
        if self.kind == StepKind::Pipeline
            && !loads.iter().any(|load| load.repeats)
            && let Some(last) = loads.last_mut()
        {
            last.plan.items.end(last.plan.retry.is_some());
        }
        // A worker may have nothing for any of the weighted loads.
        if participant && loads.iter().all(|load| load.plan.items.is_empty()) {
            return Ok(None);
        }
        // Each operation of a mixed step has meters of its own.
        let measured = loads.iter().flat_map(|load| {
            let rows = (load.plan.mix.as_ref()).map_or(1, |mix| mix.operations().len());
            std::iter::repeat_n((&load.metrics, load.limits.shards), rows)
        });
        driver::buckets::afford(measured).map_err(StepError::Execution)?;
        loads::bound(
            self.kind,
            loads
                .iter_mut()
                .map(|load| (&mut load.metrics, load.plan.items.len(), load.repeats)),
        );
        Ok(Some(PreparedStep {
            id: self.id,
            home: self.home,
            documents: self.documents,
            kind: self.kind,
            loads,
            traces,
        }))
    }
}

impl ValidatedLoad {
    /// Whether RDMA moves its payloads.
    fn uses_buffers(&self) -> bool {
        let planned = self.target.as_ref().and_then(|target| target.planned());
        planned.is_some_and(|paths| paths.rdma.is_some())
            && self.cells.is_none()
            && matches!(self.op, OpType::Create | OpType::Read)
    }

    /// Whether it changes the data of objects.
    fn updates(&self) -> bool {
        self.op == OpType::Update && self.cells.is_some()
    }

    /// None if there is nothing to do. `handed` are the objects that the load
    /// before this one works on. Their buckets can be `trusted`.
    fn open(
        self,
        participant: bool,
        handed: Option<Items>,
        trusted: bool,
        group: Option<&Group>,
        traces: &traces::Traces,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<PreparedLoad>, StepError> {
        let Self {
            id,
            redacted,
            place,
            stage,
            mut items,
            search,
            listing,
            integrity,
            mut mixed,
            ranges,
            cells,
            renews,
            changes: _,
            split,
            retries,
            fail_rate,
            deletes,
            op,
            recycle,
            random,
            duplicates,
            batch,
            mock_root,
            versions,
            files,
            tables,
            target,
            output,
            tags: _,
            listed: _,
            mut limits,
            byte_limit,
            metrics,
            traces: wanted,
        } = self;
        let traces = traces.of(wanted);
        if let Some(tables) = &tables {
            tables.ready().map_err(StepError::Configuration)?;
        }
        let mut notes = Vec::new();
        if let Some(searcher) = search {
            // A worker gets what its controller has found.
            let pool = match &mut mixed {
                Some(mixed) => mixed.pool_mut(&mut items),
                None => &mut items,
            };
            let search = pool.search().filter(|_| !participant);
            let search = search.ok_or("a worker has no list of its objects")?;
            let found = searcher.run(search, stop).map_err(StepError::Execution)?;
            pool.found(found.list, stop)?;
            notes = found.notes;
        }
        let inventory = items.has_inventory();
        // New items never repeat.
        let repeats = recycle && inventory;
        // As in v5, any object can come again at random, whatever became of
        // the operations on it, and an output list has each of its results.
        let in_turn = repeats && !random;
        let (items, mix) = match (mixed, handed) {
            (Some(mixed), _) => {
                let (items, mix) = mixed.open(items, participant, limits.concurrency, stop)?;
                (items, Some(mix))
            }
            (None, Some(items)) => (items, None),
            (None, None) => (items.open_until(stop)?, None),
        };
        // Nothing to verify is a result that the run itself has to judge. Of
        // weighted loads, a worker runs those that it has objects for.
        let nothing = items.is_empty()
            && if participant {
                place.kind == StepKind::Weighted
            } else {
                integrity.is_some()
            };
        let never =
            place.kind == StepKind::Weighted && stage.is_some_and(|stage| !stage.has_weight());
        if items.is_empty() && random && participant && !never {
            return Err(Random::NO_OBJECTS.into());
        }
        if items.is_empty() && !nothing {
            if participant && recycle && limits.duration.is_none() {
                return Err(
                    "recycling without a time limit requires an item per participant".into(),
                );
            }
            return Ok(None);
        }
        if cells.as_ref().is_some_and(cells::Settings::needs_data) && items.is_manifest() {
            return Err("an integrity manifest does not say what its objects have, so item.data.verify=true and updates of their data need an item list".into());
        }
        let has_versions = |list: &Items| list.has_versions(true);
        if files
            && op != OpType::Noop
            && (has_versions(&items) || (mix.iter().flat_map(mixed::Mix::lists)).any(has_versions))
        {
            return Err("the fs storage driver has no versions of objects, which a manifest of this step names".into());
        }
        if random && has_versions(&items) && items.is_manifest() && !versions {
            let reason = "cannot read the versions of objects that the manifest in item.input.file names. Leave its version_id empty to read the current ones";
            return Err(format!("{} {reason}", Random::SETTING).into());
        }
        let updates = op == OpType::Update && cells.is_some();
        let cells = cells.map(cells::Settings::open).transpose()?;
        let deletes = deletes
            .map(|settings| removal::Deletes::new(settings, &items, stop))
            .transpose()
            .map_err(StepError::Execution)?;
        // Each request can have more than one of them.
        let works = match &deletes {
            Some(deletes) => Some(deletes.requests()),
            None => items.len().filter(|_| !recycle && mix.is_none()),
        };
        if let Some(rows) = works {
            limits.count = Some(limits.count.map_or(rows, |cap| cap.min(rows)));
        }
        let batch = batch.filter(|_| !nothing);
        let target = target.filter(|_| !nothing);
        let rows = items.len().into_iter().chain(limits.count).min();
        let shuffle = batch
            .map(|batch| Shuffle::new(rows.unwrap_or(u64::MAX), batch))
            .transpose()?;
        let any = random.then(|| Order::Random(Random::new()));
        let order = shuffle.map(Order::Shuffled).or(any);
        let mut payloads = Payloads {
            sizes: match &mix {
                Some(mix) => mix.payloads(&items),
                None => vec![(op, items.sizes())],
            },
            split: None,
        };
        // The requests of the others are their operations.
        if let Some(split) = split {
            payloads.split = split.fit(&payloads.sizes)?;
            if payloads.split.is_some() && cells.as_ref().is_some_and(|cells| cells.copies) {
                return Err("an object is larger than item.data.ranges.threshold, and SPT copies each object with one request".into());
            }
        }
        if payloads.split.is_some() && retries.is_some() {
            return Err("load.op.retry is unavailable for objects larger than item.data.ranges.threshold. SPT repeats each request for a part of them up to three times by itself".into());
        }
        if cells.is_some() {
            // RDMA moves no parts of objects.
            let sizes = payloads.sizes.iter_mut();
            sizes.for_each(|(op, _)| *op = OpType::Stat);
        }
        let target = target
            .map(|mut t| {
                // As in v5, metadata has the versions of its objects apart from their names.
                let named = versions && integrity.is_none();
                t.trace(&traces, mix.is_none().then_some(op), named);
                let buckets = Targets::of(&items, op, mix.as_ref()).map_err(|e| {
                    if inventory || mix.is_some() {
                        StepError::Execution(e)
                    } else {
                        StepError::Configuration(e)
                    }
                })?;
                let mut target = t.resolve(buckets, &payloads, group, &mut limits, stop)?;
                let never = stage.is_some_and(|stage| !stage.has_weight());
                if place.kind == StepKind::Weighted && never {
                    target.leave();
                } else if trusted {
                    // That load has found or created the bucket, perhaps on
                    // another storage node.
                    target.trust();
                }
                Ok::<_, StepError>(target)
            })
            .transpose()?;
        let ranges = ranges.map(|settings| {
            // Beside other loads, the step knows what to read again.
            let rows = items.len().filter(|_| in_turn && stage.is_none());
            ranges::Ranges::new(settings, &mut limits, rows)
        });
        let retry = retries.map(|limit| retry::Retry::new(limit, &mut limits));
        // A later operation on an object needs to know its version.
        let passes_on = mix.as_ref().is_some_and(mixed::Mix::passes_on);
        let told = Told {
            versions: versions && (repeats || passes_on),
            // So does the list of files that repeat.
            sizes: files && repeats && output.is_some(),
            states: repeats && (renews || updates),
        };
        let alone = !place.handed() && !place.hands_over();
        let mut items = match told {
            _ if !alone => items,
            Told::NOTHING => items,
            told => items.share(0, told).remove(0),
        };
        if retry.is_some() && alone {
            items.hold();
        }
        let mut listing = listing;
        let place = items.listed().filter(|_| integrity.is_none());
        let shards = place.and_then(|place| {
            let settings = listing.take()?;
            // A page that waits for its turn must not go out after the limit.
            let pace = pace::Pace::take(&mut limits);
            Some(listing::shards::Shards::new(
                settings,
                place,
                limits.count,
                pace,
            ))
        });
        let rows = items.len().filter(|_| in_turn && stage.is_none());
        // New objects never come again.
        let renews = renews && repeats;
        let changes = renews || updates;
        // Another attempt must not get another object, and a lane with split
        // reads looks at the size of one before it asks for it.
        let asks = changes || retry.is_some() || payloads.split.is_some();
        let turns = if asks { Gone::counted } else { Gone::later };
        let plan = Plan {
            gone: rows.filter(|_| ranges.is_none()).map(turns),
            serial: rows.filter(|_| changes).map(Serial::new),
            renews,
            retry,
            fail_rate: fail_rate.then(OnceLock::new),
            ranges,
            cells,
            shards,
            split: payloads.split.map(split::Split::new),
            parts: split,
            items,
            order,
            op,
            output: None,
            latest: None,
            mock_root,
            versions,
            storage_error: OnceLock::new(),
            files: files.then(Default::default),
            tables,
            mix: mix.map(|mix| mix.with_shards(limits.shards)),
            stage: None,
            traces,
            deletes: deletes.map(|deletes| deletes.with_shards(limits.shards)),
        };
        Ok(Some(PreparedLoad {
            id,
            redacted,
            stage,
            plan,
            repeats,
            random,
            once: in_turn && !duplicates,
            listing,
            integrity,
            target,
            output,
            limits,
            byte_limit,
            metrics,
            notes,
        }))
    }
}

impl PreparedLoad {
    /// The file that lists its objects, and whether a completion record comes
    /// with that.
    fn list(&self) -> Option<(&std::path::Path, bool)> {
        Some((self.output.as_deref()?, self.integrity.is_some()))
    }
}

impl PreparedStep {
    fn targets(&mut self) -> impl Iterator<Item = &mut driver::Target> {
        let targets = self.loads.iter_mut().map(|load| load.target.as_mut());
        targets.flatten()
    }

    pub fn execute<'a>(
        self,
        control: impl Into<Control<'a>>,
        publish: &Publisher,
    ) -> Result<(), String> {
        self.execute_share(control.into(), publish, None)
    }

    fn execute_share(
        self,
        control: Control,
        publish: &Publisher,
        share: Option<Share<'_>>,
    ) -> Result<(), String> {
        if control.cancel.load(Relaxed) {
            return Err(CANCELLED.into());
        }
        let dir = artifacts::open(&self.home, &self.id, &self.documents)?;
        // A worker leaves the files of the loads to its controller.
        let beside = if share.is_none() {
            let ids = self.loads.iter().map(|load| &load.id);
            let lists = self.loads.iter().filter_map(PreparedLoad::list);
            loads::open_beside(&dir, &self.id, ids, lists, &self.documents)?
        } else {
            Vec::new()
        };
        for load in &self.loads {
            artifacts::note(&dir, &load.id, &load.notes)
                .map_err(|_| "cannot write the notes of the step")?;
        }
        let bound: Vec<_> = (self.loads.iter().enumerate())
            .filter_map(|(i, load)| Some((i, load.target.as_ref()?.paths.clone()?)))
            .collect();
        let run = self.documents[0]["run"]["id"].as_i64();
        let id = self.id.clone();
        let traces = self.traces.clone();
        traces.open(&dir)?;
        let result = if self.kind.several() {
            self.run_several(&dir, &beside, control, publish, share)
        } else if self.loads[0].plan.deletes.is_some() {
            self.run_deletes(dir.clone(), control, publish, share)
        } else {
            self.run(dir.clone(), control, publish, share)
        };
        // All lanes have ended.
        let result = traces::judge(traces.have_lost(), result);
        if result.is_err()
            && let Some(run) = run
            && !bound.is_empty()
            && !dir.join("nic.paths.csv").exists()
        {
            // The step already failed. A cleanup failure also quarantines
            // the process, so the next RDMA step reports it.
            for (_, paths) in &bound {
                let _ = paths.release();
            }
            let contexts: Vec<_> = bound
                .iter()
                .map(|(i, paths)| (*i, &**paths, None))
                .collect();
            driver::paths::evidence::write(&dir, run, &id, &contexts)
                .map_err(|_| "cannot write NIC path evidence")?;
        }
        if result.is_err()
            && let Ok(mut log) = File::options().append(true).open(dir.join("errors.log"))
        {
            if traces.have_lost() {
                let _ = writeln!(log, "{}", traces::LOST);
            }
            let _ = writeln!(
                log,
                "Step failed or was cancelled. Check the terminal operation counts."
            );
        }
        result
    }

    /// Run the only load of a step.
    fn run(
        mut self,
        directory: PathBuf,
        control: Control,
        publish: &Publisher,
        mut share: Option<Share<'_>>,
    ) -> Result<(), String> {
        let cancel = control.cancel;
        let kind = self.kind;
        let PreparedLoad {
            id,
            redacted,
            mut plan,
            listing,
            integrity,
            output,
            mut target,
            limits,
            byte_limit,
            metrics,
            repeats: _,
            random: _,
            once,
            stage: _,
            notes: _,
        } = self.loads.pop().expect("a step has a load");
        let items = share.as_mut().and_then(|share| share.items.pop().flatten());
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
            plan.list(file, once);
        }
        let paths = target.as_ref().and_then(|target| target.paths.clone());
        driver::settle(
            target.iter_mut().collect(),
            &directory,
            &id,
            &redacted,
            cancel,
        )?;
        let client = target.map(driver::Target::connect);
        if let Some(client) = &client {
            artifacts::note(&directory, &id, &client.introduction())
                .map_err(|_| "cannot write the notes of the step")?;
        }
        if let Some(tables) = &plan.tables {
            artifacts::note(&directory, &id, &tables.introduction())
                .map_err(|_| "cannot write the notes of the step")?;
        }
        driver::note(&directory, &id, &redacted, plan.op, kind, false)?;
        let listing = evidence.as_ref().and_then(|e| e.listing.as_ref());
        if let Some((listing, client)) = listing.zip(client.as_ref()) {
            let notes = listing.seed(&client.apart(), limits.concurrency, cancel)?;
            artifacts::note(&directory, &id, &notes)
                .map_err(|_| "cannot write listing evidence")?;
        }
        if let Some((shards, client)) = plan.shards.as_ref().zip(client.as_ref()) {
            let notes = shards.seed(&client.apart(), limits.concurrency, cancel)?;
            artifacts::note(&directory, &id, &notes)
                .map_err(|_| "cannot write the notes of the step")?;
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
        let load = Alone {
            step: &step,
            id: &id,
            evidence: evidence.as_deref(),
            limits,
            control,
        };
        let mut report = if let Some(paths) = paths.clone() {
            load.run(Arc::new(driver::paths::Bound {
                step: step.clone(),
                paths,
                shards: limits.shards,
                evidence: evidence.clone(),
            }))?
        } else if let Some(evidence) = &evidence {
            let work = integrity::Checked {
                step: step.clone(),
                evidence: evidence.clone(),
            };
            if step.plan.items.is_empty() {
                spt_engine::Report::idle()
            } else {
                load.engage(Arc::new(work))?
            }
        } else if step.plan.mix.is_some() {
            load.engage(Arc::new(mixed::Mixed(step.clone())))?
        } else if let Some(tables) = &step.plan.tables {
            driver::tables::run(&step, tables, limits, control)?
        } else {
            load.engage(step.clone())?
        };
        // The measured time ends before the devices are released.
        step.metrics.finish();
        let late = driver::files::settle(std::iter::once(&*step.plan));
        let notes = step.client.iter().flat_map(|client| client.summary());
        let shards = step.plan.shards.as_ref();
        let notes = notes.chain(shards.and_then(|s| s.summary()));
        let tables = step.plan.tables.iter();
        let notes = notes.chain(tables.flat_map(|tables| tables.summary()));
        let failures = step.plan.explain(&report, limits.fail_limit);
        let notes: Vec<_> = notes.chain(late).chain(failures).collect();
        artifacts::note(&step.directory, &id, &notes)
            .map_err(|_| "cannot write the notes of the step")?;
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
        let flushed = step.plan.conclude();
        let listing = evidence.as_ref().and_then(|e| e.listing.as_ref());
        let pages = || Some(step.plan.shards.as_ref()?.found());
        let mut found = listing.map(listing::Listing::found).or_else(pages);
        let ended = report.stop == Stop::Exhausted && report.totals.failed == 0;
        let gap = listing.filter(|_| ended).and_then(listing::Listing::gap);
        if let Some(found) = &mut found {
            found.gap = gap.is_some();
        }
        let load = artifacts::Finished {
            step: &step,
            redacted: &redacted,
            shards: limits.shards,
            report: &report,
        };
        artifacts::finish(&step.directory, &id, &[load], &report, found)
            .map_err(|_| "cannot write terminal evidence")?;
        if let Some(tables) = &step.plan.tables {
            tables
                .leave(&step.directory)
                .map_err(|_| "cannot write the metrics of the tables")?;
        }
        flushed.map_err(|_| "cannot flush item handoff")?;
        let (ok, failed, _) = step.metrics.totals();
        let totals = report.totals;
        let cancelled = report.stop == Stop::Cancelled || cancel.load(Relaxed);
        // The metrics of a listing count what its pages named.
        let expected = found.map_or(Some(totals.accepted), |found| found.entries());
        let reconciled = report.is_reconciled() && (Some(ok), failed) == (expected, totals.failed);
        if reconciled && let Some(reason) = gap {
            report.error.get_or_insert(reason.into());
        }
        if listing.is_some() && report.stop == Stop::Script {
            // What it has found would pass for a complete selection.
            report.error.get_or_insert(CUT_SHORT.into());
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
            artifacts::share_buckets(&step.metrics.together(), share.buckets);
        } else if kind != StepKind::Precondition {
            artifacts::write_buckets(&step.directory, &[], &id, &step.metrics.together())
                .map_err(|_| "cannot write the notes of the step")?;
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
        let mut final_row = step.row();
        if let Some(path) = created.filter(|_| whole && !cancelled && !shared) {
            let left = if limits.leaves { report.cut } else { 0 };
            mixed::conclude(&step.directory, &id, &path, &final_row, left)?;
        }
        if let Some(reason) = step.plan.first_error() {
            let text = format!("{failed} storage operations failed. First error: {reason}");
            artifacts::complain(&step.directory, &text)
                .map_err(|_| "cannot write storage failure evidence")?;
        }
        if corrupt > 0 {
            let read = totals.accepted + totals.failed;
            artifacts::complain(&step.directory, &integrity::damage(corrupt, read))
                .map_err(|_| "cannot write integrity failure evidence")?;
        }
        if stalled {
            artifacts::complain(&step.directory, NO_PROGRESS)
                .map_err(|_| "cannot write byte progress failure evidence")?;
        }
        let lost = step.plan.traces.have_lost();
        // No objects can be the right answer of a listing.
        let nothing = step.plan.items.is_empty()
            || (found.is_some() && totals.accepted > 0)
            || report.is_cut_short();
        drop(step);
        let verdict = Verdict {
            cancelled,
            stalled,
            reconciled,
            succeeded: ok,
            failed,
            nothing,
            lost,
            error: report.error,
        };
        set_state(&mut final_row, verdict.state());
        counted::add(&mut final_row, std::iter::once((paths.as_deref(), 1)));
        publish(final_row);
        verdict.result()
    }
}

/// The only load of a step.
struct Alone<'a> {
    step: &'a Arc<Step>,
    id: &'a str,
    evidence: Option<&'a integrity::Evidence>,
    limits: spt_engine::Limits,
    control: Control<'a>,
}

impl Alone<'_> {
    /// Run `work` on the default route, where its requests may select their
    /// endpoints.
    fn engage<W>(self, work: Arc<W>) -> Result<spt_engine::Report, String>
    where
        W: Workload<Client: Carrier + Located>,
    {
        if self.step.selects() {
            self.run(Arc::new(Selecting(work)))
        } else {
            self.run(work)
        }
    }

    /// Run `work`, whose lanes know their route.
    fn run<W>(self, work: Arc<W>) -> Result<spt_engine::Report, String>
    where
        W: Workload<Client: Carrier + Located>,
    {
        let Self {
            step,
            id,
            evidence,
            limits,
            control,
        } = self;
        if step.plan.split.is_some() {
            let identity = evidence.map(integrity::Evidence::identity);
            return split::run(step, work, id, identity, limits, control);
        }
        if step.plan.ranges.is_some() {
            let work = ranges::Ranged(work, step.plan.clone());
            return by_bucket::run(step, Arc::new(work), limits, control);
        }
        if step.plan.cells.is_some() {
            let work = Arc::new(cells::Parted(work, step.plan.clone()));
            return single(step, work, limits, control);
        }
        if step.plan.shards.is_some() {
            let work = listing::lanes::Listed {
                work,
                step: step.clone(),
                id: id.to_owned(),
                started: Instant::now(),
            };
            return by_bucket::run(step, Arc::new(work), limits, control);
        }
        single(step, work, limits, control)
    }
}

/// Run a load that does one thing with each of its objects.
fn single<W>(
    step: &Arc<Step>,
    work: Arc<W>,
    limits: spt_engine::Limits,
    control: Control,
) -> Result<spt_engine::Report, String>
where
    W: Workload<Client: retry::Repeating>,
{
    if step.plan.retry.is_some() {
        let work = Arc::new(retry::Retrying(work, step.plan.clone()));
        return in_turn(step, work, limits, control);
    }
    in_turn(step, work, limits, control)
}

/// The same once it is clear whether failures count at once.
fn in_turn<W>(
    step: &Arc<Step>,
    work: Arc<W>,
    limits: spt_engine::Limits,
    control: Control,
) -> Result<spt_engine::Report, String>
where
    W: Workload<Client: Located>,
{
    if step.plan.serial.is_some() {
        let work = Serially(work, step.plan.clone());
        return by_bucket::run(step, Arc::new(work), limits, control);
    }
    by_bucket::run(step, work, limits, control)
}

/// How a step has ended. A reconciled partial result still feeds the
/// successful inventory to subsequent phases. Qualification independently
/// requires zero failures.
struct Verdict {
    cancelled: bool,
    stalled: bool,
    reconciled: bool,
    succeeded: u64,
    failed: u64,
    /// No success can be right.
    nothing: bool,
    /// Lines are missing in its traces, for which the step fails in the end.
    lost: bool,
    error: Option<String>,
}

impl Verdict {
    fn state(&self) -> &'static str {
        if self.cancelled {
            "STOPPED"
        } else if !self.stalled
            && !self.lost
            && self.reconciled
            && self.error.is_none()
            && (self.succeeded > 0 || self.nothing)
        {
            "COMPLETED"
        } else {
            "FAILED"
        }
    }

    fn result(self) -> Result<(), String> {
        let (ok, failed) = (self.succeeded, self.failed);
        if let Some(reason) = self.error {
            return Err(reason);
        }
        if !self.reconciled {
            return Err(unreconciled(self.cancelled).into());
        }
        if self.stalled {
            return Err(NO_PROGRESS.into());
        }
        // The end of a run that was planned can come as a cancellation, which
        // hides no failure.
        let nothing = match self.cancelled {
            true => failed == 0,
            false => self.nothing,
        };
        if ok == 0 && !nothing {
            let reason = format!("step failed ({ok} succeeded, {failed} failed)");
            return Err(match self.cancelled {
                true => format!("{CANCELLED}: {reason}"),
                false => reason,
            });
        }
        if self.cancelled {
            return Err(CANCELLED.into());
        }
        Ok(())
    }
}

fn unreconciled(cancelled: bool) -> &'static str {
    match cancelled {
        true => UNRECONCILED,
        false => "step ended with unreconciled operations",
    }
}

pub mod beside;
mod counted;
mod deletes;
pub mod distributed;
mod loads;
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub mod participant;
