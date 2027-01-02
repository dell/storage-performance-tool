//! A step that mixes operations by weight. GET and STAT take any object of
//! a pool, PUT creates objects, and DELETE removes the oldest of those,
//! after the ones that a file of its own names.
use super::{carrier::Direct, *};
use crate::StepError;
use spt_data::{ItemError, ItemPlan, SizeBounds};
use std::{
    path::Path,
    sync::{
        atomic::{AtomicU8, AtomicU64},
        mpsc::{self, Receiver, Sender},
    },
};

/// The objects that the step created, also those that it deleted again, unless
/// its settings name another file.
pub(crate) const OUTPUT: &str = "put-remaining.csv";

/// The operations with their weight's name, in the order of their rows.
const OPERATIONS: [(OpType, &str); 4] = [
    (OpType::Read, "get"),
    (OpType::Create, "put"),
    (OpType::Delete, "delete"),
    (OpType::Stat, "stat"),
];

/// The step repeats this many operations in a fixed, shuffled order, so that
/// every 1000 of them have the configured shares.
const SCHEDULE: usize = 1000;

const POOL: &str = "seed items file";
const DELETES: &str = "delete items file";
pub(crate) const NO_POOL: &str = "MixedLoad: GET/STAT weights are non-zero but an engine has no seed items; each engine needs at least one";
pub(crate) const NO_DELETES: &str = "MixedLoad: delete items file has no items";

/// The part of v5 that writes the lines of a mixed step.
pub(crate) const SOURCE: &str = "MixedLoadStepClient";

type Weights = Vec<(OpType, u32)>;

/// Warn that the step ignores its rate.
pub(crate) fn warn(step: &Path, id: &str, warning: &str) -> Result<(), String> {
    let line = [("WARN", format!("{id}: {warning}"))];
    crate::artifacts::log(step, "errors.log", SOURCE, line)
        .map_err(|_| "cannot write the notes of the step".into())
}

/// Say where the objects are that the finished step created. `rows` are its
/// results, and nobody knows how `left` other operations ended.
pub(crate) fn conclude(
    step: &Path,
    id: &str,
    file: &Path,
    rows: &Value,
    left: u64,
) -> Result<(), String> {
    let created = rows
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["op_type"] == "CREATE"))
        .and_then(|row| row["operations"]["success_count"].as_u64())
        .unwrap_or_default();
    let file = file.display();
    let line = match left {
        0 => (
            "INFO",
            format!("{id}: \"{file}\" lists all {created} items the step created"),
        ),
        _ => (
            "WARN",
            format!(
                "{id}: \"{file}\" lists the {created} items the step is known to have created. It left {left} operations without waiting for their end, which can have created others"
            ),
        ),
    };
    crate::artifacts::log(step, "messages.log", SOURCE, [line])
        .map_err(|_| "cannot write the notes of the step".into())
}

fn weights(v: &Value) -> Result<Weights, String> {
    let mut weights = Vec::new();
    for (op, name) in OPERATIONS {
        let value = &v["load"]["op"]["weights"][name];
        let weight = value
            .as_i64()
            .or_else(|| value.as_str()?.trim().parse().ok())
            .ok_or_else(|| format!("load.op.weights.{name} requires an integer"))?;
        if weight > 0 {
            let weight = u32::try_from(weight)
                .map_err(|_| format!("load.op.weights.{name} is too large"))?;
            weights.push((op, weight));
        }
    }
    if weights.len() < 2 {
        return Err("MixedLoad requires at least 2 non-zero op weights".into());
    }
    Ok(weights)
}

/// The operation that stands for the step where only one can: whether it
/// creates objects.
pub(crate) fn operation(v: &Value) -> Result<OpType, String> {
    let creates = weights(v)?.iter().any(|(op, _)| *op == OpType::Create);
    Ok(if creates {
        OpType::Create
    } else {
        OpType::Read
    })
}

/// The files with existing objects that the settings name.
struct Sources {
    pool: Option<PathBuf>,
    deletes: Option<PathBuf>,
    /// Where the pool is if no file lists it.
    path: Option<String>,
}

impl Sources {
    fn parse(v: &Value) -> Self {
        let file = |key: &str| {
            let name = v.pointer(key)?.as_str()?;
            (!name.is_empty()).then(|| PathBuf::from(name))
        };
        let pool = file("/item/input/file");
        let path = file("/item/input/path").filter(|_| pool.is_none());
        Self {
            path: path.map(|path| path.display().to_string()),
            pool,
            deletes: file("/load/op/delete/input/file"),
        }
    }
}

/// Why a file with existing objects ends the step.
pub(crate) fn unusable(deletes: bool, reason: impl std::fmt::Display) -> String {
    let file = if deletes { DELETES } else { POOL };
    format!("MixedLoad: {file} {reason}")
}

/// The step runs at full speed. Say so when a rate was asked for.
pub(crate) fn ignored_rate(v: &Value) -> Option<String> {
    let rate = v["load"]["op"]["limit"]["rate"].as_f64().unwrap_or(0.);
    (rate > 0.).then(|| {
        format!(
            "a mixed step does not apply load.op.limit.rate; the rate limit of {rate:?} operations per second is ignored, and the step runs its operations without a rate limit"
        )
    })
}

pub(crate) struct Settings {
    weights: Weights,
    /// Absent when the step creates nothing. Its own items are the pool then.
    pool: Option<ItemPlan>,
    deletes: Option<ItemPlan>,
    names: Sources,
    warning: Option<String>,
}

impl Settings {
    /// Also returns the items of the step itself. A worker received the
    /// objects that it shares with others, and knows no file names.
    pub fn parse(
        v: &Value,
        pool: Option<ItemPlan>,
        deletes: Option<ItemPlan>,
    ) -> Result<(Self, ItemPlan), StepError> {
        let weights = weights(v)?;
        let names = Sources::parse(v);
        let existing = |received: Option<ItemPlan>, file: &Option<PathBuf>| match (received, file) {
            (None, Some(file)) => {
                let file = file.to_str().ok_or("invalid item file name")?;
                ItemPlan::existing(v, file).map(Some)
            }
            (received, _) => Ok(received),
        };
        let pool = existing(pool, &names.pool)?;
        let deletes = existing(deletes, &names.deletes)?;
        let mut settings = Self {
            weights,
            pool: None,
            deletes,
            names,
            warning: ignored_rate(v),
        };
        let mut pool = pool;
        if pool.is_none() && settings.reads() && settings.names.path.is_some() {
            pool = Some(ItemPlan::parse(v, "READ")?);
        }
        if pool.is_none() && settings.reads() {
            return Err(NO_POOL.into());
        }
        let items = if settings.has(OpType::Create) {
            // New objects can be where others are that the step does not read.
            let near = settings.names.path.is_some() || settings.deletes.is_some();
            ItemPlan::generated(v, near || pool.is_some())?
        } else {
            // Two weights and no PUT, so there is a GET or a STAT.
            pool.take().ok_or(NO_POOL)?
        };
        settings.pool = pool;
        Ok((settings, items))
    }

    /// The objects that the step reads, of which `items` are those of the step.
    pub fn pool<'a>(&'a self, items: &'a ItemPlan) -> &'a ItemPlan {
        self.pool.as_ref().unwrap_or(items)
    }

    pub fn pool_mut<'a>(&'a mut self, items: &'a mut ItemPlan) -> &'a mut ItemPlan {
        self.pool.as_mut().unwrap_or(items)
    }

    /// The same files in the order of [Self::lists].
    pub fn files(&self) -> [Option<PathBuf>; 2] {
        [self.names.pool.clone(), self.names.deletes.clone()]
    }

    pub fn has(&self, op: OpType) -> bool {
        self.weights.iter().any(|(other, _)| *other == op)
    }

    pub fn operations(&self) -> Vec<OpType> {
        self.weights.iter().map(|(op, _)| *op).collect()
    }

    /// Whether the operations need objects of the pool.
    pub fn reads(&self) -> bool {
        self.has(OpType::Read) || self.has(OpType::Stat)
    }

    /// Where the lists of existing objects lead: the pool, then the objects
    /// to delete. `items` are those of the step.
    pub fn lists(self, items: ItemPlan) -> [Option<ItemPlan>; 2] {
        let pool = if self.has(OpType::Create) {
            self.pool
        } else {
            Some(items)
        };
        [pool, self.deletes]
    }

    /// Read the existing objects. A worker's share of those to delete can be
    /// empty, a file with none was a mistake.
    pub fn open(
        self,
        items: ItemPlan,
        participant: bool,
        concurrency: usize,
        stop: &dyn Fn() -> bool,
    ) -> Result<(Items, Mix), StepError> {
        let read = |plan: ItemPlan, deletes: bool| {
            plan.open_until(stop).map_err(|error| match error {
                ItemError::Inventory(reason) if !participant => {
                    ItemError::Inventory(unusable(deletes, reason))
                }
                other => other,
            })
        };
        let (creates, reads) = (self.has(OpType::Create), self.reads());
        let items = if creates {
            items.open_until(stop)?
        } else {
            read(items, false)?
        };
        let pool = self.pool.map(|plan| read(plan, false)).transpose()?;
        let deletes = self.deletes.map(|plan| read(plan, true)).transpose()?;
        let seeds = if creates { pool.as_ref() } else { Some(&items) };
        if reads && seeds.is_none_or(Items::is_empty) {
            return Err(StepError::Execution(NO_POOL.into()));
        }
        if !participant && deletes.as_ref().is_some_and(Items::is_empty) {
            return Err(StepError::Execution(NO_DELETES.into()));
        }
        let mut notes = vec![format!(
            "MixedLoad: {} active ops, concurrency {concurrency}, schedule {{{}}}",
            self.weights.len(),
            in_v5_order(&self.weights)
                .map(|(_, op, weight)| format!("{}={weight}", op.as_str()))
                .collect::<Vec<_>>()
                .join(", ")
        )];
        for (what, list, file) in [
            ("loaded", seeds, &self.names.pool),
            (
                "pre-populated DELETE queue with",
                deletes.as_ref(),
                &self.names.deletes,
            ),
        ] {
            if let Some(rows) = list.and_then(Items::len) {
                let kind = if what == "loaded" {
                    "seed items"
                } else {
                    "items"
                };
                let path = self.names.path.as_ref();
                let place = match (file, path.filter(|_| kind == "seed items")) {
                    _ if participant => "the controller".into(),
                    (Some(file), _) => file.display().to_string(),
                    (None, path) => path.cloned().unwrap_or_default(),
                };
                notes.push(format!("MixedLoad: {what} {rows} {kind} from {place}"));
            }
        }
        let mix = Mix {
            notes,
            warning: self.warning,
            ..Mix::new(&self.weights, pool, deletes)
        };
        Ok((items, mix))
    }
}

/// Slots of the weights in the order of v5's operation types.
fn in_v5_order(weights: &[(OpType, u32)]) -> impl Iterator<Item = (usize, OpType, u32)> {
    [OpType::Create, OpType::Read, OpType::Delete, OpType::Stat]
        .into_iter()
        .filter_map(|op| {
            let slot = weights.iter().position(|(other, _)| *other == op)?;
            Some((slot, op, weights[slot].1))
        })
}

fn schedule(weights: &[(OpType, u32)], rng: &mut fastrand::Rng) -> Vec<u8> {
    let total: f64 = weights.iter().map(|(_, weight)| f64::from(*weight)).sum();
    let mut schedule = Vec::with_capacity(SCHEDULE);
    let mut last = 0;
    for (slot, _, weight) in in_v5_order(weights) {
        let share = f64::from(weight) / total * SCHEDULE as f64;
        let end = schedule.len() + (share + 0.5) as usize;
        schedule.resize(end.min(SCHEDULE), slot as u8);
        last = slot as u8;
    }
    schedule.resize(SCHEDULE, last);
    rng.shuffle(&mut schedule);
    schedule
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Source {
    /// An object to create.
    New,
    Pool,
    /// From the file of objects to delete.
    Listed,
    /// An object that this step created.
    Created,
}

/// One operation of the mix, and the object that it is for.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Choice {
    pub op: OpType,
    pub row: u64,
    slot: u8,
    source: Source,
}

impl Choice {
    /// The place of its operation in [Mix::operations].
    pub fn slot(&self) -> usize {
        usize::from(self.slot)
    }

    pub fn method(&self) -> &'static str {
        match self.op {
            OpType::Create => "PUT",
            OpType::Read => "GET",
            OpType::Delete => "DELETE",
            _ => "HEAD",
        }
    }
}

// One cache line pair for each shard, whose lanes alone write to it.
#[repr(align(128))]
#[derive(Default)]
struct Gauge {
    active: [AtomicU64; OPERATIONS.len()],
    /// The operation that settled last, until the engine records it.
    settled: AtomicU8,
}

/// The state of a mixed step that its lanes share.
pub(crate) struct Mix {
    ops: Vec<OpType>,
    schedule: Vec<u8>,
    /// What replaces a DELETE without an object: the others, by weight.
    others: Vec<(u8, u32)>,
    pool: Option<Items>,
    deletes: Option<Items>,
    next_put: AtomicU64,
    next_delete: AtomicU64,
    // Only a step that deletes keeps what it created.
    created: Option<(Sender<u64>, Mutex<Receiver<u64>>)>,
    gauges: Vec<Gauge>,
    pub notes: Vec<String>,
    pub warning: Option<String>,
}

impl Mix {
    fn new(weights: &[(OpType, u32)], pool: Option<Items>, deletes: Option<Items>) -> Self {
        let ops: Vec<_> = weights.iter().map(|(op, _)| *op).collect();
        let others = (0u8..)
            .zip(weights)
            .filter(|(_, (op, _))| *op != OpType::Delete)
            .map(|(slot, (_, weight))| (slot, *weight))
            .collect();
        let created = [OpType::Create, OpType::Delete]
            .iter()
            .all(|op| ops.contains(op))
            .then(mpsc::channel)
            .map(|(sender, receiver)| (sender, Mutex::new(receiver)));
        Self {
            schedule: schedule(weights, &mut fastrand::Rng::new()),
            ops,
            others,
            pool,
            deletes,
            next_put: AtomicU64::new(0),
            next_delete: AtomicU64::new(0),
            created,
            gauges: Vec::new(),
            notes: Vec::new(),
            warning: None,
        }
    }

    /// The number of shards is only known once the NICs are.
    pub fn with_shards(mut self, shards: usize) -> Self {
        self.gauges.resize_with(shards, Gauge::default);
        self
    }

    pub fn operations(&self) -> &[OpType] {
        &self.ops
    }

    /// The sizes that each kind of payload can have. `items` are those of
    /// the step.
    pub fn payloads(&self, items: &Items) -> Vec<(OpType, SizeBounds)> {
        self.ops
            .iter()
            .map(|&op| {
                let sizes = match op {
                    OpType::Create => items.sizes(),
                    OpType::Read => self.pool.as_ref().unwrap_or(items).sizes(),
                    _ => SizeBounds::default(),
                };
                (op, sizes)
            })
            .collect()
    }

    /// The existing objects, in addition to the items of the step.
    pub fn lists(&self) -> impl Iterator<Item = &Items> {
        [&self.pool, &self.deletes]
            .into_iter()
            .flatten()
            .filter(|list| !list.is_empty())
    }

    /// What the operation at `index` of the step does.
    pub fn choose(&self, items: &Items, index: u64, rng: &mut fastrand::Rng) -> Choice {
        let slot = self.schedule[(index % SCHEDULE as u64) as usize];
        self.take(slot, items, rng).unwrap_or_else(|| {
            // Nothing is left to delete.
            let total = self.others.iter().map(|(_, n)| u64::from(*n)).sum();
            let mut at = rng.u64(0..total);
            let (slot, _) = self
                .others
                .iter()
                .find(|(_, weight)| match at.checked_sub(u64::from(*weight)) {
                    Some(rest) => {
                        at = rest;
                        false
                    }
                    None => true,
                })
                .expect("a weight for each part of the total");
            self.take(*slot, items, rng).expect("not a DELETE")
        })
    }

    fn take(&self, slot: u8, items: &Items, rng: &mut fastrand::Rng) -> Option<Choice> {
        let op = self.ops[usize::from(slot)];
        let (source, row) = match op {
            OpType::Create => (Source::New, self.next_put.fetch_add(1, Relaxed)),
            OpType::Delete => self.oldest()?,
            _ => {
                let pool = self.pool.as_ref().unwrap_or(items);
                (Source::Pool, rng.u64(0..pool.len()?))
            }
        };
        Some(Choice {
            op,
            row,
            slot,
            source,
        })
    }

    fn oldest(&self) -> Option<(Source, u64)> {
        if let Some(rows) = self.deletes.as_ref().and_then(Items::len)
            && self.next_delete.load(Relaxed) < rows
        {
            let row = self.next_delete.fetch_add(1, Relaxed);
            if row < rows {
                return Some((Source::Listed, row));
            }
        }
        let (_, created) = self.created.as_ref()?;
        let row = created.lock().unwrap().try_recv().ok()?;
        Some((Source::Created, row))
    }

    /// Replace the path and the version by those of the chosen object. Without
    /// `versions`, only a DELETE names one.
    pub fn locate(
        &self,
        items: &Items,
        choice: &Choice,
        versions: bool,
        path: &mut String,
        version: &mut String,
    ) -> Result<usize, String> {
        version.clear();
        match choice.source {
            Source::New => items.path(choice.row, path),
            Source::Created => items.last_path(choice.row, path, version),
            Source::Pool => {
                let pool = self.pool.as_ref().unwrap_or(items);
                if versions {
                    pool.versioned_path(choice.row, path, version)
                } else {
                    pool.path(choice.row, path)
                }
            }
            Source::Listed => self
                .deletes
                .as_ref()
                .expect("a list of objects to delete")
                .versioned_path(choice.row, path, version),
        }
    }

    /// Where the chosen object comes from.
    pub fn source<'a>(&'a self, items: &'a Items, choice: &Choice) -> &'a Items {
        match choice.source {
            Source::New | Source::Created => items,
            Source::Pool => self.pool.as_ref().unwrap_or(items),
            Source::Listed => self.deletes.as_ref().unwrap_or(items),
        }
    }

    /// The object now exists, so a later operation can delete it.
    pub fn created(&self, choice: &Choice) {
        if let Some((created, _)) = &self.created {
            let _ = created.send(choice.row);
        }
    }

    /// Whether the step deletes what it creates.
    pub fn passes_on(&self) -> bool {
        self.created.is_some()
    }

    pub fn begin(&self, shard: usize, choice: &Choice) {
        self.gauges[shard].active[usize::from(choice.slot)].fetch_add(1, Relaxed);
    }

    /// The engine records the operation next, on the same thread.
    pub fn end(&self, shard: usize, choice: &Choice) {
        let gauge = &self.gauges[shard];
        gauge.active[usize::from(choice.slot)].fetch_sub(1, Relaxed);
        gauge.settled.store(choice.slot, Relaxed);
    }

    /// The place in [Self::operations] of what settled last on this shard.
    pub fn settled(&self, shard: usize) -> usize {
        usize::from(self.gauges[shard].settled.load(Relaxed))
    }

    /// How many operations at this place are in flight.
    pub fn in_flight(&self, slot: usize) -> u64 {
        let active = |gauge: &Gauge| gauge.active[slot].load(Relaxed);
        self.gauges.iter().map(active).sum()
    }
}

/// A mixed step on the default route.
pub(crate) struct Mixed(pub Arc<Step>);

pub(crate) struct MixedLane {
    plan: Arc<Plan>,
    client: Option<Client>,
    shard: usize,
    rng: fastrand::Rng,
    /// What the next operation does, if somebody else has chosen it.
    next: Option<Choice>,
    path: String,
    version: String,
    scratch: Vec<u8>,
}

impl MixedLane {
    async fn perform(&mut self, mix: &Mix, choice: &Choice) -> Result<Sample, Failure> {
        let plan = &self.plan;
        let (path, version) = (&mut self.path, &mut self.version);
        let size = mix
            .locate(&plan.items, choice, plan.versions, path, version)
            .map_err(Failure::Fatal)?;
        let sample = if let Some(client) = &mut self.client {
            let data = if choice.op == OpType::Create {
                plan.items
                    .payload(choice.row, &self.path, &mut self.scratch)
                    .map_err(Failure::Fatal)?
            } else {
                &[]
            };
            let method = choice.method();
            let sent = if client.is_special() {
                let version = &mut self.version;
                let sent = client.request_special::<false>(method, &self.path, version, data);
                Box::pin(sent).await
            } else if self.version.is_empty() {
                client.request_typed(method, &self.path, data).await
            } else {
                client
                    .request_version::<false>(method, &self.path, &self.version, data)
                    .await
            };
            Sample {
                bytes: sent.map_err(|reason| plan.refuse(reason))?,
                latency_us: client.latency_us(),
                first_byte_us: Some(client.ttfb_us()),
            }
        } else if let Some(files) = &plan.files {
            let work = (choice.op, choice.row, Some(*choice));
            let (path, scratch) = (&mut self.path, &mut self.scratch);
            let size = plan.source(Some(choice)).local_path(choice.row, path);
            let size = size.map_err(Failure::Fatal)?;
            files::perform(plan, files, work, size, path, scratch).await?
        } else {
            if plan.versions && choice.op != OpType::Create {
                // Nothing asks for it, but a trace still has it.
                versions::add(&mut self.path, &self.version);
            }
            Sample {
                bytes: match choice.op {
                    OpType::Create | OpType::Read => size as u64,
                    _ => 0,
                },
                latency_us: 0,
                first_byte_us: None,
            }
        };
        if choice.op == OpType::Create {
            plan.keep_version(choice.row, choice.row, &mut self.path, &self.version);
            if let Some(output) = &plan.output {
                plan.keep(output, choice.row, choice.row, &self.path, size)?;
            }
            mix.created(choice);
        }
        Ok(sample)
    }
}

impl by_bucket::Located for MixedLane {
    fn path(&self) -> &str {
        &self.path
    }
}

impl Direct for MixedLane {
    fn client(&self) -> &Client {
        self.client.as_ref().expect("an S3 load")
    }

    fn client_mut(&mut self) -> &mut Client {
        self.client.as_mut().expect("an S3 load")
    }

    fn assign(&mut self, choice: Choice) {
        self.next = Some(choice);
    }
}

impl Connection for MixedLane {
    async fn prepare(&mut self, _: u64) -> Result<(), Failure> {
        super::prepare(&mut self.client).await
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = self.plan.clone();
        let mix = plan.mix.as_ref().expect("a mixed step");
        let choice = match self.next.take() {
            Some(choice) => choice,
            None => mix.choose(&plan.items, index, &mut self.rng),
        };
        mix.begin(self.shard, &choice);
        let result = self.perform(mix, &choice).await;
        mix.end(self.shard, &choice);
        result
    }
}

impl Workload for Mixed {
    type Client = MixedLane;
    fn connect(&self, shard: usize, _: usize) -> Result<MixedLane, String> {
        Ok(MixedLane {
            plan: self.0.plan.clone(),
            client: self.0.client.as_ref().map(ClientConfig::client),
            shard,
            rng: fastrand::Rng::new(),
            next: None,
            path: String::with_capacity(128),
            version: String::new(),
            scratch: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.0.record_settled(shard, duration, result);
    }
    fn gives_up(&self) -> bool {
        self.0.gives_up()
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.0.byte_progress()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.0.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.0.close_window(stop, in_flight)
    }
}

#[cfg(test)]
mod tests;
