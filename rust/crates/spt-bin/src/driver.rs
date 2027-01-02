//! One immutable plan per step, one mutable client per lane.
pub(crate) mod buckets;
pub(crate) mod by_bucket;
pub(crate) mod carrier;
pub(crate) mod cells;
pub(crate) mod deletes;
pub(crate) mod files;
pub(crate) mod gone;
pub(crate) mod integrity;
pub(crate) mod listing;
pub(crate) mod mixed;
pub(crate) mod pace;
#[cfg_attr(
    not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )),
    allow(dead_code)
)]
pub(crate) mod paths;
pub(crate) mod ranges;
pub(crate) mod retry;
pub(crate) mod search;
pub(crate) mod selecting;
pub(crate) mod serial;
pub(crate) mod special;
pub(crate) mod split;
pub(crate) mod stages;
pub(crate) mod tables;
pub(crate) mod traces;
use crate::artifacts::Note;
use serde_json::Value;
use spt_api::Publisher;
use spt_core::{OpType, StepKind, versions};
use spt_data::{Items, SizeBounds, State};
use spt_driver_s3::{Client, ClientConfig, RequestError};
use spt_engine::{Connection, Failure, Sample, Stop, Workload};
use spt_metrics::native::{Meters, StepMetrics};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

pub struct Plan {
    /// Of a mixed step, only those that it creates, if it does.
    pub items: Items,
    pub order: Option<crate::order::Order>,
    pub op: OpType,
    pub output: Option<Mutex<BufWriter<File>>>,
    /// As in v5, a load that repeats its objects lists each of them once, at
    /// its end, if the last operation on it succeeded. This has the number of
    /// that operation, as an earlier one can end later, and whether it did.
    pub latest: Option<Mutex<BTreeMap<u64, (u64, bool)>>>,
    pub mock_root: Option<String>,
    /// Lists of the objects name their versions.
    pub versions: bool,
    /// Why the first operation that counts as failed has done so.
    pub storage_error: OnceLock<String>,
    /// Only if the objects are files.
    pub files: Option<files::Files>,
    /// Only if the step works on tables.
    pub tables: Option<Arc<tables::Tables>>,
    pub mix: Option<mixed::Mix>,
    /// Only if the step has several loads.
    pub stage: Option<stages::Stage>,
    /// Only if the load repeats its objects and has none of its own ways to
    /// choose the next one.
    pub gone: Option<gone::Gone>,
    /// Only if the load also changes what its objects have.
    pub serial: Option<serial::Serial>,
    /// Objects that come again get new content, and [Self::gone] tells when.
    pub renews: bool,
    /// Only if failed operations are tried again.
    pub retry: Option<retry::Retry>,
    /// Stop once more operations fail than succeed in a second. This has both
    /// numbers then.
    pub fail_rate: Option<OnceLock<[f64; 2]>>,
    /// Only for reads of a part of each object.
    pub ranges: Option<ranges::Ranges>,
    /// Only for operations on the cells or some ranges of each object, for
    /// other updates of its data, and for reads that compare it.
    pub cells: Option<cells::Cells>,
    /// Only for a step that deletes many objects with one request.
    pub deletes: Option<deletes::Deletes>,
    /// Only for a step that measures the pages of a listing.
    pub shards: Option<listing::shards::Shards>,
    /// Only if the step sends large objects in parts.
    pub split: Option<split::Split>,
    /// How it would do that, also if it has no such objects.
    pub parts: Option<split::Settings>,
    /// The requests of a client write to these by themselves.
    pub traces: traces::Traces,
}

impl Plan {
    /// The item of one operation, after recycling and shuffling.
    #[inline(always)]
    fn row(&self, index: u64) -> u64 {
        let rows = self.items.len();
        let next = rows.map_or(index, |n| index % n);
        self.order
            .as_ref()
            .map_or(next, |order| order.row(index, next, rows))
    }

    /// Whether an object is left for another operation.
    #[inline(always)]
    fn goes_on(&self) -> bool {
        self.gone.as_ref().is_none_or(|gone| !gone.is_over())
    }

    /// What a load that repeats its objects has left out of them.
    fn left_out(&self) -> Option<Note> {
        let ranges = || self.ranges.as_ref()?.gone();
        let (lost, all) = self.gone.as_ref().or_else(ranges)?.lost()?;
        let text = format!(
            "{lost} of {all} objects were not used again after an operation on them that had not succeeded"
        );
        Some(("WARN", text))
    }

    /// What the log says about the failures of a load that ended like this.
    pub fn explain(&self, report: &spt_engine::Report, limit: Option<u64>) -> Vec<Note> {
        let failed = report.totals.failed;
        let other = self.stage.as_ref().is_some_and(stages::Stage::was_told);
        let stopped = (report.stop == Stop::FailureLimit).then(|| {
            // Some can still have failed after that.
            if other {
                return "the step stopped as another load reached a limit for failures".into();
            }
            // Nobody asks for the rates once there are too many.
            let rates = self.fail_rate.as_ref().and_then(|seen| seen.get());
            let counted = limit.filter(|limit| failed > *limit);
            match (rates, counted) {
                (Some([success, failed]), _) => format!(
                    "the step stopped as more operations failed ({failed:.3} per second) than succeeded ({success:.3}), which load.op.limit.fail.rate=true does not allow"
                ),
                (None, Some(limit)) => format!(
                    "the step stopped as {failed} operations failed, more than load.op.limit.fail.count={limit} allows"
                ),
                (None, None) => "the step stopped as too many operations failed".into(),
            }
        });
        let again = self.retry.as_ref().and_then(retry::Retry::summary);
        let stopped = stopped.map(|text| ("WARN", text));
        stopped
            .into_iter()
            .chain(again)
            .chain(self.left_out())
            .collect()
    }

    /// Wait until no object is left for another operation, if that can be.
    async fn is_used_up(&self) {
        match &self.gone {
            Some(gone) => drop(gone.watch().wait_for(|over| *over).await),
            None => std::future::pending().await,
        }
    }

    /// The index of an operation, or another one in its place if objects are
    /// gone. If the last of them is lost at that moment, the operation fails
    /// on it again, as it has begun.
    #[inline(always)]
    async fn turn(&self, index: u64) -> u64 {
        match &self.gone {
            Some(gone) if gone.replaces(index) => {
                if gone.keeps(index, |index| self.row(index)) {
                    return index;
                }
                if let Some(turn) = gone.soon(|index| self.row(index)) {
                    return turn;
                }
                let next = Box::pin(gone.next(|index| self.row(index)));
                next.await.unwrap_or(index)
            }
            _ => index,
        }
    }

    /// Write the item at `row` to `output`, on which the operation with this
    /// `index` has succeeded.
    #[inline(always)]
    fn keep(
        &self,
        output: &Mutex<BufWriter<File>>,
        index: u64,
        row: u64,
        path: &str,
        size: usize,
    ) -> Result<(), Failure> {
        if self.latest.is_some() {
            self.repeated(index, row, true);
            return Ok(());
        }
        let name = listed_name(path, self.mock_root.as_deref());
        self.items
            .write_row(&mut *output.lock().unwrap(), row, name, size)
            .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))
    }

    /// Likewise for an object that has this `state` now.
    fn keep_state(
        &self,
        output: &Mutex<BufWriter<File>>,
        index: u64,
        row: u64,
        path: &str,
        state: &State,
    ) -> Result<(), Failure> {
        if self.latest.is_some() {
            self.repeated(index, row, true);
            return Ok(());
        }
        let name = listed_name(path, self.mock_root.as_deref());
        self.items
            .write_state(&mut *output.lock().unwrap(), row, name, state)
            .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))
    }

    /// Tell the next operations on an object about the version that the one
    /// with this `index` has given it, and have `path` name that for the list.
    fn keep_version(&self, index: u64, row: u64, path: &mut String, version: &str) {
        if self.versions {
            self.items.set_version(index, row, version);
            versions::add(path, version);
        }
    }

    /// An operation on the item has failed, or nobody knows how it ended.
    #[cold]
    fn lose(&self, index: u64, row: u64) {
        self.repeated(index, row, false);
        // It is not lost as long as it can be tried again.
        if let Some(gone) = self.gone.as_ref().filter(|_| self.retry.is_none()) {
            gone.add(row);
        }
    }

    fn repeated(&self, index: u64, row: u64, succeeded: bool) {
        if let Some(latest) = &self.latest {
            let mut latest = latest.lock().unwrap();
            let last = latest.entry(row).or_insert((index, succeeded));
            if last.0 <= index {
                *last = (index, succeeded);
            }
        }
    }

    /// List the finished items in `file`. Some can `repeat`.
    pub fn list(&mut self, file: File, repeat: bool) {
        self.output = Some(Mutex::new(BufWriter::new(file)));
        self.latest = repeat.then(Mutex::default);
    }

    /// Complete `output` when no lane uses it any more.
    pub fn conclude(&self) -> io::Result<()> {
        let Some(output) = &self.output else {
            return Ok(());
        };
        let mut output = output.lock().unwrap();
        let Some(latest) = &self.latest else {
            return output.flush();
        };
        let mut latest = latest.lock().unwrap();
        let (mut path, mut version) = (String::new(), String::new());
        let written = succeeded(&latest)
            .try_for_each(|row| {
                let size = match &self.files {
                    Some(_) => (self.items.local_path(row, &mut path))
                        .map(|listed| self.items.found_size(row, listed)),
                    None => self.items.last_path(row, &mut path, &mut version),
                };
                let size = size.map_err(io::Error::other)?;
                if self.versions {
                    versions::add(&mut path, &version);
                }
                let name = listed_name(&path, self.mock_root.as_deref());
                self.items.write_row(&mut *output, row, name, size)
            })
            .and_then(|()| output.flush());
        if written.is_err() {
            // Nobody knows which of them the file has.
            latest.clear();
        }
        written
    }

    /// How many items `output` lists, if that is not each success.
    pub fn listed(&self) -> Option<u64> {
        let latest = self.latest.as_ref()?.lock().unwrap();
        Some(succeeded(&latest).count() as u64)
    }
}

/// The items whose last operation has succeeded.
fn succeeded(latest: &BTreeMap<u64, (u64, bool)>) -> impl Iterator<Item = u64> {
    let succeeded = latest.iter().filter(|(_, (_, succeeded))| *succeeded);
    succeeded.map(|(&row, _)| row)
}

/// An operation with an index on the item at a row that is not over. Unless it
/// is forgotten, it has not succeeded.
struct Unfinished<'a>(&'a Plan, u64, u64);

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        self.0.lose(self.1, self.2);
    }
}

/// The name of an item in an item list. Java dummy-mock returns the generated
/// name without the destination. S3 returns the complete object path for handoff.
#[inline(always)]
pub(crate) fn listed_name<'a>(path: &'a str, mock_root: Option<&str>) -> &'a str {
    mock_root
        .and_then(|root| path.strip_prefix(root))
        .unwrap_or(path)
}

/// The data that a load moves.
#[derive(Default)]
pub(crate) struct Payloads {
    /// The sizes that each operation can have. None for a participant without
    /// any items of its own.
    pub sizes: Vec<(OpType, SizeBounds)>,
    /// If some of them are so large that they have parts.
    pub split: Option<split::Settings>,
}

pub struct Step {
    pub plan: Arc<Plan>,
    pub client: Option<ClientConfig>,
    pub paths: Option<Arc<paths::Paths>>,
    pub metrics: StepMetrics,
    pub byte_limit: Option<u64>,
    pub directory: PathBuf,
    pub publish: Publisher,
    pub progress: Option<spt_cluster::session::Progress>,
    pub last_publish: Mutex<Instant>,
    pub kind: StepKind,
}

pub struct Lane {
    plan: Arc<Plan>,
    client: Option<Client>,
    path: String,
    /// That of the object, if the request can name one.
    version: String,
    asked: retry::Asked,
    scratch: Vec<u8>,
}

impl by_bucket::Located for Lane {
    fn path(&self) -> &str {
        &self.path
    }
}

impl carrier::Direct for Lane {
    fn client(&self) -> &Client {
        self.client.as_ref().expect("an S3 load")
    }

    fn client_mut(&mut self) -> &mut Client {
        self.client.as_mut().expect("an S3 load")
    }

    fn requester(&mut self) -> Option<&mut Client> {
        self.client.as_mut()
    }

    fn attempt(&mut self, tries: u32) {
        self.asked.attempt(tries);
    }
}

impl Connection for Lane {
    fn ready(&mut self) -> bool {
        self.plan.goes_on()
    }

    /// Only for [selecting::Lane].
    async fn prepare(&mut self, _: u64) -> Result<(), Failure> {
        prepare(&mut self.client).await
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = &self.plan;
        let index = plan.turn(index).await;
        let row = plan.row(index);
        let unfinished = Unfinished(plan, index, row);
        let special = self.client.as_ref().is_some_and(Client::is_special);
        let named = special && self.client.as_ref().is_some_and(Client::names_versions);
        // As in v5, other steps only name the version of an object, which a
        // manifest can have, to delete it.
        let size = if self.client.is_none() && plan.files.is_some() {
            plan.items.local_path(row, &mut self.path)
        } else if named || plan.op == OpType::Delete {
            plan.items
                .locate(plan.op, row, &mut self.path, &mut self.version)
        } else {
            plan.items.path(row, &mut self.path)
        };
        if named && plan.retry.is_some() {
            self.asked.settle(&mut self.version);
        }
        let mut size = size.map_err(Failure::Fatal)?;
        let sample = if let Some(client) = &mut self.client {
            let sent = 'sent: {
                let (method, data) = match plan.op {
                    OpType::Create => (
                        "PUT",
                        plan.items
                            .payload(row, &self.path, &mut self.scratch)
                            .map_err(Failure::Fatal)?,
                    ),
                    OpType::Read => ("GET", &[] as &[u8]),
                    OpType::Stat => ("HEAD", &[] as &[u8]),
                    OpType::Update => ("PUT", &[] as &[u8]),
                    OpType::Delete if !special && !self.version.is_empty() => {
                        break 'sent client
                            .request_version::<false>("DELETE", &self.path, &self.version, &[])
                            .await;
                    }
                    OpType::Delete => ("DELETE", &[] as &[u8]),
                    _ => return Err(Failure::Fatal("unsupported operation".into())),
                };
                if special {
                    let version = &mut self.version;
                    let sent = client.request_special::<false>(method, &self.path, version, data);
                    let sent = Box::pin(sent).await;
                    if sent.is_ok() {
                        plan.keep_version(index, row, &mut self.path, version);
                    }
                    break 'sent sent;
                }
                client.request_typed(method, &self.path, data).await
            };
            let bytes = sent.map_err(|reason| plan.refuse(reason))?;
            Sample {
                bytes,
                latency_us: client.latency_us(),
                first_byte_us: Some(client.ttfb_us()),
            }
        } else if let Some(files) = &plan.files {
            if plan.op != OpType::Create {
                size = plan.items.found_size(row, size);
            }
            let work = (plan.op, row, None);
            let (path, scratch) = (&mut self.path, &mut self.scratch);
            let sample = files::perform(plan, files, work, size, path, scratch).await?;
            if plan.op == OpType::Read {
                // It may have been cut since somebody listed it.
                size = sample.bytes as usize;
                plan.items.set_size(index, row, size);
            }
            sample
        } else {
            if plan.versions {
                // Nothing asks for it, but a list still has it.
                let (path, version) = (&mut self.path, &mut self.version);
                let found = plan.items.versioned_path(row, path, version);
                found.map_err(Failure::Fatal)?;
                versions::add(path, version);
            }
            Sample {
                bytes: if matches!(plan.op, OpType::Create | OpType::Read) {
                    size as u64
                } else {
                    0
                },
                latency_us: 0,
                first_byte_us: None,
            }
        };
        if let Some(output) = &plan.output {
            plan.keep(output, index, row, &self.path, size)?;
        }
        std::mem::forget(unfinished);
        Ok(sample)
    }
}

/// Say in the log in `dir` what a load with these settings does not do although
/// they ask for it. It can hand its objects over to another one.
pub(crate) fn note(
    dir: &Path,
    id: &str,
    settings: &Value,
    op: OpType,
    kind: StepKind,
    hands_over: bool,
) -> Result<(), &'static str> {
    let whole = split::Settings::note(settings, op, kind);
    let notes = whole.map(|note| ("INFO", note)).into_iter();
    let delayed = !stages::delay(settings)?.is_zero();
    let idle = (delayed && !hands_over).then_some(
        "item.output.delay has no effect, as no other load gets the objects of this one",
    );
    // As in v5.
    let ordered = (kind == StepKind::Mixed && settings["load"]["op"]["shuffle"] == true).then_some(
        "load.op.shuffle has no effect on a mixed step, which always reads in a random order, creates objects in the order of their names, and deletes the oldest ones first",
    );
    let random = (kind == StepKind::Mixed && crate::order::Random::is_asked(settings)).then_some(
        "load.op.randomItems has no effect on a mixed step, which always reads in a random order",
    );
    let timed =
        deletes::are_asked(settings) && settings["output"]["metrics"]["timing"]["persist"] == true;
    let timed = timed.then_some(
        "output.metrics.timing.persist has no effect on a standalone DELETE, whose delete.requests.csv has the time of each request",
    );
    let idle = [idle, ordered, random, timed].into_iter().flatten();
    let idle = idle.map(|text| ("INFO", text.to_owned()));
    let notes: Vec<_> = notes.chain(cells::note(settings, op)).chain(idle).collect();
    crate::artifacts::note(dir, id, &notes).map_err(|_| "cannot write the notes of the step")
}

/// Connect for the next request. If this fails, so does the request.
async fn prepare(client: &mut Option<Client>) -> Result<(), Failure> {
    if let Some(client) = client {
        client.prepare().await;
    }
    Ok(())
}

impl Step {
    /// Whether each request selects its endpoint.
    pub fn selects(&self) -> bool {
        self.client.as_ref().is_some_and(ClientConfig::selects)
    }

    /// Record what a lane of a mixed step has just settled.
    fn record_settled(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        let metrics = self.settled_operation(shard);
        record(metrics.meters(), shard, duration, result);
    }

    /// The metrics of the type of operation that settled last on a shard.
    fn settled_operation(&self, shard: usize) -> &StepMetrics {
        let slot = self.plan.mix.as_ref().map_or(0, |mix| mix.settled(shard));
        self.metrics.operation(slot)
    }

    /// Count an object that is not what it should be, before its operation is
    /// recorded as failed.
    fn mark_corrupt(&self, shard: usize, path: &str) {
        self.metrics.meters().mark_corrupt(shard);
        if let Some(buckets) = self.metrics.buckets() {
            buckets.add(buckets.place(path), shard, Meters::mark_corrupt);
        }
    }

    /// With the number in flight, of which every operation of a mixed step
    /// has its own.
    fn each_operation(&self, in_flight: u64, act: impl Fn(&StepMetrics, u64)) {
        let Some(mix) = &self.plan.mix else {
            return act(&self.metrics, in_flight);
        };
        for (slot, metrics) in self.metrics.operations().enumerate() {
            act(metrics, mix.in_flight(slot));
        }
    }

    /// The metrics as others see them.
    pub(crate) fn row(&self) -> Value {
        let mut row = self.metrics.json();
        if let Some(deletes) = &self.plan.deletes {
            deletes.describe(&mut row);
        }
        if let Some(shards) = &self.plan.shards {
            shards.describe(&mut row);
        }
        row
    }

    /// One page of a listing counts as what it named.
    fn record_page(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        let Some(sample) = result else {
            return self.record(shard, duration, None);
        };
        let ttfb = sample.first_byte_us.unwrap_or_default();
        let meters = self.metrics.meters();
        meters.record_page(shard, duration, sample.latency_us, ttfb);
    }
}

#[inline]
fn record(meters: &Meters, shard: usize, duration: u64, result: Option<&Sample>) {
    if let Some(sample) = result {
        if let Some(ttfb) = sample.first_byte_us {
            meters.record_with_ttfb(shard, true, sample.bytes, duration, sample.latency_us, ttfb);
        } else {
            meters.record(shard, true, sample.bytes, duration, duration);
        }
    } else {
        meters.record(shard, false, 0, duration, 0);
    }
}

impl Workload for Step {
    type Client = Lane;
    fn connect(&self, _: usize, _: usize) -> Result<Lane, String> {
        Ok(Lane {
            plan: self.plan.clone(),
            client: self.client.as_ref().map(ClientConfig::client),
            path: String::with_capacity(128),
            version: String::new(),
            asked: retry::Asked::default(),
            scratch: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        record(self.metrics.meters(), shard, duration, result);
    }
    fn gives_up(&self) -> bool {
        let Some(seen) = &self.plan.fail_rate else {
            return false;
        };
        let rates = self.metrics.last_rates();
        let exceeded = rates[1] > rates[0];
        if exceeded {
            seen.get_or_init(|| rates);
        }
        exceeded
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        let limit = self.byte_limit?;
        let (ok, failed, bytes) = self.metrics.totals();
        Some(spt_engine::ByteProgress {
            limit,
            bytes,
            completed: ok + failed,
        })
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        if exhausted {
            self.metrics.mark_scheduling_ended();
        }
        self.each_operation(in_flight, |metrics, in_flight| metrics.tick(in_flight, 0));
        if let Some(stage) = &self.plan.stage {
            // The step writes and publishes the rows of all its loads.
            if stage.is_exhausted() {
                self.metrics.mark_scheduling_ended();
            }
            return Ok(());
        }
        if self.kind != StepKind::Precondition {
            self.metrics
                .write_periodic(&self.directory)
                .map_err(|_| "cannot write periodic metrics")?;
        }
        let mut last = self.last_publish.lock().unwrap();
        if last.elapsed() >= Duration::from_millis(500) {
            if let Some(progress) = &self.progress {
                if let Some(cut) = self.metrics.progress() {
                    progress.publish(cut);
                }
            } else {
                (self.publish)(self.row());
            }
            *last = Instant::now();
        }
        Ok(())
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.each_operation(in_flight, |metrics, in_flight| {
            metrics.close_window(stop.cause(), in_flight);
        });
    }
}

/// Wait for a few requests outside the step's own threads.
fn control<T>(
    budget: Duration,
    late: &str,
    stop: impl Fn() -> bool,
    work: impl Future<Output = Result<T, String>>,
) -> Result<T, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| "cannot prepare S3")?;
    let result = runtime.block_on(async {
        tokio::select! {
            result = work => result,
            _ = async {
                while !stop() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            } => Err("cancelled".into()),
            _ = tokio::time::sleep(budget) => Err(late.into()),
        }
    });
    runtime.shutdown_background();
    result
}

pub struct Target {
    pub deadline: Option<Instant>,
    pub paths: Option<Arc<paths::Paths>>,
    config: ClientConfig,
    /// For the check of the buckets, whose requests can take turns. Otherwise
    /// they all go to the first endpoint.
    errands: ClientConfig,
    buckets: buckets::Targets,
    /// Those that no load of the step creates.
    others: Option<buckets::Targets>,
    checked: bool,
    /// Nobody has to ask the buckets for versions any more.
    adjusted: bool,
    /// The load has no operations.
    idle: bool,
    create: bool,
}

enum Route {
    Default(ClientConfig),
    Planned(paths::Selection),
}

pub struct TargetSettings {
    route: Route,
    create: bool,
}

pub(crate) fn bucket_name(path: &str) -> Result<&str, &'static str> {
    path.strip_prefix('/')
        .and_then(|p| p.split_once('/'))
        .map(|(b, _)| b)
        .filter(|s| !s.is_empty())
        .ok_or("missing target bucket")
}

/// Whether S3 can have an object with the longest path that a step creates.
pub(crate) fn check_key(path: &str) -> Result<(), String> {
    let bucket = bucket_name(path)?;
    let length = path.len() - bucket.len() - 2;
    if length > spt_driver_s3::MAX_KEY {
        return Err(format!(
            "item.naming and item.output.path give object keys of up to {length} bytes, and S3 allows {}",
            spt_driver_s3::MAX_KEY
        ));
    }
    Ok(())
}

/// What sends the requests of a step without NIC paths.
fn client(v: &Value) -> Result<ClientConfig, String> {
    #[cfg(feature = "s3-aws")]
    if spt_core::uses_sdk(v) {
        return spt_driver_s3_aws::client(v);
    }
    ClientConfig::from_config(v)
}

/// For requests of a load that sends no others, such as one of NOOP operations.
pub(crate) fn errands(v: &Value) -> Result<ClientConfig, String> {
    Ok(client(v)?.apart())
}

impl TargetSettings {
    pub(crate) fn planned(&self) -> Option<paths::Planned> {
        match &self.route {
            Route::Planned(plan) => Some(plan.planned()),
            Route::Default(_) => None,
        }
    }

    pub fn from_config(v: &Value, op: OpType) -> Result<Option<Self>, String> {
        let s3 = spt_core::uses_s3(v);
        if paths::nic_set(v) && (!s3 || op == OpType::Noop) {
            return Err("NIC Sets require an S3 object workload".into());
        }
        if spt_core::selects_endpoint(v)
            && (paths::requested(v) || v["storage"]["driver"]["type"] != "s3")
        {
            return Err(
                "storage.net.endpoint.selection needs storage.driver.type=s3 without NIC Sets"
                    .into(),
            );
        }
        match v["storage"]["driver"]["type"].as_str() {
            Some("dummy-mock" | "fs") => return Ok(None),
            _ if spt_core::uses_tables(v) => return Ok(None),
            _ if s3 && op == OpType::Noop => return Ok(None),
            _ if s3 => {}
            _ => return Err("driver unavailable in the native single-node build".into()),
        }
        if spt_core::uses_sdk(v) && paths::requested(v) {
            return Err(
                "the s3-aws storage driver cannot choose NICs, which needs storage.driver.type s3 or s3-rdma"
                    .into(),
            );
        }
        if spt_core::reads_metadata_only(v) && v["storage"]["driver"]["type"] != "s3" {
            return Err(
                "storage.net.http.read.metadata.only=true needs storage.driver.type=s3".into(),
            );
        }
        let route = if paths::requested(v) {
            Route::Planned(paths::Selection::parse(v)?)
        } else {
            Route::Default(client(v)?)
        };
        let create = op == OpType::Create && v["storage"]["targetBucket"]["provision"] == true;
        Ok(Some(Self { route, create }))
    }

    /// Have the operations of a load of this type write to `traces`. A mixed step
    /// has several types.
    pub(crate) fn trace(&mut self, traces: &traces::Traces, op: Option<OpType>, versions: bool) {
        let Some(trace) = &traces.operations else {
            return;
        };
        let clients = match &mut self.route {
            Route::Default(config) => std::slice::from_mut(config),
            Route::Planned(selection) => selection.clients(),
        };
        for client in clients {
            *client = client.clone().traced(trace.clone(), op, versions);
        }
    }

    /// For requests before anything else is ready. They take the route that the
    /// kernel chooses.
    pub(crate) fn errands(&self) -> ClientConfig {
        match &self.route {
            Route::Default(config) => config.apart(),
            Route::Planned(selection) => selection.errands(),
        }
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn idle_paths(
        self,
        limits: &mut spt_engine::Limits,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<Arc<paths::Paths>>, crate::StepError> {
        let Route::Planned(selection) = self.route else {
            return Ok(None);
        };
        let (_, paths) = selection.resolve(paths::Work {
            payloads: &Payloads::default(),
            group: None,
            limits,
            stop,
        })?;
        // The devices opened. An idle slice needs nothing else from them.
        paths.release()?;
        Ok(Some(paths))
    }

    /// `group` is that of all loads, if the step has several.
    pub fn resolve(
        self,
        buckets: buckets::Targets,
        payloads: &Payloads,
        group: Option<&spt_nic::pool::Group>,
        limits: &mut spt_engine::Limits,
        stop: &dyn Fn() -> bool,
    ) -> Result<Target, crate::StepError> {
        let (config, paths) = match self.route {
            Route::Default(config) => {
                config.ready().map_err(crate::StepError::Configuration)?;
                (config, None)
            }
            Route::Planned(selection) => {
                let (control, paths) = selection.resolve(paths::Work {
                    payloads,
                    group,
                    limits,
                    stop,
                })?;
                (control, Some(paths))
            }
        };
        Ok(Target {
            deadline: None,
            paths,
            errands: config.apart(),
            config,
            buckets,
            others: None,
            checked: false,
            adjusted: false,
            idle: false,
            create: self.create,
        })
    }
}

/// Check the buckets of all loads of a step that nobody has checked yet. Those
/// that no load creates come first, so that nothing is created if one of them
/// is missing. `first` says whether this engine may create a bucket. With
/// workers, only the first one does.
pub(crate) fn check(
    mut targets: Vec<&mut Target>,
    first: bool,
    cancel: &AtomicBool,
) -> Result<buckets::Report, String> {
    targets.retain(|target| !target.checked);
    let creators = targets.iter().filter(|target| target.create);
    let written = creators.flat_map(|target| target.buckets.written());
    let written: HashSet<_> = written.map(str::to_owned).collect();
    let mut report = buckets::Report::default();
    for target in &mut targets {
        let others = target.buckets.apart(&written);
        let ask = async |errand: buckets::Errand<'_>| others.check(errand).await;
        report.add(target.ask(&others, first, cancel, ask)?);
        target.others = Some(others);
        if report.refusal.is_some() {
            return Ok(report);
        }
    }
    // Another load may use what one creates.
    targets.sort_by_key(|target| !target.create || target.buckets.written().next().is_none());
    for target in &mut targets {
        let buckets = &target.buckets;
        let ask = async |errand: buckets::Errand<'_>| buckets.check(errand).await;
        report.add(target.ask(buckets, first, cancel, ask)?);
        if report.refusal.is_some() {
            return Ok(report);
        }
        target.checked = true;
    }
    Ok(report)
}

/// Have the buckets of all loads keep the versions of their objects, if these
/// work with them and nobody has done it yet. This can change a bucket, so the
/// step should be able to start, on every worker.
pub(crate) fn adjust(
    targets: Vec<&mut Target>,
    cancel: &AtomicBool,
    report: &mut buckets::Report,
) -> Result<(), String> {
    let used = |target: &&mut Target| target.config.versions() && !target.idle && !target.adjusted;
    for target in targets.into_iter().filter(used) {
        if let Some(others) = target.others.take() {
            target.buckets.join(others);
        }
        let ask = async |errand: buckets::Errand<'_>| {
            target.buckets.adjust(errand, report).await?;
            Ok(buckets::Report::default())
        };
        target.ask(&target.buckets, false, cancel, ask)?;
        target.adjusted = true;
    }
    Ok(())
}

/// The same for a step with this ID on a single host. Its log in `dir` says
/// which buckets it has.
pub(crate) fn settle(
    mut targets: Vec<&mut Target>,
    dir: &Path,
    id: &str,
    settings: &Value,
    cancel: &AtomicBool,
) -> Result<(), String> {
    let mut report = check(
        targets.iter_mut().map(|target| &mut **target).collect(),
        true,
        cancel,
    )?;
    let adjusted = match report.refusal {
        None => adjust(targets, cancel, &mut report),
        Some(_) => Ok(()),
    };
    report.note(dir, id, &settings["run"]["id"])?;
    adjusted?;
    let Some(refusal) = report.refusal else {
        return Ok(());
    };
    let refusal = refusal.to_string();
    crate::artifacts::complain(dir, &refusal).map_err(|_| "cannot write the log of the step")?;
    Err(refusal)
}

impl Target {
    /// Somebody else has checked the buckets.
    pub fn trust(&mut self) {
        self.checked = true;
    }

    /// Nobody needs to look at the buckets.
    pub fn leave(&mut self) {
        (self.checked, self.idle) = (true, true);
    }

    /// To look at its objects, once its buckets are checked.
    pub fn client(&self) -> ClientConfig {
        self.config.apart()
    }

    /// For the operations of the step, once its buckets are checked.
    pub fn connect(self) -> ClientConfig {
        self.config
    }

    /// Do something about these buckets within the time for it.
    fn ask(
        &self,
        buckets: &buckets::Targets,
        first: bool,
        cancel: &AtomicBool,
        work: impl AsyncFnOnce(buckets::Errand<'_>) -> Result<buckets::Report, String>,
    ) -> Result<buckets::Report, String> {
        // A client without work would still take the turn of an endpoint.
        if buckets.is_empty() {
            return Ok(buckets::Report::default());
        }
        let late = buckets::LATE;
        let budget = match self.deadline {
            Some(deadline) => deadline
                .checked_duration_since(Instant::now())
                .ok_or(late)?,
            // Each request has its own.
            None => Duration::MAX,
        };
        let stop = || cancel.load(Relaxed);
        let report = control(budget, late, stop, async {
            let errand = buckets::Errand {
                client: if self.errands.selects() {
                    self.errands.client()
                } else {
                    self.config.apart().client()
                },
                create: self.create,
                first,
                deadline: self.deadline,
                cancel,
            };
            work(errand).await
        })?;
        if self.deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(late.into());
        }
        Ok(report)
    }
}
