//! Loads whose objects are files. A system call about one can block for as long
//! as a file system likes, so the lanes leave it to other threads, of which
//! each operation in flight has its own.
use super::{
    Plan,
    cells::Work,
    mixed::{Choice, Settings},
    split,
};
use crate::artifacts::Note;
use serde_json::Value;
use spt_core::OpType;
use spt_data::{BucketSet, ItemPlan, Items, Wanted};
use spt_driver_fs as fs;
use spt_engine::{Failure, Sample};
use std::{
    io,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// How long the end of a load waits for files that nobody waits for any more.
const LATE: Duration = Duration::from_secs(10);

/// What the lanes of a load with files share.
#[derive(Default)]
pub(crate) struct Files {
    /// The first thing that went wrong.
    pub error: OnceLock<String>,
    state: Arc<State>,
}

#[derive(Default)]
struct State {
    stop: AtomicBool,
    /// Calls without an end.
    running: AtomicUsize,
}

struct Running(Arc<State>);

impl Running {
    fn new(state: &Arc<State>) -> Self {
        state.running.fetch_add(1, Relaxed);
        Self(state.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.running.fetch_sub(1, Relaxed);
    }
}

pub(crate) fn are_used(v: &Value) -> bool {
    v["storage"]["driver"]["type"] == "fs"
}

/// Refuse what nothing does to files, and what v5 ignores or never ends.
pub(crate) fn validate(v: &Value, op: OpType) -> Result<(), String> {
    if !are_used(v) {
        return Ok(());
    }
    let (item, storage) = (&v["item"], &v["storage"]);
    let object = &storage["object"];
    let versions = [&object["versioning"], &storage["net"]["http"]["versioning"]];
    let directory = item["output"]["path"].as_str();
    let source = item["input"]["path"].as_str().unwrap_or_default();
    let refusal = if matches!(op, OpType::Stat | OpType::List) {
        format!("has no {} operation", op.as_str())
    } else if op == OpType::Create && directory.is_none_or(str::is_empty) {
        "needs item.output.path, the directory of new files".into()
    } else if split::are_asked(v, op)? {
        "stores and reads whole files and needs item.data.ranges.threshold=0".into()
    } else if versions.iter().any(|on| **on == true) || object["tagging"]["enabled"] == true {
        "has no versions or tags of objects".into()
    } else if storage["checksum"]["enabled"] == true {
        "has no checksums".into()
    } else if spt_core::reads_metadata_only(v) {
        "has no metadata to read without the content of a file".into()
    } else if BucketSet::parse(v)?.is_listed() {
        "has no buckets and needs an empty storage.targetBucket.names".into()
    } else if !source.is_empty() && !source.starts_with('/') {
        // v5 takes it for one below the root, unlike any other path of a file.
        "needs a whole path in item.input.path, one that starts with /".into()
    } else {
        return Ok(());
    };
    Err(format!("the fs storage driver {refusal}"))
}

/// Refuse operations on files that nobody has named, and those of a mixed step
/// that files do not have.
pub(crate) fn check(items: &ItemPlan, op: OpType, mix: Option<&Settings>) -> Result<(), String> {
    if let Some(mix) = mix {
        if mix.has(OpType::Stat) {
            return Err("the fs storage driver has no STAT operation".into());
        }
    } else if matches!(op, OpType::Read | OpType::Update | OpType::Delete) && !items.has_inventory()
    {
        let op = op.as_str().to_lowercase();
        return Err(format!(
            "the fs storage driver needs item.input.file, a list of the files to {op}, or item.input.path, their directory"
        ));
    }
    Ok(())
}

impl Plan {
    /// The items of an operation, which those of a mixed step choose.
    pub(crate) fn source(&self, choice: Option<&Choice>) -> &Items {
        let chosen = self.mix.as_ref().zip(choice);
        chosen.map_or(&self.items, |(mix, choice)| mix.source(&self.items, choice))
    }

    /// For the log of the step.
    pub(crate) fn first_error(&self) -> Option<String> {
        let file = self.files.as_ref().and_then(|files| files.error.get());
        let storage = || Some(self.storage_error.get()?.to_string());
        let tables = || self.tables.as_ref()?.first_error();
        file.cloned().or_else(storage).or_else(tables)
    }
}

/// Once the lanes of a load have ended, some calls can still go on for operations
/// that it gave up. Nothing that they have not done yet may happen now.
pub(crate) fn give_up(plan: &Plan) {
    if let Some(files) = &plan.files {
        files.state.stop.store(true, Relaxed);
    }
}

/// Wait for these calls of all loads, and say how many do not end.
pub(crate) fn settle<'a>(plans: impl Iterator<Item = &'a Plan> + Clone) -> Option<Note> {
    plans.clone().for_each(give_up);
    let states = plans.filter_map(|plan| Some(&plan.files.as_ref()?.state));
    let since = Instant::now();
    loop {
        let left: usize = states
            .clone()
            .map(|state| state.running.load(Relaxed))
            .sum();
        if left == 0 {
            return None;
        }
        if since.elapsed() >= LATE {
            let seconds = LATE.as_secs();
            let text = format!(
                "{left} operations on files have not ended {seconds} s after the others, and nobody waits for them any more"
            );
            return Some(("WARN", text));
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// An operation on a file, with the buffers of its lane.
struct Job {
    plan: Arc<Plan>,
    choice: Option<Choice>,
    op: OpType,
    row: u64,
    size: u64,
    path: String,
    scratch: Vec<u8>,
    /// Only for some parts of the file, or to change or compare it.
    work: Option<Work>,
    began: Instant,
    running: Running,
}

/// The bytes of a new file.
struct Content<'a> {
    items: &'a Items,
    row: u64,
    path: &'a str,
    scratch: &'a mut Vec<u8>,
}

impl fs::Content for Content<'_> {
    fn piece(&mut self, from: u64) -> io::Result<&[u8]> {
        let piece = self.items.piece(self.row, self.path, from, self.scratch);
        piece.map_err(io::Error::other)
    }
}

impl Job {
    fn run(&mut self) -> Result<Sample, fs::Error> {
        let (path, stop) = (&*self.path, &self.running.0.stop);
        let mut sample = Sample {
            bytes: 0,
            latency_us: 0,
            first_byte_us: None,
        };
        if let Some(work) = self.work.take() {
            return self.run_parts(&work, sample);
        }
        match self.op {
            OpType::Create => {
                let mut content = Content {
                    items: self.plan.source(self.choice.as_ref()),
                    row: self.row,
                    path,
                    scratch: &mut self.scratch,
                };
                sample.bytes = fs::create(path, &mut content, stop)?;
            }
            OpType::Read => {
                let scratch = &mut self.scratch;
                let contents = fs::read(path, self.size, scratch, self.began, stop)?;
                sample.bytes = contents.bytes;
                // As in v5, an answer begins when all of it is there.
                sample.latency_us = micros(self.began.elapsed());
                sample.first_byte_us = contents.first.map(micros);
            }
            _ => fs::delete(path, stop)?,
        }
        Ok(sample)
    }

    fn run_parts(&mut self, work: &Work, mut sample: Sample) -> Result<Sample, fs::Error> {
        let (path, stop) = (&*self.path, &self.running.0.stop);
        if let Some(source) = &work.source {
            sample.bytes = fs::copy(source, path, work.state.size, stop)?;
            return Ok(sample);
        }
        let Work { state, stamp, .. } = work;
        let parts = work.spans.iter().map(|span| (span.first(), span.length()));
        let cells = self.plan.cells.as_ref();
        let layers = cells.and_then(|cells| cells.layers.as_ref());
        if self.op == OpType::Update {
            let layers = layers.expect("an update has data");
            let fill = |first, from, size, out: &mut Vec<u8>| {
                let wanted = Wanted {
                    state,
                    stamp: *stamp,
                    first,
                    from,
                    size,
                };
                layers.fill(wanted, out).map_err(io::Error::other)
            };
            sample.bytes = fs::update(path, parts, !work.ranged, &mut self.scratch, fill, stop)?;
            return Ok(sample);
        }
        let mut differs = |at, bytes: &[u8]| layers?.differs(state, at, bytes);
        let check = work.verify.then_some(&mut differs as fs::Check<'_>);
        let (end, buffer) = (work.end, &mut self.scratch);
        let contents = fs::read_parts(path, parts, buffer, check, end, self.began, stop)?;
        sample.bytes = contents.bytes;
        sample.latency_us = micros(self.began.elapsed());
        sample.first_byte_us = contents.first.map(micros);
        Ok(sample)
    }
}

fn micros(time: Duration) -> u64 {
    time.as_micros().max(1) as u64
}

/// Do an operation on the file at `row`, which has this `path` and, as far as its
/// list knows, this `size`.
pub(crate) async fn perform(
    plan: &Arc<Plan>,
    files: &Files,
    (op, row, choice): (OpType, u64, Option<Choice>),
    size: usize,
    path: &mut String,
    scratch: &mut Vec<u8>,
) -> Result<Sample, Failure> {
    if op == OpType::Noop {
        return Ok(Sample {
            bytes: 0,
            latency_us: 0,
            first_byte_us: None,
        });
    }
    let job = Job {
        plan: plan.clone(),
        choice,
        op,
        row,
        size: size as u64,
        path: std::mem::take(path),
        scratch: std::mem::take(scratch),
        work: None,
        began: Instant::now(),
        running: Running::new(&files.state),
    };
    finish(files, job, path, scratch).await
}

/// Do `work` on the file at `path`.
pub(crate) async fn work(
    plan: &Arc<Plan>,
    files: &Files,
    work: Work,
    path: &mut String,
    scratch: &mut Vec<u8>,
) -> Result<Sample, Failure> {
    let job = Job {
        plan: plan.clone(),
        choice: None,
        op: plan.op,
        row: 0,
        size: 0,
        path: std::mem::take(path),
        scratch: std::mem::take(scratch),
        work: Some(work),
        began: Instant::now(),
        running: Running::new(&files.state),
    };
    finish(files, job, path, scratch).await
}

/// Leave `job` to another thread.
async fn finish(
    files: &Files,
    mut job: Job,
    path: &mut String,
    scratch: &mut Vec<u8>,
) -> Result<Sample, Failure> {
    let done = tokio::task::spawn_blocking(move || {
        let result = job.run();
        (result, job.path, job.scratch)
    });
    let (result, own, buffer) = done
        .await
        .map_err(|_| Failure::Fatal("an operation on a file broke off".into()))?;
    (*path, *scratch) = (own, buffer);
    result.map_err(|reason| {
        files.error.get_or_init(|| reason.to_string());
        Failure::Storage
    })
}
