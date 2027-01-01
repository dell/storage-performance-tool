//! What a step has done in each bucket of a set. Java BucketMeters,
//! BucketStepFence, BucketRows and MetricsBucketCsvLogMessage.
use super::{
    Counts, Rows, StepMetrics, Timings, Window,
    artifacts::{MIB, timing_cells, timing_header},
    meter::{Bins, Meters, Shard},
};
use serde::{Deserialize, Serialize};
use spt_core::{OpType, SteadyWindowStatus, format_spt_iso8601_utc};
use std::{
    collections::HashMap,
    fmt::Write as _,
    fs,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{
            AtomicBool,
            Ordering::{Acquire, Release},
        },
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

pub const TOTAL: &str = "metrics.bucket.total.csv";
pub const STEADY: &str = "metrics.bucket.steady.total.csv";
const INVALID: &str = "invalid worker bucket metrics";

/// The buckets of a set in their order. All others share the place after them.
#[derive(Debug)]
pub(super) struct Members {
    names: Vec<String>,
    places: HashMap<String, usize>,
}

impl Members {
    pub fn new(names: Vec<String>) -> Self {
        let places = names.iter().cloned().zip(0..).collect();
        Self { names, places }
    }

    pub fn places(&self) -> usize {
        self.names.len() + 1
    }

    fn place(&self, path: &str) -> usize {
        let path = path.strip_prefix('/').unwrap_or(path);
        let bucket = path.split_once('/').map_or(path, |(bucket, _)| bucket);
        self.places.get(bucket).copied().unwrap_or(self.names.len())
    }
}

/// How many threads have meters of their own. The buckets of a large set share
/// theirs, which costs less the more buckets there are.
pub(super) fn stripes(places: usize, shards: usize) -> usize {
    const ROOM: usize = 64 << 20;
    (ROOM / (places * Shard::SIZE)).clamp(1, shards.max(1))
}

/// The meters that an operation type has for each bucket.
pub struct BucketMeters {
    members: Arc<Members>,
    meters: Arc<Meters>,
    stripes: usize,
    window: Mutex<Follower>,
    /// The window of the step is over, so the last cuts are being taken.
    closed: AtomicBool,
    /// What each thread has to record after those. The step is about to end,
    /// so this is not much.
    held: Box<[Held]>,
}

type Record = Box<dyn FnOnce(&Meters, usize) + Send>;

#[derive(Default)]
#[repr(align(128))]
struct Held(Mutex<Vec<(usize, Record)>>);

/// What a bucket has of the steady window. Its first cut comes a little later
/// than that of the step, as it does not stop it.
struct Span {
    counts: Counts,
    timings: [Bins; 3],
    length: Duration,
    /// How much later the cuts were.
    late: [Duration; 2],
    /// How long the last cut took.
    pass: Duration,
}

/// When the window of the step ended, and when nothing was added to those of
/// the buckets any more.
struct End([Instant; 2]);

/// Takes the cuts of all buckets, apart from the thread that stops the step.
#[derive(Default)]
enum Follower {
    #[default]
    Waiting,
    Open(Option<mpsc::Sender<End>>, JoinHandle<Option<Vec<Span>>>),
    Over(Option<Arc<[Span]>>),
}

fn cut(shards: &[Shard]) -> (Counts, [Bins; 3]) {
    (Counts::read(shards), Bins::read(shards))
}

/// Wait for the end of the window that the step opened at `start`. Without one
/// there is no step any more.
fn measure(
    meters: &Meters,
    stripes: usize,
    start: Instant,
    end: &mpsc::Receiver<End>,
) -> Option<Vec<Span>> {
    let all = || meters.shards().chunks(stripes);
    let first: Vec<_> = all().map(|shards| (Instant::now(), cut(shards))).collect();
    let End([end, closed]) = end.recv().ok()?;
    let spans = all().zip(first).map(|(shards, (from, (old, before)))| {
        let began = Instant::now();
        // The window of a bucket that was cut too late is empty.
        let (from, counts, timings) = if from < closed {
            let (counts, timings) = cut(shards);
            let mut before = before.iter();
            let timings = timings.map(|bins| bins.since(before.next().expect("as many timings")));
            (from, counts.since(old), timings)
        } else {
            (closed, Counts::default(), Default::default())
        };
        Span {
            counts,
            timings,
            length: closed.saturating_duration_since(from),
            late: [
                from.saturating_duration_since(start),
                closed.saturating_duration_since(end),
            ],
            pass: began.elapsed(),
        }
    });
    Some(spans.collect())
}

impl BucketMeters {
    pub(super) fn new(members: Arc<Members>, shards: usize) -> Self {
        let stripes = stripes(members.places(), shards);
        Self {
            meters: Arc::new(Meters::new(members.places() * stripes)),
            members,
            stripes,
            window: Mutex::default(),
            closed: AtomicBool::new(false),
            held: (0..shards).map(|_| Held::default()).collect(),
        }
    }

    /// Where an operation on the object with this path counts.
    #[inline]
    pub fn place(&self, path: &str) -> usize {
        self.members.place(path)
    }

    /// Record something in a place for a thread of the step, in the meters and
    /// at their shard that `act` gets.
    #[inline]
    pub fn add(
        &self,
        place: usize,
        shard: usize,
        act: impl FnOnce(&Meters, usize) + Send + 'static,
    ) {
        let at = place * self.stripes + shard % self.stripes;
        if self.closed.load(Acquire) {
            let held = &self.held[shard].0;
            held.lock().unwrap().push((at, Box::new(act)));
        } else {
            act(&self.meters, at);
        }
    }

    fn of(&self, place: usize) -> &[Shard] {
        &self.meters.shards()[place * self.stripes..][..self.stripes]
    }

    /// Do what the window of the step does, which began at `zero`.
    pub(super) fn follow(&self, window: &Window, zero: Instant) {
        let (Some(start), length) = window.span() else {
            return;
        };
        let start = zero + start;
        let mut own = self.window.lock().unwrap();
        if let Follower::Waiting = *own {
            let (send, receive) = mpsc::channel();
            let (meters, stripes) = (self.meters.clone(), self.stripes);
            let thread = thread::Builder::new()
                .name("bucket cuts".into())
                .spawn(move || measure(&meters, stripes, start, &receive));
            *own = match thread {
                Ok(thread) => Follower::Open(Some(send), thread),
                Err(_) => Follower::Over(None),
            };
        }
        if let Follower::Open(send, _) = &mut *own
            && let Some(length) = length
            && let Some(send) = send.take()
        {
            self.closed.store(true, Release);
            // If the thread has died, there is nothing to measure.
            let _ = send.send(End([start + length, Instant::now()]));
        }
    }

    /// The step is over. Wait for the last cuts, and record the rest.
    pub(super) fn settle(&self) {
        let mut window = self.window.lock().unwrap();
        *window = Follower::Over(match std::mem::take(&mut *window) {
            Follower::Waiting => None,
            Follower::Open(send, thread) => {
                drop(send);
                thread.join().ok().flatten().map(Into::into)
            }
            Follower::Over(spans) => spans,
        });
        for held in &self.held {
            for (at, act) in held.0.lock().unwrap().drain(..) {
                act(&self.meters, at);
            }
        }
    }
}

/// What precedes the lines of an operation type in the file of a worker.
#[derive(Serialize, Deserialize)]
struct Head {
    step: String,
    op: OpType,
    members: Vec<String>,
    elapsed: Duration,
    /// When the window of the worker began, and whether its buckets have one.
    window: Option<Duration>,
    measured: bool,
}

/// What a worker has in one place.
#[derive(Serialize, Deserialize)]
struct Line {
    place: usize,
    counts: Counts,
    timings: Timings,
    window: Option<Measured>,
}

#[derive(Serialize, Deserialize)]
struct Measured {
    counts: Counts,
    timings: Timings,
    length: Duration,
    late: [Duration; 2],
    pass: Duration,
}

impl StepMetrics {
    /// What a worker tells of the buckets, place after place.
    fn told(&self) -> Option<(Head, impl Iterator<Item = Line> + '_)> {
        let buckets = self.buckets.as_ref()?;
        let state = self.state.lock().unwrap();
        let elapsed = state.terminal.as_ref()?.sample.time;
        let window = state.window.result.as_ref().and_then(|window| window.start);
        drop(state);
        let spans = match &*buckets.window.lock().unwrap() {
            Follower::Over(spans) => spans.clone(),
            _ => None,
        };
        let head = Head {
            step: self.step_id.clone(),
            op: self.op_type,
            members: buckets.members.names.clone(),
            elapsed,
            window,
            measured: spans.is_some(),
        };
        let lines = (0..buckets.members.places()).map(move |place| {
            let shards = buckets.of(place);
            let span = spans.as_ref().and_then(|spans| spans.get(place));
            Line {
                place,
                counts: Counts::read(shards),
                timings: Timings::read(shards),
                window: span.map(|span| {
                    let [duration, latency, ttfb] = span.timings.each_ref().map(Bins::timing);
                    Measured {
                        counts: span.counts,
                        timings: Timings {
                            duration,
                            latency,
                            ttfb,
                        },
                        length: span.length,
                        late: span.late,
                        pass: span.pass,
                    }
                }),
            }
        });
        Some((head, lines))
    }
}

/// Where a node has what it did in each bucket.
pub enum BucketSource<'a> {
    /// In the meters of this process.
    Here,
    /// In what [Rows::export_buckets] wrote.
    File(Box<dyn BufRead + 'a>),
    /// It had nothing to do.
    Idle,
    /// It did not tell for this reason.
    Missing(&'static str),
}

enum Lines<'a, I> {
    Here(I),
    File(&'a mut dyn BufRead),
}

fn parse<T: for<'de> Deserialize<'de>>(source: &mut dyn BufRead) -> Result<T, &'static str> {
    /// Longer than any line with three histograms of the step and of its window.
    const LONGEST: u64 = 4 << 20;
    let mut line = Vec::new();
    io::Read::take(source, LONGEST)
        .read_until(b'\n', &mut line)
        .map_err(|_| INVALID)?;
    serde_json::from_slice(&line).map_err(|_| INVALID)
}

impl<I: Iterator<Item = Line>> Lines<'_, I> {
    fn next(&mut self, place: usize, measured: bool) -> Result<Line, &'static str> {
        let mut line = match self {
            Self::Here(lines) => lines.next().ok_or(INVALID)?,
            Self::File(source) => parse(*source)?,
        };
        line.timings.validate(false).map_err(|_| INVALID)?;
        if line.place != place
            || line.window.is_some() != measured
            || line.counts.corrupt > line.counts.failed
        {
            return Err(INVALID);
        }
        if let Some(window) = &mut line.window {
            window.timings.validate(true).map_err(|_| INVALID)?;
        }
        Ok(line)
    }
}

/// The sum of what several nodes have in one place.
struct Sum {
    counts: Counts,
    timings: Timings,
    /// Per second, each node for the time that it took itself.
    rates: [f64; 2],
}

impl Sum {
    fn of(parts: Vec<(Counts, Timings, Duration)>, window: bool) -> Result<Self, &'static str> {
        let mut sum = Self {
            counts: Counts::default(),
            timings: Timings::read(&[]),
            rates: [0.; 2],
        };
        for (counts, timings, time) in parts {
            sum.counts.add(counts).map_err(|_| INVALID)?;
            sum.timings.add(&timings, window).map_err(|_| INVALID)?;
            let seconds = time.as_secs_f64();
            if seconds > 0. {
                sum.rates[0] += counts.success as f64 / seconds;
                sum.rates[1] += counts.bytes as f64 / seconds;
            }
        }
        Ok(sum)
    }

    /// The cells from CountSucc on.
    fn cells(&self, seconds: f64, quantiles: &[f64]) -> Vec<String> {
        let (counts, duration) = (self.counts, &self.timings.duration);
        let mut cells = vec![
            counts.success.to_string(),
            counts.failed.to_string(),
            counts.corrupt.to_string(),
            counts.bytes.to_string(),
            seconds.to_string(),
            if duration.hist.is_empty() {
                String::new()
            } else {
                (duration.sum as f64 / 1e6).to_string()
            },
            self.rates[0].to_string(),
            (self.rates[1] / MIB).to_string(),
        ];
        let Timings {
            duration,
            latency,
            ttfb,
        } = &self.timings;
        for timing in [duration, latency, ttfb] {
            timing_cells(&mut cells, timing, quantiles, true, false);
        }
        cells
    }
}

/// How many cells [Sum::cells] are.
fn statistics(quantiles: &[f64]) -> usize {
    8 + 3 * (3 + quantiles.len())
}

fn header(quantiles: &[f64]) -> String {
    let mut header = String::from(
        "DateTimeISO8601,BucketKind,MemberIndex,Bucket,OpType,NodesExpected,NodesReceived,\
         BucketData,CountSucc,CountFail,CountCorrupt,Size,StepDuration[s],DurationSum[s],\
         TPAvg[op/s],BWAvg[MiB/s]",
    );
    timing_header(&mut header, quantiles);
    header
}

const STEADY_COLUMNS: &str = "SteadyStart[s],SteadyTurnovers,SteadyTrend[%],SteadyCV,SteadyStatus,\
                              StartDelay[ms],EndDelay[ms],PassDuration[ms]";

fn quoted(name: &str) -> String {
    if name.contains(['"', ',']) {
        format!("\"{}\"", name.replace('"', "\"\""))
    } else {
        name.to_owned()
    }
}

fn millis(time: Duration) -> f64 {
    time.as_nanos() as f64 / 1e6
}

/// Both files of a directory.
struct Files {
    total: String,
    steady: String,
    notes: BucketNotes,
}

/// What messages.log says about the files in the same directory, and whether
/// all is well.
#[derive(Debug, PartialEq, Eq)]
pub struct BucketNotes {
    pub dir: PathBuf,
    pub lines: Vec<(bool, String)>,
}

impl StepMetrics {
    /// The rows of one operation type. `self` has the totals of all `nodes`.
    fn bucket_rows(
        &self,
        members: &Members,
        nodes: &[String],
        sources: &mut [BucketSource<'_>],
        files: &mut Files,
    ) -> Result<(), &'static str> {
        let quantiles = &self.settings.quantiles;
        let state = self.state.lock().unwrap();
        let (total, steady) = (state.terminal.clone(), state.window.result.clone());
        drop(state);
        let (total, steady) = total.zip(steady).ok_or("step metrics still active")?;
        let whole = total.sample.time.as_millis() as f64 / 1e3;

        let (mut received, mut missing) = (Vec::new(), Vec::new());
        let mut open = Vec::new();
        // A node without a window has none for any bucket.
        let (mut reached, mut unmeasured) = (steady.stats.is_some(), false);
        for (node, source) in nodes.iter().zip(sources) {
            let (head, lines) = match source {
                BucketSource::Here => {
                    let (head, lines) = self.told().ok_or("the step has no bucket metrics")?;
                    (head, Lines::Here(lines))
                }
                BucketSource::File(source) => (parse::<Head>(&mut **source)?, Lines::File(source)),
                BucketSource::Idle => {
                    received.push(node);
                    reached = false;
                    continue;
                }
                BucketSource::Missing(reason) => {
                    missing.push(format!("{node}:{reason}"));
                    continue;
                }
            };
            if head.step != self.step_id
                || head.op != self.op_type
                || head.members != members.names
                || head.elapsed > total.sample.time
            {
                return Err(INVALID);
            }
            received.push(node);
            reached &= head.window.is_some();
            unmeasured |= head.window.is_some() && !head.measured;
            open.push((head, lines));
        }
        let data = if !missing.is_empty() {
            ["incomplete"; 2]
        } else if unmeasured {
            ["complete", "unmeasured"]
        } else {
            ["complete"; 2]
        };
        let measured = reached && data[1] == "complete";
        let mut told = Counts::default();
        for place in 0..members.places() {
            if received.is_empty() {
                break;
            }
            let (mut all, mut windows) = (Vec::new(), Vec::new());
            let mut late = [Duration::ZERO; 3];
            let (mut start, mut shortest) = (0f64, Duration::MAX);
            for (head, lines) in &mut open {
                let line = lines.next(place, head.measured)?;
                told.add(line.counts).map_err(|_| INVALID)?;
                let took = if head.elapsed.as_millis() > 0 {
                    Duration::from_millis(head.elapsed.as_millis() as u64)
                } else {
                    Duration::from_secs_f64(whole)
                };
                all.push((line.counts, line.timings, took));
                if let Some((window, first)) = line.window.zip(head.window) {
                    let [from, to] = window.late;
                    for (most, time) in late.iter_mut().zip([from, to, window.pass]) {
                        *most = time.max(*most);
                    }
                    start = start.max(first.as_millis() as f64 / 1e3 + from.as_secs_f64());
                    shortest = shortest.min(window.length);
                    windows.push((window.counts, window.timings, window.length));
                }
            }
            let member = members.names.get(place);
            let now = format_spt_iso8601_utc(SystemTime::now());
            let identity = |data: &str| {
                format!(
                    "\"{now}\",{},{},{},{},{},{},{data}",
                    member.map_or("catch-all", |_| "member"),
                    member.map(|_| place.to_string()).unwrap_or_default(),
                    member.map(|name| quoted(name)).unwrap_or_default(),
                    self.op_type.as_str(),
                    nodes.len(),
                    received.len(),
                )
            };
            let cells = Sum::of(all, false)?.cells(whole, quantiles);
            let _ = writeln!(files.total, "{},{}", identity(data[0]), cells.join(","));

            let (mut cells, status) = if measured {
                let sum = Sum::of(windows, true)?;
                let valid = sum.counts.done() > 0
                    && !shortest.is_zero()
                    && shortest >= self.settings.min_duration
                    && steady.turnovers >= Some(self.settings.min_turnovers);
                let status = if valid {
                    SteadyWindowStatus::Valid
                } else {
                    SteadyWindowStatus::Short
                };
                (sum.cells(shortest.as_secs_f64(), quantiles), status)
            } else if data[1] == "complete" {
                (Vec::new(), SteadyWindowStatus::NotReached)
            } else {
                (Vec::new(), SteadyWindowStatus::Incomplete)
            };
            cells.resize(statistics(quantiles), String::new());
            let show = |value: Option<f64>| {
                let value = value.filter(|_| measured);
                value.map(|value| value.to_string()).unwrap_or_default()
            };
            cells.extend([Some(start), steady.turnovers, steady.trend, steady.cv].map(show));
            cells.push(status.as_str().to_owned());
            cells.extend(late.map(|time| show(Some(millis(time)))));
            let _ = writeln!(files.steady, "{},{}", identity(data[1]), cells.join(","));
        }
        // Every operation counts in one bucket.
        if missing.is_empty() && told != total.sample.counts {
            return Err("the buckets do not add up to the totals of the step");
        }
        let names = |names: &[&String]| {
            let names: Vec<_> = names.iter().map(|name| name.as_str()).collect();
            names.join(", ")
        };
        let expected: Vec<_> = nodes.iter().collect();
        for (file, data) in [TOTAL, STEADY].iter().zip(data) {
            let mut missing = missing.clone();
            if *file == STEADY && data == "unmeasured" {
                missing.push("(window):a cut failed".into());
            }
            let text = format!(
                "bucket-metrics file={file} step={} opType={} expected=[{}] received=[{}] missing=[{}] data={data}",
                self.step_id,
                self.op_type.as_str(),
                names(&expected),
                names(&received),
                missing.join(";"),
            );
            files.notes.lines.push((data == "complete", text));
        }
        Ok(())
    }
}

impl Rows<'_> {
    fn by_bucket(&self) -> impl Iterator<Item = (&StepMetrics, &Members)> {
        let members = |metrics: &&StepMetrics| metrics.settings.buckets.clone();
        self.all
            .iter()
            .filter(move |metrics| members(metrics).is_some())
            .map(|metrics| (*metrics, &**metrics.settings.buckets.as_ref().unwrap()))
    }

    /// Whether the files with the metrics of each bucket belong to the results.
    pub fn have_buckets(&self) -> bool {
        self.by_bucket().next().is_some()
    }

    /// Write what this worker has done in each bucket. Its step is over.
    pub fn export_buckets(&self, writer: impl Write) -> io::Result<()> {
        let mut writer = io::BufWriter::new(writer);
        for (metrics, _) in self.by_bucket() {
            let (head, lines) = metrics.told().ok_or(io::ErrorKind::InvalidInput)?;
            serde_json::to_writer(&mut writer, &head)?;
            writer.write_all(b"\n")?;
            for line in lines {
                serde_json::to_writer(&mut writer, &line)?;
                writer.write_all(b"\n")?;
            }
        }
        writer.flush()
    }

    /// Write both files for the step, which ran on all `nodes`. Each of them
    /// has a source. Rows with a step ID in `beside` go to that directory.
    pub fn write_buckets(
        &self,
        step_dir: &Path,
        beside: &[(String, PathBuf)],
        nodes: &[String],
        mut sources: Vec<BucketSource<'_>>,
    ) -> Result<Vec<BucketNotes>, &'static str> {
        let header = header(&self.first().settings.quantiles);
        let mut all: Vec<Files> = Vec::new();
        for (metrics, members) in self.by_bucket() {
            let own = beside.iter().find(|(id, _)| *id == metrics.step_id);
            let dir = own.map_or(step_dir, |(_, dir)| dir);
            let known = all.iter().position(|files| files.notes.dir == dir);
            let at = known.unwrap_or_else(|| {
                all.push(Files {
                    total: format!("{header}\n"),
                    steady: format!("{header},{STEADY_COLUMNS}\n"),
                    notes: BucketNotes {
                        dir: dir.to_owned(),
                        lines: Vec::new(),
                    },
                });
                all.len() - 1
            });
            metrics.bucket_rows(members, nodes, &mut sources, &mut all[at])?;
        }
        // Nobody may have said more than that.
        for source in &mut sources {
            if let BucketSource::File(source) = source
                && !source.fill_buf().map_err(|_| INVALID)?.is_empty()
            {
                return Err(INVALID);
            }
        }
        let written = all.into_iter().map(|files| {
            let dir = &files.notes.dir;
            fs::write(dir.join(TOTAL), files.total)?;
            fs::write(dir.join(STEADY), files.steady)?;
            Ok(files.notes)
        });
        written
            .collect::<io::Result<_>>()
            .map_err(|_| "cannot write a file")
    }
}

#[cfg(test)]
mod tests;
