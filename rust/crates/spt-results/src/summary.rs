//! A run in numbers: what each step came to, and what its reader has to know.
use crate::{
    INDEX, Identity, Index, Integrity, PARAMS, Params,
    evidence::{self, document},
    index::StepFiles,
    params::DataPath,
    rows::{Counts, MIXED, Ranges, Steady, Totals, Window, operation},
    run_name,
    settings::{Limits, Settings},
    sum,
    text::{bytes, plural, seconds},
};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
};
use time::{
    OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339, macros::format_description,
};

const TOTALS: &str = "metrics.total.csv";
const LIFECYCLE: &str = "operation.lifecycle.csv";
const RANGES: &str = "range.read.csv";
/// Without one of them, a step has no whole record.
const REQUIRED: [&str; 4] = ["config.yaml", "errors.log", "messages.log", TOTALS];

/// A window in which the rate has changed that much was no steady state. v5
/// chose the numbers, and no measurement confirms them.
const TREND: f64 = -50.0;
const VARIATION: f64 = 0.5;

#[derive(Debug)]
pub struct Summary {
    pub(crate) name: String,
    /// In UTC.
    pub(crate) at: String,
    pub(crate) params: Params,
    pub(crate) identity: Option<Result<Identity, String>>,
    pub(crate) integrity: Option<Integrity>,
    pub(crate) event_loops: String,
    /// In the order in which they ran.
    pub(crate) steps: Vec<Step>,
    /// Planned steps that are not in the results.
    pub(crate) absent: Vec<String>,
    /// How the run ended, if it did so early, and then the others, sorted and
    /// each only once.
    pub(crate) warnings: Vec<String>,
}

#[derive(Debug)]
pub(crate) struct Step {
    pub id: String,
    pub label: String,
    pub operation: String,
    /// None if they are missing, or if the step writes none.
    pub metrics: Option<Metrics>,
    /// It writes no metrics on purpose.
    pub quiet: bool,
    /// Those of each operation type of a mixed step.
    pub parts: Vec<(String, Metrics)>,
    pub delete: Option<Delete>,
    pub data_path: Option<DataPath>,
    pub ranges: Option<RangeReads>,
    pub nic_paths: Option<String>,
    pub incomplete: Vec<String>,
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Metrics {
    pub succeeded: u64,
    pub failed: u64,
    pub bytes: u64,
    pub seconds: f64,
    pub rate: f64,
    pub bandwidth: f64,
    /// The median in milliseconds, or the mean of an engine without medians.
    pub latency: f64,
    pub ttfb: f64,
    /// Empty if it is not known.
    pub size: String,
    /// The rate and the bandwidth, or why there are none.
    pub steady: Option<Result<(f64, f64), &'static str>>,
}

#[derive(Debug)]
pub(crate) struct Delete {
    pub lines: Vec<(String, String)>,
    /// The median of its requests in milliseconds.
    pub latency: Option<f64>,
}

#[derive(Debug)]
pub(crate) struct RangeReads {
    pub terminal: bool,
    pub total: [u64; crate::rows::RANGE_COUNTS.len()],
    /// None if the metrics do not say how many there should be.
    pub workers: Option<u64>,
    pub rows: Vec<Ranges>,
}

/// The sums over all steps that have metrics.
#[derive(Debug, Default)]
pub(crate) struct Sums {
    pub counted: usize,
    /// Those that write no metrics on purpose.
    pub quiet: Vec<String>,
    pub seconds: f64,
    pub bytes: u64,
    pub failed: u64,
    /// The steps that should have some.
    pub missing: Vec<String>,
}

/// A time in UTC, for a reader.
pub(crate) fn short(time: OffsetDateTime) -> String {
    let format = format_description!("[year]-[month]-[day] [hour]:[minute]:[second]");
    let time = time.to_offset(UtcOffset::UTC).format(format);
    time.unwrap_or_default()
}

pub(crate) fn capital(text: &str) -> String {
    let text = text.to_lowercase();
    let mut chars = text.chars();
    let first = chars.next().into_iter().flat_map(char::to_uppercase);
    first.chain(chars).collect()
}

/// What a step is for, from its ID.
pub(crate) fn label(id: &str) -> String {
    let lower = id.to_lowercase();
    for (end, label) in [
        ("-cleanup-seed", "Cleanup seed"),
        ("-cleanup-put", "Cleanup CREATE"),
        ("-mixed", "Mixed"),
    ] {
        if lower.ends_with(end) {
            return label.into();
        }
    }
    capital(id.rsplit('-').find(|part| !part.is_empty()).unwrap_or(id))
}

fn kind(id: &str, totals: &[Totals]) -> String {
    if id.to_lowercase().ends_with("-mixed") {
        return "MIXED".into();
    }
    match totals {
        [one, more @ ..]
            if !one.operation.is_empty()
                && more.iter().all(|other| other.operation == one.operation) =>
        {
            one.operation.clone()
        }
        _ => operation(id.rsplit('-').next().unwrap_or(id)),
    }
}

/// Bytes of a size such as 64KB, which is a number of KiB. None for a range of
/// sizes.
fn size(text: &str) -> Option<u64> {
    let text = text.trim().to_uppercase();
    let at = text
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(at);
    let power = match unit.trim() {
        "" | "B" => 0,
        "K" | "KB" | "KIB" => 1,
        "M" | "MB" | "MIB" => 2,
        "G" | "GB" | "GIB" => 3,
        "T" | "TB" | "TIB" => 4,
        _ => return None,
    };
    let number: f64 = number.parse().ok()?;
    Some((number * 1024_f64.powi(power)) as u64)
}

impl Metrics {
    /// How many operations have ended.
    pub(crate) fn done(&self) -> u64 {
        self.succeeded.saturating_add(self.failed)
    }

    /// The rows of one operation type, which several loads can have.
    fn sum(rows: &[&Totals], size: Option<u64>) -> Self {
        let sum = |get: fn(&Totals) -> u64| sum(rows.iter().map(|row| get(row)));
        let add = |get: fn(&Totals) -> f64| rows.iter().map(|row| get(row)).sum::<f64>();
        // Quantiles of several rows have no sum, so the busiest one has to do.
        let done = |row: &Totals| row.succeeded.saturating_add(row.failed);
        let busy = rows
            .iter()
            .copied()
            .reduce(|best, row| if done(row) > done(best) { row } else { best });
        Self {
            succeeded: sum(|row| row.succeeded),
            failed: sum(|row| row.failed),
            bytes: sum(|row| row.bytes),
            seconds: rows.iter().map(|row| row.seconds).fold(0.0, f64::max),
            rate: add(|row| row.rate),
            bandwidth: add(|row| row.bandwidth),
            latency: busy.map_or(0.0, |row| row.latency),
            ttfb: busy.map_or(0.0, |row| row.ttfb),
            size: size.map(bytes).unwrap_or_default(),
            steady: None,
        }
    }
}

/// The steady rates of the rows `used` of a step, or why it has none, and how
/// unsteady its windows were.
fn steady(
    totals: &[Totals],
    rows: &[Steady],
    used: impl Fn(usize) -> bool,
) -> (Result<(f64, f64), &'static str>, Option<String>) {
    // The same row of each operation type belongs to the same load.
    let place =
        |operation: &str, before: &[&str]| before.iter().filter(|one| **one == operation).count();
    let kinds: Vec<&str> = totals.iter().map(|row| &*row.operation).collect();
    let pairs = kinds.iter().enumerate().map(|(i, kind)| {
        let mut same = rows.iter().filter(|row| row.operation == *kind);
        Some((i, same.nth(place(kind, &kinds[..i]))?))
    });
    let pairs = pairs
        .collect::<Option<Vec<_>>>()
        .filter(|_| totals.len() == rows.len());
    let Some(pairs) = pairs else {
        return (Err("unreadable"), None);
    };
    let used: Vec<&Steady> = pairs
        .into_iter()
        .filter(|(i, _)| used(*i))
        .map(|(_, row)| row)
        .collect();
    let valid = || used.iter().filter(|row| row.window == Window::Valid);
    let unsteady = || {
        valid().filter(|row| {
            row.trend.is_some_and(|trend| trend <= TREND)
                || row.variation.is_some_and(|cv| cv >= VARIATION)
        })
    };
    let trend = unsteady().filter_map(|row| row.trend).reduce(f64::min);
    let variation = unsteady().filter_map(|row| row.variation).reduce(f64::max);
    let trend = trend.map(|trend| format!("trend {trend:+.1}%"));
    let variation = variation.map(|cv| format!("CV {cv:.2}"));
    let readings: Vec<_> = trend.into_iter().chain(variation).collect();
    let note = (!readings.is_empty()).then(|| format!(
        "a valid steady window's rate didn't hold ({}), so a steady rate may hide a fall such as an outage \
         (uncalibrated cutoffs: trend <= {TREND:.0}%, CV >= {VARIATION:.1})",
        readings.join(", ")
    ));
    let rates = match used.iter().map(|row| row.window).max() {
        Some(Window::Valid) => Ok(valid().fold((0.0, 0.0), |sum, row| {
            (sum.0 + row.rate, sum.1 + row.bandwidth)
        })),
        Some(Window::Short) => Err("short"),
        Some(Window::NotReached) => Err("not reached"),
        Some(Window::Incomplete) => Err("incomplete"),
        None => Err("missing"),
    };
    (rates, note)
}

impl Params {
    pub(crate) fn read(root: &Path) -> Result<Option<Self>, String> {
        match crate::read(&root.join(PARAMS)) {
            Ok(text) => serde_json::from_slice(&text)
                .map(Some)
                .map_err(|e| format!("{PARAMS} is not valid ({e})")),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("cannot read {PARAMS} ({e})")),
        }
    }

    /// Whether its index has to say what it has proved.
    pub(crate) fn verifies(&self) -> bool {
        self.workload_type.trim().ends_with("-verify")
    }

    pub(crate) fn is(&self, workload: &str) -> bool {
        self.workload_type.trim().eq_ignore_ascii_case(workload)
    }

    /// The objects of a run have this size, if it is one.
    fn size(&self) -> Option<u64> {
        size(&self.scenario_params.object_size).filter(|size| *size > 0)
    }

    /// The size as a report shows it. A range is as the user gave it.
    pub(crate) fn object_size(&self) -> String {
        let given = self.scenario_params.object_size.trim();
        match size(given) {
            Some(size) => bytes(size),
            None => given.to_owned(),
        }
    }

    /// What the user gave for an operation of a mixed workload, in percent.
    pub(crate) fn share(&self, operation: &str) -> Option<u32> {
        let all = &self.scenario_params;
        let shares = [
            all.get_distrib,
            all.stat_distrib,
            all.put_distrib,
            all.delete_distrib,
        ];
        let known = self.is("mixed") && shares.iter().any(|share| *share > 0);
        let at = MIXED.iter().position(|name| *name == operation)?;
        known.then(|| shares[at])
    }
}

/// A step while it is read.
struct Reading<'a> {
    root: &'a Path,
    files: &'a StepFiles,
    params: &'a Params,
    integrity: Option<&'a Integrity>,
    /// The seconds that the clean-up after a delete has taken.
    cleanup: Option<f64>,
    /// The label, or one with the ID if that of several steps is the same.
    name: String,
    warnings: &'a mut Vec<String>,
}

impl Reading<'_> {
    fn warn(&mut self, text: impl AsRef<str>) {
        self.warnings
            .push(format!("{}: {}", self.name, text.as_ref()));
    }

    fn table<T>(
        &self,
        name: &str,
        read: impl Fn(&Path) -> Result<T, String>,
    ) -> Option<Result<T, String>> {
        self.files.find(self.root, name).map(|path| read(&path))
    }

    /// The metrics of a step, and of each operation type of a mixed one.
    fn metrics(
        &mut self,
        operation: &mut String,
        totals: &[Totals],
        ranged: bool,
    ) -> (Metrics, Vec<(String, Metrics)>) {
        let size = self.params.size();
        let mut kinds: Vec<&str> = Vec::new();
        for row in totals {
            if !row.operation.is_empty() && !kinds.contains(&&*row.operation) {
                kinds.push(&row.operation);
            }
        }
        let mut parts = Vec::new();
        let (mut all, used): (_, BTreeSet<usize>) = if kinds.len() > 1 {
            *operation = "MIXED".into();
            let place = |kind: &str| {
                MIXED
                    .iter()
                    .position(|name| *name == kind)
                    .unwrap_or(MIXED.len())
            };
            kinds.sort_by_key(|kind| (place(kind), *kind));
            for kind in kinds {
                let rows: Vec<_> = totals.iter().filter(|row| row.operation == kind).collect();
                parts.push((kind.to_owned(), Metrics::sum(&rows, size)));
            }
            let rows: Vec<_> = totals
                .iter()
                .filter(|row| !row.operation.is_empty())
                .collect();
            let used = totals
                .iter()
                .enumerate()
                .filter(|(_, row)| !row.operation.is_empty());
            (Metrics::sum(&rows, size), used.map(|(i, _)| i).collect())
        } else {
            // Several loads can do the same.
            let rows: Vec<_> = totals.iter().collect();
            let mut one = Metrics::sum(&rows, size);
            if let [row] = totals
                && one.latency <= 0.0
            {
                one.latency = row.mean_latency;
            }
            // Parts of objects have a size of their own.
            if size.is_none() && kinds == ["READ"] && !ranged && one.succeeded > 0 && one.bytes > 0
            {
                let mean = (one.bytes as f64 / one.succeeded as f64).round();
                one.size = format!("{} avg", bytes(mean as u64));
            }
            (one, (0..totals.len()).collect())
        };
        let (rates, note) = match self.table("metrics.steady.total.csv", Steady::read) {
            None => (Err("missing"), None),
            Some(Err(_)) => (Err("unreadable"), None),
            Some(Ok(rows)) => steady(totals, &rows, |i| used.contains(&i)),
        };
        all.steady = Some(rates);
        if let Some(note) = note {
            self.warn(note);
        }
        if operation == "LIST" {
            // The names of objects are not what a listing moves.
            (all.bytes, all.bandwidth) = (0, 0.0);
            if let Some(selection) = self.integrity.filter(|one| one.selection_counts_valid) {
                all.succeeded = selection.selection_count;
                all.rate = if all.seconds > 0.0 {
                    all.succeeded as f64 / all.seconds
                } else {
                    0.0
                };
            }
        }
        (all, parts)
    }

    fn ranges(&mut self, expected: bool, nodes: u64) -> Option<RangeReads> {
        let id = &self.files.step_id;
        let rows = match self.table(RANGES, |path| Ranges::read(path, id)) {
            None if expected => {
                self.warn(format!("it reads parts of objects, but has no {RANGES}"));
                return None;
            }
            None => return None,
            Some(Err(reason)) => {
                self.warn(format!("{RANGES} cannot be used: {reason}"));
                return None;
            }
            Some(Ok(rows)) => rows,
        };
        let run = self.params.scenario_params.run_id;
        if run > 0 && rows.iter().any(|row| i64::try_from(row.run) != Ok(run)) {
            self.warn(format!("{RANGES} belongs to another run"));
            return None;
        }
        let workers = rows
            .iter()
            .map(|row| &row.worker)
            .collect::<BTreeSet<_>>()
            .len() as u64;
        if nodes > 0 && workers != nodes {
            self.warn(format!(
                "{RANGES} has {workers} {}, but the metrics have {nodes}",
                plural(workers, "worker", "workers")
            ));
        }
        let mut total = [0u64; crate::rows::RANGE_COUNTS.len()];
        for row in &rows {
            for (sum, count) in total.iter_mut().zip(row.counts) {
                *sum = sum.saturating_add(count);
            }
        }
        Some(RangeReads {
            terminal: rows.iter().all(|row| row.terminal),
            total,
            workers: (workers == nodes).then_some(nodes),
            rows,
        })
    }

    /// A seed has no metrics, so nothing else tells how many objects the
    /// steps after it had to work with.
    fn seed(&mut self, limits: &Limits, counts: &[Counts], custody: Option<&Value>, more: bool) {
        let bounded = limits.count > 0 && limits.seconds <= 0.0 && !limits.sized;
        // v5 counts each request of an upload.
        let requests = custody.is_none()
            && (limits.multipart || counts.iter().any(|row| row.selected > limits.count));
        let all = Counts::sum(counts);
        if limits.operation != "create" || !bounded || requests || all.accepted >= all.selected {
            return;
        }
        let mut text = format!(
            "wrote {} of {} {} ({} failed, {} not attempted)",
            all.accepted,
            all.selected,
            plural(all.selected, "object", "objects"),
            all.failed,
            all.unattempted
        );
        if custody.is_some_and(evidence::failure_stops) {
            text += &format!(
                " and stopped at its failure limit ({})",
                limits.failure(all.failed)
            );
        }
        if more && all.accepted > 0 {
            text += "; later phases used only the objects written";
        }
        self.warn(format!("{text} ({LIFECYCLE})"));
    }

    fn step(&mut self, more: bool) -> Step {
        let (root, files) = (self.root, self.files);
        let id = files.step_id.clone();
        let settings = files
            .find(root, "config.yaml")
            .map(|path| Settings::read(&path))
            .unwrap_or_default();
        let custody = document(root, files, "custody.json");
        let custody = custody.as_ref();

        let mut incomplete: Vec<_> = files
            .absent()
            .filter(|name| REQUIRED.contains(name))
            .collect();
        let (totals, reason) = match self.table(TOTALS, Totals::read) {
            Some(Ok(rows)) => (rows, String::new()),
            Some(Err(reason)) => (Vec::new(), format!("{TOTALS}: {reason}")),
            None => {
                incomplete.push(TOTALS);
                (Vec::new(), format!("no {TOTALS}"))
            }
        };
        incomplete.retain(|name| !settings.quiet || *name != TOTALS);
        incomplete.sort_unstable();
        incomplete.dedup();

        let mut operation = kind(&id, &totals);
        let nodes = totals.iter().map(|row| row.nodes).max().unwrap_or(0);
        let ranges = self.ranges(settings.ranged, nodes);
        let (metrics, parts) = if totals.is_empty() {
            if !settings.quiet {
                self.warnings
                    .push(format!("{} metrics unavailable ({reason})", self.name));
            }
            (None, Vec::new())
        } else {
            let ranged = settings.ranged || ranges.is_some();
            let (metrics, parts) = self.metrics(&mut operation, &totals, ranged);
            (Some(metrics), parts)
        };
        let failed = metrics.as_ref().map_or(0, |metrics| metrics.failed);
        if failed > 0 {
            self.warn(format!(
                "{failed} {} failed",
                plural(failed, "request", "requests")
            ));
        }

        let counts = self
            .table(LIFECYCLE, Counts::read)
            .and_then(Result::ok)
            .unwrap_or_default();
        let detail = self.params.delete_metrics.get(&id);
        let open = Counts::sum(&counts).unresolved;
        if open > 0 && detail.is_none() && ranges.is_none() {
            self.warn(format!(
                "{open} {} unresolved at the stop, in neither Success nor Failed; Data Moved can include their bytes ({LIFECYCLE})",
                plural(open, "operation", "operations")
            ));
        }
        if settings.quiet
            && let Some(limits) = &settings.limits
        {
            self.seed(limits, &counts, custody, more);
        }
        // A delete has a failure budget of its own, and says what became of it.
        if let Some(metrics) = &metrics
            && operation != "DELETE"
            && custody.is_some_and(evidence::failure_stops)
        {
            let requests = plural(failed, "request", "requests");
            let text = format!("stopped at its failure limit after {failed} failed {requests}");
            self.warn(match &settings.limits {
                Some(limits) => format!(
                    "{text} ({}){}",
                    limits.failure(failed),
                    limits.progress(metrics)
                ),
                None => text,
            });
        }

        let latency = detail.map(|detail| &detail["timing"]["latency"]);
        let latency = latency.filter(|stat| stat["count"].as_u64() > Some(0));
        let record = |name: &str| document(root, files, name);
        Step {
            label: self.name.clone(),
            quiet: settings.quiet && metrics.is_none(),
            data_path: self
                .params
                .driver_stats
                .get(&id)
                .and_then(|stats| stats.data_path()),
            nic_paths: evidence::nic_paths(files, nodes),
            delete: detail.map(|detail| Delete {
                lines: evidence::delete(
                    detail,
                    self.cleanup,
                    record("delete.complete.json").as_ref(),
                    record("verify-input.complete.json").as_ref(),
                ),
                latency: latency
                    .and_then(|stat| stat["p50_us"].as_f64())
                    .map(|us| us / 1000.0),
            }),
            incomplete: incomplete.into_iter().map(str::to_owned).collect(),
            id,
            operation,
            metrics,
            parts,
            ranges,
        }
    }
}

impl Limits {
    /// Which of the two limits for failures it was.
    fn failure(&self, failed: u64) -> String {
        if self.rate && !(1..=failed).contains(&self.failures) {
            "load.op.limit.fail.rate".into()
        } else {
            format!("load.op.limit.fail.count {}", self.failures)
        }
    }

    /// How far a step got.
    fn progress(&self, metrics: &Metrics) -> String {
        let done = metrics.done();
        if self.seconds > 0.0 {
            format!(
                ", {} into its {} time limit",
                seconds(metrics.seconds),
                seconds(self.seconds)
            )
        } else if self.count > 0 {
            format!(", after {done} of its {} requests", self.count)
        } else {
            String::new()
        }
    }
}

impl Summary {
    /// Read what a run has left in its results directory.
    pub fn load(root: &Path) -> Result<Self, String> {
        let params = Params::read(root)?;
        let (index, note) = Index::of(root, params.as_ref())?;
        if params.is_none() && index.steps.is_empty() {
            return Err(format!("{} has no results of a run", root.display()));
        }
        let params = params.unwrap_or_default();
        let labels: Vec<_> = index
            .steps
            .iter()
            .map(|step| label(&step.step_id))
            .collect();
        let cleanup = || {
            let ends = |step: &&StepFiles| step.step_id.to_lowercase().ends_with("-cleanup");
            let rows = Totals::read(&index.steps.iter().find(ends)?.find(root, TOTALS)?).ok()?;
            rows.first().map(|row| row.seconds)
        };
        let cleanup = (params.is("delete") && params.scenario_params.cleanup)
            .then(cleanup)
            .flatten();
        let mut warnings = Vec::from_iter(note);
        let mut steps = Vec::new();
        for (i, files) in index.steps.iter().enumerate() {
            let label = &labels[i];
            let several = labels.iter().filter(|other| *other == label).count() > 1;
            let name = if several {
                format!("{label} ({})", files.step_id)
            } else {
                label.clone()
            };
            let (params, integrity) = (&params, index.integrity.as_ref());
            let warnings = &mut warnings;
            let mut reading = Reading {
                root,
                files,
                params,
                integrity,
                cleanup,
                name,
                warnings,
            };
            steps.push(reading.step(i + 1 < index.steps.len()));
        }
        for step in steps.iter().filter(|step| {
            step.data_path
                .as_ref()
                .is_some_and(|path| path.over_rdma == 0)
        }) {
            warnings.push(format!(
                "{}: the S3-RDMA driver ran and no payload moved over RDMA",
                step.label
            ));
        }
        let missing = params.driver_stats_error.trim();
        // v5 has a reason for other drivers too. Here, only a driver of a script
        // can be unknown.
        let driver = &params.scenario_params.s3_driver;
        let rdma = driver.eq_ignore_ascii_case("rdma") || index.run_id != 0 && driver.is_empty();
        if !missing.is_empty() && rdma {
            warnings.push(format!(
                "S3-RDMA driver statistics are not available: {missing}"
            ));
        }
        warnings.sort();
        warnings.dedup();
        let proof = match &index.integrity {
            Some(integrity) => integrity.trouble(),
            None => (params.verifies()).then(|| format!("it has left no {INDEX} with its result")),
        };
        let proof = proof.map(|text| format!("The verification failed: {text}"));
        let trouble = params.lifecycle.workload.trouble();
        warnings.splice(..0, trouble.into_iter().chain(proof));
        let there = |id: &String| steps.iter().any(|step| step.id == *id);
        let mut absent: Vec<_> = params
            .expected_step_ids
            .iter()
            .filter(|id| !there(id))
            .cloned()
            .collect();
        absent.sort();
        let time = [&params.generated_at, &index.generated_at];
        let time = time
            .iter()
            .find_map(|text| OffsetDateTime::parse(text, &Rfc3339).ok());
        // The directory can have another name since the run.
        let name = Path::new(&params.results_root).file_name();
        Ok(Self {
            name: name.map_or_else(
                || run_name(root),
                |name| name.to_string_lossy().into_owned(),
            ),
            at: time.map(short).unwrap_or_default(),
            identity: Identity::read(root, &index, &params),
            event_loops: evidence::event_loops(root, &index.steps),
            integrity: index.integrity,
            params,
            steps,
            absent,
            warnings,
        })
    }

    pub(crate) fn sums(&self) -> Sums {
        let mut sums = Sums::default();
        for step in &self.steps {
            match &step.metrics {
                Some(one) => {
                    sums.counted += 1;
                    sums.seconds += one.seconds;
                    sums.bytes = sum([sums.bytes, one.bytes]);
                    sums.failed = sum([sums.failed, one.failed]);
                }
                None if step.quiet => sums.quiet.push(step.label.clone()),
                None => sums.missing.push(step.label.clone()),
            }
        }
        sums
    }
}

/// What of a phase has only failed, although its step may have ended well: the
/// phase, or some of its operations READ, STAT, … with their successes and
/// failures. Each load with an ID of its own is a phase, as in v5.
pub fn failures(step: &str, counts: &BTreeMap<String, (u64, u64)>) -> Vec<String> {
    let several = counts.len() > 1;
    let phase = label(step);
    let counts = counts.iter();
    let nothing = counts.filter(|(_, (succeeded, failed))| *succeeded == 0 && *failed > 0);
    let texts = nothing.filter_map(|(operation, (_, failed))| {
        let what = match &**operation {
            operation if several => format!("every {operation} request"),
            // The clean-up of a run may fail, and a delete workload judges itself.
            "DELETE" => return None,
            "LIST" => {
                let requests = plural(*failed, "request", "requests");
                return Some(format!(
                    "phase {phase} found no objects and {failed} {requests} failed"
                ));
            }
            _ => "every request".into(),
        };
        Some(format!(
            "{what} of phase {phase} failed ({failed} failed, 0 succeeded)"
        ))
    });
    texts.collect()
}
