//! `write-verify` and `read-verify` as whole runs. Stage the user's manifest
//! before the steps. After them, reconcile what they left into one set of
//! files and an index, and judge whether the run proved its objects.
use super::{Outcome, cancellation, failure};
use serde::Serialize;
use spt_cli::{
    Run,
    verification::{INPUT, STAGER, Source, VERIFIED, Verification, WRITTEN},
};
use spt_core::OpType;
use spt_integrity::{
    Completion, Counts, Error, Manifest, Producer, Proven, Sealed,
    publish::Staged,
    sort, subtract,
    tables::{
        FAILURES, PERFORMANCE, PERFORMANCE_HEADER, Phase, Work, rate, read_failures,
        read_performance, write_header,
    },
    validate, write_record,
};
use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::{Duration, SystemTime},
};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tokio::runtime::Runtime;

/// Stored objects are damaged. Every other failure has the code 1.
const CORRUPT: u8 = 20;
const REMAINING: &str = "verify-remaining.csv";
const INDEX: &str = "index.json";

/// The files of a run, in the order of the index.
fn files() -> impl Iterator<Item = String> {
    [
        (WRITTEN, true),
        (INPUT, true),
        (VERIFIED, true),
        (REMAINING, false),
        (FAILURES, false),
        (PERFORMANCE, false),
    ]
    .into_iter()
    .flat_map(|(name, committed)| {
        let record = committed.then(|| Completion::path(Path::new(name)));
        [
            Some(name.to_owned()),
            record.map(|path| path.to_string_lossy().into_owned()),
        ]
    })
    .flatten()
}

/// Refuse a directory with the evidence of another run, before any request.
/// Copy a supplied manifest in canonical form beside the other results.
pub fn stage(run: &Run, id: i64, cancel: &AtomicBool) -> Outcome {
    let Some(spec) = &run.verification else {
        return Ok(());
    };
    let names = files().chain([INDEX.to_owned()]);
    fresh(&names.map(|name| run.output.join(name)).collect::<Vec<_>>())?;
    let Source::Supplied(path) = &spec.source else {
        return Ok(());
    };
    canonical(path, &run.output, id, cancel)
        .map_err(|e| failure(format!("cannot use the manifest of --items-file: {e}")))
}

/// Refuse to replace a file of another run.
pub fn fresh(files: &[PathBuf]) -> Outcome {
    let found = files.iter().find(|path| path.symlink_metadata().is_ok());
    found.map_or(Ok(()), |path| {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        Err(failure(format!(
            "the results directory already has the {name} of another run, use a fresh one"
        )))
    })
}

fn canonical(source: &Path, root: &Path, id: i64, cancel: &AtomicBool) -> Result<(), Error> {
    // Opening or reading a pipe must not wait for its writer forever.
    let source = spt_data::open_inventory(source).map_err(|e| Error::Io("open it", e))?;
    let source = Until::new(source, cancel);
    fs::create_dir_all(root).map_err(|e| Error::Io("create the results directory", e))?;
    let mut rows = Manifest::lenient(source)?;
    let mut staged = Staged::new(root)?;
    // The header is the first record.
    let mut number = 1;
    let next = || {
        number += 1;
        let record = rows.read();
        if rows.has_saved_row() {
            return Err(Error::Invalid(format!(
                "record {number} is a row of a saved items.csv, which has no digests to verify. \
                 Use written.csv or verified.csv of a verification"
            )));
        }
        record
    };
    let (sealed, source, unique) = sort(next, root, Sealed::new(staged.file()), cancel)?;
    let evidence = sealed.evidence(unique)?;
    let input = root.join(INPUT);
    staged.create(&input)?;
    let counts = Counts {
        source,
        ..Counts::all(unique)
    };
    let kind = Producer::CliStager;
    Completion::new(&input, &evidence, id, kind, STAGER, counts)?.publish(&input)
}

/// Reconcile a run whose steps have ended, and add what it proved to its
/// result. The returned text is for the user. A new signal ends the work, so
/// that a cancelled run still gets its evidence.
pub fn conclude(rt: &Runtime, run: &Run, id: i64, result: Outcome) -> (Outcome, Option<String>) {
    let Some(spec) = &run.verification else {
        return (result, None);
    };
    let steps = run.output.join("log");
    let began = |step: &spt_cli::Step| step.id().is_some_and(|id| steps.join(id).is_dir());
    let evidence = run.output.join(INPUT).is_file() || run.steps.iter().any(began);
    // A run that ended well has some, or it was lost.
    if result.is_err() && !evidence && spt_bin::damaged() == 0 {
        return (result, None);
    }
    let cancel = cancellation(rt, 0);
    let mut end = Conclusion {
        root: &run.output,
        steps,
        spec,
        id,
        cancel: &cancel,
        summary: Summary {
            verification_deferred: spec.reader.is_none(),
            ..Summary::default()
        },
        rows: 0,
        samples: Vec::new(),
    };
    let mut reconciled = end.reconcile();
    // What was found counts, whatever became of the evidence. It may be lost,
    // for example on a full disk.
    let found = spt_bin::damaged();
    let named = std::mem::replace(&mut end.summary.corrupt_count, found);
    if end.rows != found {
        end.samples.clear();
    }
    if named != found && reconciled.is_ok() {
        reconciled = Err(format!(
            "the evidence has {named} corrupt object(s), but {found} were found"
        ));
    }
    end.summary.complete = reconciled == Ok(true);
    end.summary.finalization_error = reconciled.err();
    if let Err(e) = end.index() {
        end.summary.complete = false;
        end.summary
            .finalization_error
            .get_or_insert(format!("write {INDEX}: {e}"));
    }
    (end.verdict(result), Some(end.report()))
}

/// The `integrity` object of the index. Names and order are those of v5.
#[derive(Default, Serialize)]
struct Summary {
    complete: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    finalization_error: Option<String>,
    selection_counts_valid: bool,
    selection_source_count: u64,
    selection_unique_count: u64,
    selection_count: u64,
    excluded_delete_marker_count: u64,
    verification_attempted_count: u64,
    verification_deferred: bool,
    verified_count: u64,
    corrupt_count: u64,
    remaining_count: u64,
    empty_selection: bool,
    empty_allowed: bool,
    digest_performance: Digests,
}

#[derive(Default, Serialize)]
struct Digests {
    objects: u64,
    bytes: u64,
    hash_worker_seconds: f64,
    mean_worker_hash_mib_per_second: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    initial_write_delay_seconds_max_node: Option<f64>,
    additional_payload_passes: u64,
    phases: Vec<PhaseDigests>,
}

#[derive(Serialize)]
struct PhaseDigests {
    phase: &'static str,
    objects: u64,
    bytes: u64,
    hash_worker_seconds: f64,
    mean_worker_hash_mib_per_second: f64,
    additional_payload_passes: u64,
}

impl Digests {
    /// Add all nodes of one phase.
    fn add(&mut self, phase: Phase, nodes: &[Work]) {
        let objects = nodes.iter().map(|work| work.objects).sum();
        let bytes = nodes.iter().map(|work| work.bytes).sum();
        let seconds = nodes.iter().map(|work| work.seconds).sum::<f64>();
        let passes = nodes.iter().map(|work| work.passes).sum();
        let delays = nodes.iter().filter_map(|work| work.first_request);
        self.initial_write_delay_seconds_max_node = delays
            .chain(self.initial_write_delay_seconds_max_node)
            .reduce(f64::max);
        self.objects += objects;
        self.bytes += bytes;
        self.hash_worker_seconds += seconds;
        self.mean_worker_hash_mib_per_second =
            rate(self.bytes, self.hash_worker_seconds).unwrap_or(0.0);
        self.additional_payload_passes += passes;
        if objects > 0 {
            self.phases.push(PhaseDigests {
                phase: phase.as_str(),
                objects,
                bytes,
                hash_worker_seconds: seconds,
                mean_worker_hash_mib_per_second: rate(bytes, seconds).unwrap_or(0.0),
                additional_payload_passes: passes,
            });
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Index<'a> {
    output_dir: String,
    generated_at: String,
    run_files: Vec<RunFile>,
    #[serde(rename = "integrity")]
    summary: &'a Summary,
}

#[derive(Serialize)]
struct RunFile {
    name: String,
    size: u64,
    status: &'static str,
    modified: String,
    content_type: &'static str,
}

fn stamp(time: SystemTime) -> String {
    let time = OffsetDateTime::from(time).truncate_to_second();
    time.format(&Rfc3339).unwrap_or_default()
}

#[derive(Default)]
pub struct Totals {
    pub succeeded: u64,
    pub failed: u64,
    corrupt: u64,
}

/// Ends the scan of a large file, or the wait for a pipe, once the user gives
/// up.
pub struct Until<'a, R>(R, &'a AtomicBool);

impl<'a, R> Until<'a, R> {
    pub fn new(source: R, cancel: &'a AtomicBool) -> Self {
        Self(source, cancel)
    }
}

impl<R: Read> Read for Until<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if self.1.load(Relaxed) {
                return Err(io::Error::other("cancelled"));
            }
            match self.0.read(buf) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                result => return result,
            }
        }
    }
}

/// Open a file that this run has written. Anything else in its place may
/// have no end.
pub fn open<'a>(path: &Path, cancel: &'a AtomicBool) -> Result<Until<'a, File>, Error> {
    spt_data::open_inventory(path)
        .and_then(|file| match file.metadata()?.is_file() {
            true => Ok(Until(file, cancel)),
            false => Err(io::Error::other("it is not a regular file")),
        })
        .map_err(|e| Error::Io("open it", e))
}

/// The sums of all rows of `op` in the metrics of a step.
pub fn totals(step: &Path, op: OpType, cancel: &AtomicBool) -> Result<Totals, String> {
    const NAME: &str = "metrics.total.csv";
    let op = op.as_str();
    let id = step.file_name().unwrap_or_default().to_string_lossy();
    let fail = |reason: &str| format!("{NAME} of step {id} {reason}");
    let file = open(&step.join(NAME), cancel);
    let mut file = csv::Reader::from_reader(file.map_err(|_| fail("cannot be read"))?);
    let header = file.headers().map_err(|_| fail("has no header"))?.clone();
    let column = |name: &str| {
        header
            .iter()
            .position(|column| column == name)
            .ok_or_else(|| fail(&format!("has no column {name}")))
    };
    let kind = column("OpType")?;
    let columns = [
        column("CountSucc")?,
        column("CountFail")?,
        column("CountCorrupt")?,
    ];
    let mut found = None;
    for row in file.records() {
        let row = row.map_err(|_| fail("has an invalid row"))?;
        if !row[kind].eq_ignore_ascii_case(op) {
            continue;
        }
        let [succeeded, failed, corrupt] = columns.map(|i| row[i].parse::<u64>().ok());
        let (Some(succeeded), Some(failed), Some(corrupt)) = (succeeded, failed, corrupt) else {
            return Err(fail("has an invalid count"));
        };
        let sum = found.get_or_insert_with(Totals::default);
        sum.succeeded += succeeded;
        sum.failed += failed;
        sum.corrupt += corrupt;
    }
    found
        .filter(|sum| sum.corrupt <= sum.failed)
        .ok_or_else(|| fail(&format!("has no valid {op} row")))
}

struct Conclusion<'a> {
    root: &'a Path,
    steps: PathBuf,
    spec: &'a Verification,
    id: i64,
    cancel: &'a AtomicBool,
    summary: Summary,
    /// The failed objects that the evidence names, and some of them for the
    /// console.
    rows: u64,
    samples: Vec<String>,
}

impl Conclusion<'_> {
    fn step(&self, id: &str) -> PathBuf {
        self.steps.join(id)
    }

    fn open(&self, path: &Path) -> Result<Until<'_, File>, Error> {
        open(path, self.cancel)
    }

    fn totals(&self, step: &str, op: OpType) -> Result<Totals, String> {
        totals(&self.step(step), op, self.cancel)
    }

    /// Fill in the summary as far as the evidence goes, and publish the
    /// files of the run. `false` means that the run ended before its READ.
    fn reconcile(&mut self) -> Result<bool, String> {
        let spec = self.spec;
        let reader = spec.reader.as_deref();
        let reading = reader.filter(|id| self.step(id).is_dir());
        let mut read = Totals::default();
        if let Some(id) = reading {
            // Damaged objects matter even if the rest does not add up. A step
            // that lost a worker has no totals, but keeps what the others found.
            let failures = self.failures(id);
            self.summary.corrupt_count = *failures.as_ref().unwrap_or(&0);
            read = self.totals(id, OpType::Read)?;
            self.summary.verification_attempted_count = read.succeeded + read.failed;
            self.summary.corrupt_count = read.corrupt;
            let (rows, corrupt) = (failures?, read.corrupt);
            if rows != corrupt {
                return Err(format!(
                    "{FAILURES} has {rows} rows, but CountCorrupt is {corrupt}"
                ));
            }
        }

        let (selected, input) = self.selected(reading.is_some())?;
        let summary = &mut self.summary;
        summary.selection_counts_valid = true;
        summary.selection_source_count = selected.source;
        summary.selection_unique_count = selected.unique;
        summary.selection_count = selected.selected;
        summary.excluded_delete_marker_count = selected.delete_markers;
        summary.empty_selection = selected.selected == 0;
        summary.empty_allowed = summary.empty_selection && spec.allow_empty;

        let mut hashed = Vec::new();
        if let Source::Written(id) = &spec.source {
            hashed.push((id.as_str(), Phase::WritePrehash));
        }
        let Some(id) = reading else {
            if reader.is_none() {
                self.performance(&hashed)?;
            }
            return Ok(reader.is_none());
        };
        let (verified, done) = self.promote(id, VERIFIED)?;
        if verified != Counts::all(read.succeeded) {
            return Err(format!(
                "{VERIFIED} has {} objects, but {} READ operations succeeded",
                verified.selected, read.succeeded
            ));
        }
        self.summary.verified_count = verified.selected;
        let remaining = self
            .remaining(&input, &done)
            .map_err(|e| format!("derive {REMAINING}: {e}"))?;
        self.summary.remaining_count = remaining;
        let attempted = self.summary.verification_attempted_count;
        let (selected, verified) = (selected.selected, verified.selected);
        if attempted != selected || verified + remaining != selected {
            return Err(format!(
                "verification operation counts do not reconcile: selected={selected} attempted={attempted} verified={verified} remaining={remaining}"
            ));
        }
        hashed.push((id, Phase::ReadVerify));
        self.performance(&hashed)?;
        Ok(true)
    }

    /// The objects to verify, and the manifest that names them.
    fn selected(&self, reading: bool) -> Result<(Counts, Proven), String> {
        match &self.spec.source {
            Source::Supplied(_) => {
                let input = self.root.join(INPUT);
                Completion::claim(&input, self.id, Producer::CliStager, STAGER)
                    .and_then(|record| {
                        let mut rows = self.open(&input)?;
                        let evidence = validate(&mut rows)?;
                        record.matches(&evidence)?;
                        Ok((record.counts(), Proven::new(rows.0, evidence)))
                    })
                    .map_err(|e| format!("check {INPUT}: {e}"))
            }
            Source::Listed(id) => {
                if reading {
                    let failed = self.totals(id, OpType::List)?.failed;
                    if failed > 0 {
                        return Err(format!(
                            "LIST discovery recorded {failed} failed operation(s), refusing a partial selection"
                        ));
                    }
                }
                self.promote(id, INPUT)
            }
            Source::Written(id) => {
                let (written, rows) = self.promote(id, WRITTEN)?;
                let created = self.totals(id, OpType::Create)?.succeeded;
                if written != Counts::all(created) {
                    return Err(format!(
                        "{WRITTEN} has {} objects, but {created} CREATE operations succeeded",
                        written.selected
                    ));
                }
                Ok((written, rows))
            }
        }
    }

    /// A copy of `path` that is ready to be published in the root.
    fn copy(&self, path: &Path) -> Result<Staged, Error> {
        let mut staged = Staged::new(self.root)?;
        io::copy(&mut self.open(path)?, staged.file()).map_err(|e| Error::Io("copy it", e))?;
        Ok(staged)
    }

    /// Publish a manifest that `step` has committed as one of the run, and
    /// return what was checked. Its name may soon stand for another file.
    fn promote(&self, step: &str, name: &str) -> Result<(Counts, Proven), String> {
        let source = self.step(step).join(name);
        let destination = self.root.join(name);
        if !Completion::path(&source).is_file() {
            return Err(format!("step {step} did not commit {name}"));
        }
        let promote = || {
            let record = Completion::claim(&source, self.id, Producer::EngineStep, step)?;
            let mut staged = self.copy(&source)?;
            // Check the copy, so that nothing can change in between.
            let file = staged.file();
            file.rewind().map_err(|e| Error::Io("read the copy", e))?;
            let evidence = validate(Until(&mut *file, self.cancel))?;
            record.matches(&evidence)?;
            let rows = file
                .try_clone()
                .map_err(|e| Error::Io("keep the copy", e))?;
            staged.create_or_match(&destination)?;
            // Not the file, which could have changed since it was read.
            record.publish_or_match(&destination)?;
            Ok((record.counts(), Proven::new(rows, evidence)))
        };
        promote().map_err(|e: Error| format!("promote {name} from step {step}: {e}"))
    }

    /// Publish and count the failed objects, and keep the first ones for the
    /// console.
    fn failures(&mut self, step: &str) -> Result<u64, String> {
        let limit = self.spec.console_failures;
        let mut samples = Vec::new();
        let mut promote = || {
            self.copy(&self.step(step).join(FAILURES))?
                .create_or_match(&self.root.join(FAILURES))?;
            read_failures(self.open(&self.root.join(FAILURES))?, |row| {
                if samples.len() < limit {
                    samples.push(format!(
                        "key={:?} version={:?} returned_version={:?} reason={} expected_digest={} \
                         actual_digest={} expected_size={} actual_size={} request_id={:?}",
                        row[4], row[5], row[6], row[8], row[10], row[11], row[12], row[13], row[7]
                    ));
                }
                Ok(())
            })
        };
        let rows =
            promote().map_err(|e: Error| format!("promote {FAILURES} from step {step}: {e}"))?;
        (self.rows, self.samples) = (rows, samples);
        Ok(rows)
    }

    /// Publish the selected objects that are not verified, for another run.
    fn remaining(&self, input: &Proven, verified: &Proven) -> Result<u64, Error> {
        let mut staged = Staged::new(self.root)?;
        let (_, rows) = subtract(input, verified, staged.file(), self.cancel)?;
        staged.create_or_match(&self.root.join(REMAINING))?;
        Ok(rows)
    }

    /// Combine the hashing of the steps.
    fn performance(&mut self, steps: &[(&str, Phase)]) -> Result<(), String> {
        let combine = || {
            let io = |e| Error::Io("write it", e);
            let mut total = Digests::default();
            let mut table = Vec::new();
            write_header(&mut table, &PERFORMANCE_HEADER).map_err(io)?;
            for &(step, phase) in steps {
                let mut nodes = Vec::new();
                let source = self.open(&self.step(step).join(PERFORMANCE))?;
                read_performance(source, step, phase, |row, work| {
                    write_record(&mut table, row.iter().copied());
                    nodes.push(work);
                    Ok(())
                })?;
                total.add(phase, &nodes);
            }
            let mut staged = Staged::new(self.root)?;
            staged.file().write_all(&table).map_err(io)?;
            staged.create_or_match(&self.root.join(PERFORMANCE))?;
            Ok(total)
        };
        self.summary.digest_performance =
            combine().map_err(|e: Error| format!("combine {PERFORMANCE}: {e}"))?;
        Ok(())
    }

    fn index(&self) -> Result<(), Error> {
        let mut run_files = Vec::new();
        for name in files() {
            let Ok(data) = self.root.join(&name).metadata() else {
                continue;
            };
            run_files.push(RunFile {
                size: data.len(),
                status: "ok",
                modified: data.modified().map(stamp).unwrap_or_default(),
                content_type: if name.ends_with(".csv") {
                    "text/csv"
                } else {
                    "application/json"
                },
                name,
            });
        }
        let index = Index {
            output_dir: self.root.to_string_lossy().into_owned(),
            generated_at: stamp(SystemTime::now()),
            run_files,
            summary: &self.summary,
        };
        let mut staged = Staged::new(self.root)?;
        serde_json::to_writer_pretty(staged.file(), &index)
            .map_err(io::Error::from)
            .and_then(|()| staged.file().write_all(b"\n"))
            .map_err(|e| Error::Io("write it", e))?;
        staged.create(&self.root.join(INDEX))
    }

    /// Corruption outranks every other failure, but hides none.
    fn verdict(&self, result: Outcome) -> Outcome {
        let s = &self.summary;
        let error = s.finalization_error.as_deref();
        let corrupt = s.corrupt_count;
        if corrupt > 0 {
            let mut message =
                format!("integrity verification detected {corrupt} corrupt object(s)");
            if let Some(error) = error {
                message.push_str(&format!("; result finalization also failed: {error}"));
            }
            if let Err((_, error)) = result {
                message.push_str(&format!("; run also failed: {error}"));
            }
            return Err((CORRUPT, message));
        }
        let (code, mut reasons) = match result {
            Ok(()) => (1, vec![]),
            Err((code, error)) => (code, vec![error]),
        };
        if let Some(error) = error {
            reasons.push(format!("integrity result finalization: {error}"));
        } else if !s.complete {
            reasons.push("integrity result finalization is incomplete".into());
        }
        let left = s.remaining_count;
        if s.complete && left > 0 {
            reasons.push(format!(
                "verification verified {} of {} selected objects; {left} remain unverified",
                s.verified_count, s.selection_count
            ));
        }
        if s.empty_selection && !s.empty_allowed {
            reasons.push(match self.spec.source {
                Source::Written(_) => "write-verify produced no objects eligible for verification",
                Source::Listed(_) | Source::Supplied(_) => "verification selected zero objects; read-verify requires --allow-empty-selection for a clean empty set",
            }.into());
        }
        if reasons.is_empty() {
            Ok(())
        } else {
            Err((code, reasons.join("; ")))
        }
    }

    fn report(&self) -> String {
        let s = &self.summary;
        let root = self.root.display();
        let mut lines = Vec::new();
        if s.finalization_error.is_none() {
            let mut counts = if s.verification_deferred {
                format!(
                    "Integrity: verification deferred; selected={} attempted=0 verified=0",
                    s.selection_count
                )
            } else {
                format!(
                    "Integrity: selected={} attempted={} verified={} remaining={} corrupt={}",
                    s.selection_count,
                    s.verification_attempted_count,
                    s.verified_count,
                    s.remaining_count,
                    s.corrupt_count
                )
            };
            if s.excluded_delete_marker_count > 0 {
                let markers = s.excluded_delete_marker_count;
                counts.push_str(&format!(" excluded_delete_markers={markers}"));
            }
            lines.push(counts);
            let d = &s.digest_performance;
            lines.push(format!(
                "Integrity digest work: objects={} bytes={} worker_seconds={:.6} mean_worker_mib_per_second={:.3} additional_payload_passes={}",
                d.objects,
                d.bytes,
                d.hash_worker_seconds,
                d.mean_worker_hash_mib_per_second,
                d.additional_payload_passes
            ));
            if let Some(delay) = d.initial_write_delay_seconds_max_node {
                lines.push(format!(
                    "Integrity initial write delay: maximum_node_seconds={delay:.6}"
                ));
            }
        }
        lines.extend(
            self.samples
                .iter()
                .map(|s| format!("Integrity failure: {s}")),
        );
        lines.push(if s.finalization_error.is_none() {
            format!("Integrity artifacts: {root}")
        } else {
            format!("Integrity result finalization failed; preserved evidence under {root}")
        });
        lines.join("\n") + "\n"
    }
}
