//! Whole-object integrity of one step. A CREATE stores the digest of each
//! payload as object metadata, a READ checks it, and both leave evidence. A
//! LIST selects the objects for later steps. A step without integrity runs
//! none of this code.
use super::{
    Plan, Step, by_bucket,
    carrier::{Direct, Trouble},
    listing::{Found, Listing, Part},
};
use serde_json::Value;
use spt_core::{OpType, StepKind, WorkerFile};
use spt_data::Origin;
use spt_driver_s3::{Client, Object, RequestError, Visitor, list, multipart};
use spt_engine::{Connection, Failure, Sample, Stop, Workload};
use spt_integrity::{
    ALGORITHM, Completion, Counts, Manifest, Producer, Proven, Record, Sealed, Writer,
    metadata::{Headers, Metadata, Observer, Verdict},
    publish::{self, Staged},
    select, subtract,
    tables::{
        self, FAILURES, FAILURES_HEADER, PERFORMANCE, PERFORMANCE_HEADER, Phase, Work,
        read_failures, read_performance, write_header,
    },
    write_record,
};
use std::{
    fs::File,
    io::{self, BufWriter, Seek, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime},
};

/// S3 limits a version ID to 1024 bytes.
const MAX_VERSION: usize = 1024;

/// The settings under `storage.integrity`, for a step in metadata mode.
pub(crate) struct Settings {
    /// The input of all workers, once the controller has divided it.
    pub selected: Option<Proven>,
    /// Who must have committed the input. `None` accepts any manifest.
    pub origin: Option<Origin>,
    exact: Option<u64>,
    selection: Option<Selection>,
    run_id: i64,
    /// Whether requests have a checksum beside the digest of their object.
    sums: bool,
    /// It is never that digest, so that each object is read twice before it is
    /// sent. Otherwise, this only goes for those in parts.
    twice: bool,
    identity: Identity,
}

/// What a LIST step may keep of the objects that it finds.
struct Selection {
    /// Zero keeps all of them.
    max: u64,
    nonempty: bool,
}

#[derive(Clone)]
pub(crate) struct Identity {
    pub node: String,
    pub step: String,
    pub driver: String,
}

fn choice<'a>(value: &Value, allowed: &[&'a str], path: &str) -> Result<&'a str, String> {
    let value = value.as_str().unwrap_or_default().trim();
    allowed
        .iter()
        .find(|name| name.eq_ignore_ascii_case(value))
        .copied()
        .ok_or_else(|| {
            format!(
                "{path} has an unsupported value; valid values: {}",
                allowed.join(", ")
            )
        })
}

impl Settings {
    /// Apply the rules of v5 to the final configuration of a step.
    pub fn parse(v: &Value, op: OpType, kind: StepKind) -> Result<Option<Self>, String> {
        let integrity = &v["storage"]["integrity"];
        let mode = choice(
            &integrity["mode"],
            &["none", "metadata"],
            "storage.integrity.mode",
        )?;
        let exact = integrity["output"]["requireExactCount"] == true;
        let nonempty = integrity["selection"]["requireNonEmpty"] == true;
        if mode == "none" {
            for (set, key) in [
                (exact, "output.requireExactCount"),
                (nonempty, "selection.requireNonEmpty"),
            ] {
                if set {
                    return Err(format!(
                        "storage.integrity.{key} requires metadata integrity mode"
                    ));
                }
            }
            return Ok(None);
        }
        choice(
            &integrity["algorithm"],
            &[ALGORITHM],
            "storage.integrity.algorithm",
        )?;
        let max = integrity["selection"]["maxCount"]
            .as_u64()
            .filter(|&n| i64::try_from(n).is_ok())
            .ok_or("storage.integrity.selection.maxCount must be non-negative")?;
        let named = |value: &Value| value.as_str().is_some_and(|s| !s.trim().is_empty());
        if !spt_core::uses_s3(v) {
            return Err(
                "storage.integrity.mode=metadata needs storage.driver.type s3, s3-rdma or s3-aws"
                    .into(),
            );
        }
        if kind.several() {
            return Err(
                "storage.integrity.mode=metadata is unavailable in a step of several loads".into(),
            );
        }
        let known = matches!(
            op,
            OpType::Create | OpType::Read | OpType::List | OpType::Delete
        );
        if !known || kind == StepKind::Mixed {
            return Err(
                "integrity metadata v1 needs load.op.type create, read, list or delete".into(),
            );
        }
        if op == OpType::Read && spt_core::reads_metadata_only(v) {
            return Err("storage.integrity.mode=metadata reads the content of objects and needs storage.net.http.read.metadata.only=false".into());
        }
        if nonempty && op != OpType::List {
            return Err(
                "storage.integrity.selection.requireNonEmpty is valid only for LIST".into(),
            );
        }
        let item = &v["item"];
        let output = named(&item["output"]["file"]);
        let selection = (op == OpType::List).then_some(Selection { max, nonempty });
        if nonempty {
            for (wrong, rule) in [
                (!output, "item.output.file"),
                (
                    v["load"]["op"]["list"]["include_versions"] == true,
                    "load.op.list.include_versions=false",
                ),
            ] {
                if wrong {
                    return Err(format!(
                        "storage.integrity.selection.requireNonEmpty requires {rule}"
                    ));
                }
            }
        }
        let exact = if exact {
            if op != OpType::Create {
                return Err(
                    "storage.integrity.output.requireExactCount is valid only for CREATE".into(),
                );
            }
            let count = v["load"]["op"]["limit"]["count"].as_u64().unwrap_or(0);
            if count == 0 {
                return Err("storage.integrity.output.requireExactCount requires a positive load.op.limit.count".into());
            }
            if !output {
                return Err(
                    "storage.integrity.output.requireExactCount requires item.output.file".into(),
                );
            }
            Some(count)
        } else {
            None
        };
        if op == OpType::Create && named(&item["input"]["file"]) {
            return Err("copy CREATE operations are outside integrity metadata v1".into());
        }
        if op != OpType::Delete && v["load"]["op"]["recycle"]["mode"] == true {
            return Err("operation recycling is outside integrity metadata v1".into());
        }
        let run_id = v["run"]["id"].as_i64().unwrap_or(0);
        let origin = if matches!(op, OpType::Create | OpType::List) {
            None
        } else {
            origin(&integrity["input"], op, run_id)?
        };
        if run_id <= 0 && (output || origin.is_some()) {
            return Err("integrity manifests require a positive run.id".into());
        }
        let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
        let checksum = &v["storage"]["checksum"];
        let sums = op == OpType::Create && checksum["enabled"] == true;
        Ok(Some(Self {
            selected: None,
            origin,
            exact,
            selection,
            run_id,
            sums,
            twice: sums && checksum["algorithm"] != ALGORITHM,
            identity: Identity {
                node: std::env::var("HOSTNAME")
                    .ok()
                    .filter(|name| !name.trim().is_empty())
                    .unwrap_or_else(|| "local".into()),
                step: text(&v["load"]["step"]["id"]),
                driver: text(&v["storage"]["driver"]["type"]),
            },
        }))
    }
}

fn origin(input: &Value, op: OpType, run_id: i64) -> Result<Option<Origin>, String> {
    let provenance = choice(
        &input["provenance"],
        &["none", "engine_step", "cli_stager", "external"],
        "storage.integrity.input.provenance",
    )?;
    let kind = match provenance {
        "none" => {
            return Err(format!(
                "metadata-mode {} requires explicit storage.integrity.input.provenance",
                op.as_str()
            ));
        }
        "external" => return Ok(None),
        "engine_step" => Producer::EngineStep,
        _ => Producer::CliStager,
    };
    let producer = input["expectedProducerId"].as_str().unwrap_or_default();
    if producer.trim().is_empty() {
        return Err(format!(
            "storage.integrity.input.provenance={provenance} requires storage.integrity.input.expectedProducerId"
        ));
    }
    Ok(Some(Origin {
        run_id,
        kind,
        producer: producer.to_owned(),
    }))
}

/// Hashing done by one lane, or by all of them.
#[derive(Clone, Copy, Default)]
struct Hashing {
    objects: u64,
    /// Those of them that are sent in parts.
    parted: u64,
    bytes: u64,
    time: Duration,
}

impl Hashing {
    fn add(&mut self, other: Self) {
        self.objects += other.objects;
        self.parted += other.parted;
        self.bytes += other.bytes;
        self.time += other.time;
    }
}

/// Where the objects of a step go.
pub(crate) enum Destination {
    /// A fresh manifest, with its completion record beside it.
    Manifest(PathBuf),
    /// The controller sorts and commits the rows of all its workers. The file
    /// has no name, since a later step may delete what it lists.
    Share(File),
}

struct Output {
    /// Absent for a share.
    path: Option<PathBuf>,
    // Successful objects in the order in which they finished.
    rows: Mutex<Writer<File>>,
}

/// What a step in metadata mode proves. All lanes share it.
pub(crate) struct Evidence {
    settings: Settings,
    op: OpType,
    /// Only for a LIST step.
    pub listing: Option<Listing>,
    output: Option<Output>,
    failures: Option<Mutex<BufWriter<File>>>,
    hashing: Mutex<Hashing>,
    first_hash: OnceLock<Instant>,
    first_request: OnceLock<Duration>,
    corrupt: AtomicU64,
    /// Replies to a request for a version that do not name any.
    unnamed: AtomicU64,
}

static DAMAGED: AtomicU64 = AtomicU64::new(0);

/// Corrupt objects of all steps in this process and on its workers. A full
/// disk can cost a run its evidence, but not its verdict.
pub fn damaged() -> u64 {
    DAMAGED.load(Relaxed) + spt_cluster::session::corrupt()
}

/// How the step ended.
pub(crate) struct Outcome {
    /// Objects that were stored, verified, deleted or listed.
    pub succeeded: u64,
    /// Listed names without an object.
    pub delete_markers: u64,
    pub failed: u64,
    /// Every operation has a known result, and nothing ended the step early.
    pub complete: bool,
}

pub(crate) fn directory(path: &Path) -> &Path {
    path.parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

/// The line for `errors.log`.
pub(crate) fn damage(corrupt: u64, read: u64) -> String {
    format!("{corrupt} of {read} objects failed verification. See {FAILURES}")
}

/// When a step hashes its payloads, if it has any.
fn phase(op: OpType) -> Option<Phase> {
    match op {
        OpType::Create => Some(Phase::WritePrehash),
        OpType::Read => Some(Phase::ReadVerify),
        _ => None,
    }
}

impl Evidence {
    pub fn start(
        settings: Settings,
        op: OpType,
        step: &Path,
        listing: Option<Listing>,
        output: Option<Destination>,
    ) -> Result<Self, String> {
        let output = output
            .map(|output| {
                let (path, rows) = match output {
                    Destination::Share(rows) => (None, rows),
                    Destination::Manifest(path) => {
                        if path.exists() || Completion::path(&path).exists() {
                            return Err("cannot create fresh item output".to_owned());
                        }
                        let rows = publish::unnamed(directory(&path))
                            .map_err(|_| "cannot create fresh item output")?;
                        (Some(path), rows)
                    }
                };
                Ok(Output {
                    rows: Mutex::new(Writer::new(rows).map_err(|e| e.to_string())?),
                    path,
                })
            })
            .transpose()?;
        let failures = (op == OpType::Read)
            .then(|| table(step, FAILURES, &FAILURES_HEADER).map(Mutex::new))
            .transpose()
            .map_err(|_| "cannot write integrity evidence")?;
        Ok(Self {
            settings,
            op,
            listing,
            output,
            failures,
            hashing: Mutex::default(),
            first_hash: OnceLock::new(),
            first_request: OnceLock::new(),
            corrupt: AtomicU64::new(0),
            unnamed: AtomicU64::new(0),
        })
    }

    pub fn identity(&self) -> Identity {
        self.settings.identity.clone()
    }

    fn succeeded(&self, record: &Record) -> Result<(), Failure> {
        let Some(output) = &self.output else {
            return Ok(());
        };
        output
            .rows
            .lock()
            .unwrap()
            .write(record)
            .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))
    }

    /// Keep all objects of a page together.
    fn listed(&self, bucket: &str, entries: &[list::Entry]) -> Result<(), Failure> {
        let Some(output) = &self.output else {
            return Ok(());
        };
        let bucket = bucket.trim_start_matches('/');
        let mut rows = output.rows.lock().unwrap();
        for entry in entries {
            rows.write(&Record {
                bucket: bucket.into(),
                key: entry.key.clone(),
                size: entry.size,
                version: entry.version.clone(),
            })
            .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))?;
        }
        Ok(())
    }

    /// Objects that failed their verification so far.
    pub fn corrupt(&self) -> u64 {
        self.corrupt.load(Relaxed)
    }

    /// This `attempt` of an operation has found out that an object is damaged.
    fn failed(
        &self,
        record: &Record,
        seen: &Seen,
        verdict: &Verdict,
        attempt: u32,
    ) -> Result<(), Failure> {
        let (Some(failures), Some(reason)) = (&self.failures, verdict.failure) else {
            return Ok(());
        };
        self.corrupt.fetch_add(1, Relaxed);
        DAMAGED.fetch_add(1, Relaxed);
        let now = spt_core::format_spt_iso8601_utc(SystemTime::now()).replace(',', ".") + "Z";
        let digest = |of: Metadata| hex::encode(of.sha256);
        let expected = verdict.expected;
        let mut row = Vec::new();
        write_record(
            &mut row,
            [
                &*now,
                &self.settings.identity.node,
                &self.settings.identity.step,
                &self.settings.identity.driver,
                &record.key,
                &record.version,
                &seen.version,
                &seen.request,
                reason.as_str(),
                ALGORITHM,
                &expected.map(digest).unwrap_or_default(),
                &digest(verdict.actual),
                &expected.map_or(String::new(), |e| e.size.to_string()),
                &verdict.actual.size.to_string(),
                "",
                &attempt.to_string(),
            ],
        );
        failures
            .lock()
            .unwrap()
            .write_all(&row)
            .map_err(|_| Failure::Fatal("cannot write integrity evidence".into()))
    }

    /// Write the remaining evidence once all lanes have ended. The manifest
    /// is committed only when the step proves all of its rows.
    pub fn finish(self, step: &Path, end: &Outcome, cancel: &AtomicBool) -> Result<(), String> {
        let unwritten = |_: io::Error| "cannot write integrity evidence".to_owned();
        if let Some(failures) = self.failures {
            failures.into_inner().unwrap().flush().map_err(unwritten)?;
        }
        let unnamed = self.unnamed.into_inner();
        if unnamed > 0 {
            let text = format!(
                "{unnamed} replies did not name the requested object version, so it is unconfirmed"
            );
            crate::artifacts::note(step, &self.settings.identity.step, &[("WARN", text)])
                .map_err(unwritten)?;
        }
        if let Some(phase) = phase(self.op) {
            let total = self.hashing.into_inner().unwrap();
            let work = Work {
                phase,
                objects: total.objects,
                bytes: total.bytes,
                // A coarse clock can miss the hashing of a few bytes.
                seconds: total.time.max(Duration::from_nanos(1)).as_secs_f64(),
                // Without any request, the payloads waited until now.
                first_request: self
                    .first_request
                    .get()
                    .copied()
                    .or_else(|| self.first_hash.get().map(Instant::elapsed))
                    .map(|delay| delay.as_secs_f64()),
                passes: match &self.settings {
                    Settings { twice: true, .. } => total.objects,
                    Settings { sums: true, .. } => total.parted,
                    _ => 0,
                },
            };
            let identity = &self.settings.identity;
            let origin = tables::Origin {
                node: &identity.node,
                step: &identity.step,
                driver: &identity.driver,
            };
            table(step, PERFORMANCE, &PERFORMANCE_HEADER)
                .and_then(|mut out| {
                    if work.objects > 0 {
                        work.write(&mut out, origin)?;
                    }
                    out.flush()
                })
                .map_err(unwritten)?;
        }
        let Some(output) = self.output else {
            return Ok(());
        };
        let rows = output.rows.into_inner().unwrap().finish();
        let rows = rows.map_err(|_| "cannot persist item handoff")?;
        match output.path {
            Some(path) => self.settings.hand_off(&path, vec![rows], end, cancel),
            None => Ok(()),
        }
    }
}

impl Settings {
    /// Publish the finished objects of all `parts` at `path`.
    fn hand_off(
        &self,
        path: &Path,
        parts: Vec<File>,
        end: &Outcome,
        cancel: &AtomicBool,
    ) -> Result<(), String> {
        if self.selection.is_some() {
            if end.failed > 0 {
                return Err(format!(
                    "LIST discovery recorded {} failed operation(s), refusing to publish a partial manifest",
                    end.failed
                ));
            }
            // Part of a listing looks like all of it.
            if !end.complete {
                return Ok(());
            }
        }
        let exact = self.exact.is_none_or(|n| n == end.succeeded);
        commit(path, parts, self, end, exact, cancel)
            .map_err(|e| format!("cannot commit the integrity manifest: {e}"))?;
        if end.complete && !exact {
            return Err(format!(
                "expected {} created objects, but {} succeeded",
                self.exact.unwrap_or_default(),
                end.succeeded
            ));
        }
        Ok(())
    }
}

fn commit(
    path: &Path,
    parts: Vec<File>,
    settings: &Settings,
    end: &Outcome,
    exact: bool,
    cancel: &AtomicBool,
) -> Result<(), spt_integrity::Error> {
    let mut parts = parts.into_iter();
    let mut rows: Option<Manifest<File>> = None;
    let next = || loop {
        if let Some(rows) = &mut rows
            && let Some(record) = rows.read()?
        {
            return Ok(Some(record));
        }
        let Some(mut part) = parts.next() else {
            return Ok(None);
        };
        part.rewind()
            .map_err(|e| spt_integrity::Error::Io("read the finished objects", e))?;
        rows = Some(Manifest::new(part)?);
    };
    let dir = directory(path);
    let mut staged = Staged::new(dir)?;
    // A cancelled step still lists its objects, without a completion record.
    let never = AtomicBool::new(false);
    let cancel = if end.complete { cancel } else { &never };
    let max = settings.selection.as_ref().map_or(0, |s| s.max);
    let max = if max == 0 { u64::MAX } else { max };
    let (sealed, source, unique) = select(next, dir, Sealed::new(staged.file()), max, cancel)?;
    let evidence = sealed.evidence(unique.min(max))?;
    if unique == 0 && settings.selection.as_ref().is_some_and(|s| s.nonempty) {
        return Err(spt_integrity::Error::Invalid(
            "LIST discovery found no objects, refusing to start a destructive DELETE".into(),
        ));
    }
    // A later step may delete whatever a worker named here.
    if let Some(input) = &settings.selected {
        let io = |e| spt_integrity::Error::Io("compare it with the selected objects", e);
        let rows = staged.file().try_clone().map_err(io)?;
        subtract(
            input,
            &Proven::new(rows, evidence.clone()),
            io::sink(),
            cancel,
        )?;
    }
    staged.create(path)?;
    if !end.complete || !exact {
        return Ok(());
    }
    if source != end.succeeded {
        return Err(spt_integrity::Error::Invalid(format!(
            "it has {source} objects, but {} succeeded",
            end.succeeded
        )));
    }
    let counts = Counts {
        source,
        unique,
        selected: unique.min(max),
        delete_markers: end.delete_markers,
    };
    Completion::new(
        path,
        &evidence,
        settings.run_id,
        Producer::EngineStep,
        &settings.identity.step,
        counts,
    )?
    .publish(path)
}

/// The files with which one worker proves its share of a step.
#[derive(Default)]
pub(crate) struct Proof {
    pub rows: Option<File>,
    pub failures: Option<File>,
    pub performance: Option<File>,
}

impl Proof {
    /// Count the finished objects of a worker.
    pub fn count(rows: &mut File) -> Result<u64, spt_integrity::Error> {
        let io = |e| spt_integrity::Error::Io("read the finished objects", e);
        rows.rewind().map_err(io)?;
        let mut rows = Manifest::new(rows)?;
        let mut count = 0;
        while rows.read()?.is_some() {
            count += 1;
        }
        Ok(count)
    }

    /// Keep what worker `index` sent beside the merged files.
    pub fn keep(&mut self, step: &Path, index: usize, output: Option<&Path>) -> io::Result<()> {
        let rows = output.and_then(Path::file_stem).map(|stem| {
            let stem = stem.to_string_lossy();
            format!("{stem}.node-{index:03}.csv")
        });
        for (file, name) in [
            (&mut self.rows, rows),
            (
                &mut self.failures,
                Some(WorkerFile::IntegrityFailures.name(index)),
            ),
            (
                &mut self.performance,
                Some(WorkerFile::IntegrityPerformance.name(index)),
            ),
        ] {
            if let (Some(file), Some(name)) = (file, name) {
                file.rewind()?;
                io::copy(file, &mut File::create_new(step.join(name))?)?;
            }
        }
        Ok(())
    }

    /// Check the other files against the operations of the worker. Every
    /// object that was read completely has been hashed, also when it was not
    /// the selected one and its operation failed.
    pub fn check(
        &mut self,
        settings: &Settings,
        op: OpType,
        [accepted, failed, corrupt]: [u64; 3],
        reconciled: bool,
    ) -> Result<(), String> {
        let own = [&*settings.identity.step, &settings.identity.driver];
        let foreign = |fields: &[&str]| {
            (fields != own.as_slice())
                .then(|| "belongs to another step".to_owned())
                .map_or(Ok(()), Err)
        };
        if (op == OpType::Read) != self.failures.is_some()
            || phase(op).is_some() != self.performance.is_some()
        {
            return Err("missing integrity evidence".into());
        }
        if let Some(failures) = &mut self.failures {
            failures.rewind().map_err(|e| e.to_string())?;
            let rows = read_failures(failures, |row| foreign(&row[2..4]));
            if rows.map_err(|e| e.to_string())? != corrupt {
                return Err("inconsistent number of corrupt objects".into());
            }
        } else if corrupt > 0 {
            return Err("unexpected corrupt objects".into());
        }
        if let (Some(performance), Some(phase)) = (&mut self.performance, phase(op)) {
            performance.rewind().map_err(|e| e.to_string())?;
            let mut hashed = 0;
            let rows =
                read_performance(performance, &settings.identity.step, phase, |row, work| {
                    hashed = work.objects;
                    foreign(&row[1..3])
                });
            let rows = rows.map_err(|e| e.to_string())?;
            let read = op == OpType::Read && reconciled;
            if rows > 1 || hashed < accepted + corrupt || read && hashed > accepted + failed {
                return Err("inconsistent number of hashed objects".into());
            }
        }
        Ok(())
    }
}

/// Write the evidence of a whole step from what its workers proved, as one
/// host would. Every row names its worker. A step that did not end well still
/// keeps the rows of the workers that did.
pub(crate) fn merge(
    settings: &Settings,
    op: OpType,
    step: &Path,
    output: Option<&Path>,
    proofs: Vec<(String, Proof)>,
    end: &Outcome,
    cancel: &AtomicBool,
) -> Result<(), String> {
    let unwritten = |_| "cannot write integrity evidence".to_owned();
    let mut failures = (op == OpType::Read)
        .then(|| table(step, FAILURES, &FAILURES_HEADER))
        .transpose()
        .map_err(unwritten)?;
    let mut performance = phase(op)
        .map(|phase| Ok((phase, table(step, PERFORMANCE, &PERFORMANCE_HEADER)?)))
        .transpose()
        .map_err(unwritten)?;
    let mut parts = Vec::new();
    let mut line = Vec::new();
    for (node, proof) in proofs {
        let mut copy = |out: &mut BufWriter<File>, row: &[&str], column: usize| {
            line.clear();
            let named = |(i, field)| if i == column { &*node } else { field };
            write_record(&mut line, row.iter().copied().enumerate().map(named));
            out.write_all(&line).map_err(|_| "cannot be copied".into())
        };
        if let (Some(out), Some(mut file)) = (&mut failures, proof.failures) {
            file.rewind().map_err(unwritten)?;
            read_failures(file, |row| copy(out, row, 1)).map_err(|e| e.to_string())?;
        }
        if let (Some((phase, out)), Some(mut file)) = (&mut performance, proof.performance) {
            file.rewind().map_err(unwritten)?;
            let step = &settings.identity.step;
            read_performance(file, step, *phase, |row, _| copy(out, row, 0))
                .map_err(|e| e.to_string())?;
        }
        parts.extend(proof.rows);
    }
    let performance = performance.map(|(_, table)| table);
    for mut table in [failures, performance].into_iter().flatten() {
        table.flush().map_err(unwritten)?;
    }
    match output {
        Some(path) => settings.hand_off(path, parts, end, cancel),
        None => Ok(()),
    }
}

fn table(step: &Path, name: &str, header: &[&str]) -> io::Result<BufWriter<File>> {
    let mut out = BufWriter::new(File::create_new(step.join(name))?);
    write_header(&mut out, header)?;
    Ok(out)
}

/// Sees a reply whose content may arrive in registered memory instead.
#[allow(dead_code, reason = "not every build has RDMA")]
pub(crate) trait Judge: Visitor {
    /// Whether the content has to prove itself. The memory is used again
    /// only if it does.
    const CONTENT: bool = false;
    /// The complete object from registered memory. Returns whether it is
    /// right.
    fn landed(&mut self, _content: &[u8]) -> bool {
        true
    }
}

impl Judge for () {}
impl Judge for spt_driver_s3::Named {}
impl Judge for multipart::Reply {}
impl Judge for Seen {}

/// Sends a request in metadata mode on one of the routes.
pub(crate) trait Transport {
    async fn exchange(
        &mut self,
        method: &str,
        object: Object<'_>,
        body: &[u8],
        judge: &mut impl Judge,
    ) -> Result<u64, (Failure, RequestError)>;

    /// Listings always travel over HTTP.
    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError>;

    /// The answer was not what it should have been.
    fn refute(&mut self, reason: RequestError);
}

/// The default route connects when it needs to.
impl Transport for Client {
    async fn exchange(
        &mut self,
        method: &str,
        object: Object<'_>,
        body: &[u8],
        judge: &mut impl Judge,
    ) -> Result<u64, (Failure, RequestError)> {
        self.request_object::<false>(method, object, body, judge)
            .await
            .map_err(|reason| (Failure::Storage, reason))
    }

    async fn list(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        Client::list::<false>(self, bucket, request).await
    }

    fn refute(&mut self, reason: RequestError) {
        Client::refute(self, reason);
    }
}

/// The object of an operation.
pub(crate) enum Subject {
    /// To be stored with this description.
    New(Metadata),
    /// From a manifest.
    Known(Record),
    /// The next page of the lane's part of a listing.
    Page,
}

/// The version that the service returned for a new object, which is None if nobody
/// can tell what it means.
pub(crate) fn named(version: Option<String>) -> Result<String, Failure> {
    let version = version.filter(|version| version.len() <= MAX_VERSION);
    version.ok_or_else(|| Failure::Fatal("the service returned an invalid object version".into()))
}

/// Response headers that name the object and the request.
#[derive(Default)]
struct Seen {
    version: String,
    request: String,
    named: bool,
    /// Two headers name different versions, or one of them names none or is not
    /// a text.
    ambiguous: bool,
}

impl Seen {
    /// Whether the answer can be about the `expected` version. Without one,
    /// the current version may have any name, but only one.
    fn can_be(&self, expected: &str) -> bool {
        let named = !expected.is_empty() && !self.version.is_empty();
        !self.ambiguous && (!named || self.version == expected)
    }
}

impl Visitor for Seen {
    fn header(&mut self, name: &str, value: &[u8]) {
        let field = if name.eq_ignore_ascii_case("x-amz-version-id") {
            let value = value.trim_ascii();
            let other = self.named && self.version.as_bytes() != value;
            self.ambiguous |= other || std::str::from_utf8(value).is_err();
            self.named = true;
            &mut self.version
        } else if name.eq_ignore_ascii_case("x-amz-request-id") {
            &mut self.request
        } else {
            return;
        };
        *field = String::from_utf8_lossy(value.trim_ascii()).into_owned();
    }
}

#[derive(Default)]
struct Received {
    seen: Seen,
    claims: Headers,
    length: Option<u64>,
    /// Whether the end of the body is stated, and not just the end of the
    /// connection.
    framed: bool,
    content: Observer,
    /// Set once the content came from registered memory.
    landed: Option<Verdict>,
}

impl Judge for Received {
    const CONTENT: bool = true;

    fn landed(&mut self, content: &[u8]) -> bool {
        self.content.update(content);
        // The reply itself has no body, whatever length it states.
        let verdict = std::mem::take(&mut self.content).finish(&self.claims, None);
        self.landed.insert(verdict).failure.is_none()
    }
}

impl Visitor for Received {
    fn header(&mut self, name: &str, value: &[u8]) {
        self.seen.header(name, value);
        self.claims.add(name, value);
        if name.eq_ignore_ascii_case("transfer-encoding") {
            self.framed = true;
        } else if name.eq_ignore_ascii_case("content-length") {
            self.framed = true;
            self.length = std::str::from_utf8(value.trim_ascii())
                .ok()
                .and_then(|n| n.parse().ok());
        }
    }

    fn body(&mut self, part: &[u8]) {
        self.content.update(part);
    }
}

/// One lane's requests in metadata mode, on whichever route it uses.
pub(crate) struct Checker {
    step: Arc<Step>,
    evidence: Arc<Evidence>,
    shard: usize,
    hashing: Hashing,
    part: Option<Part>,
    /// That of the operation. The first one is 1.
    pub attempt: u32,
}

impl Drop for Checker {
    fn drop(&mut self) {
        self.evidence.hashing.lock().unwrap().add(self.hashing);
    }
}

impl Checker {
    pub fn new(step: Arc<Step>, evidence: Arc<Evidence>, shard: usize) -> Self {
        Self {
            step,
            evidence,
            shard,
            hashing: Hashing::default(),
            part: None,
            attempt: 1,
        }
    }

    /// Whether there is another operation for this lane, as far as this step
    /// can know.
    pub fn ready(&mut self) -> bool {
        let Some(listing) = &self.evidence.listing else {
            return true;
        };
        if listing.failed() {
            return false;
        }
        if self.part.is_none() {
            self.part = listing.take();
        }
        self.part.is_some()
    }

    /// What the next page of a listing is about.
    pub fn prefix(&self) -> &str {
        let listing = self.evidence.listing.as_ref().zip(self.part.as_ref());
        listing.map_or("", |(listing, part)| listing.request(part).prefix)
    }

    /// Tell a listing that one of its pages is missing.
    pub fn gave_up(&self) {
        if let Some(listing) = &self.evidence.listing {
            listing.fail();
        }
    }

    /// Hash a payload before its request. This time is part of the
    /// operation's duration.
    pub fn describe(&mut self, payload: &[u8]) -> Metadata {
        let start = Instant::now();
        self.evidence.first_hash.get_or_init(|| start);
        let metadata = Metadata::of(payload);
        self.hashing.add(Hashing {
            objects: 1,
            parted: 0,
            bytes: metadata.size,
            time: start.elapsed(),
        });
        metadata
    }

    /// Likewise for the next piece of a payload that comes in several ones.
    pub fn add(&self, pieces: &mut Observer, piece: &[u8]) {
        self.evidence.first_hash.get_or_init(Instant::now);
        pieces.update(piece);
    }

    /// All of them have come.
    pub fn described(&mut self, pieces: Observer) -> Metadata {
        let (metadata, time) = pieces.metadata();
        self.hashing.add(Hashing {
            objects: 1,
            parted: 1,
            bytes: metadata.size,
            time,
        });
        metadata
    }

    /// The first request about an object that was hashed goes out.
    pub fn requests(&self) {
        if let Some(start) = self.evidence.first_hash.get() {
            let first = &self.evidence.first_request;
            first.get_or_init(|| start.elapsed());
        }
    }

    pub async fn perform(
        &mut self,
        op: OpType,
        transport: &mut impl Transport,
        path: &str,
        payload: &[u8],
        subject: &Subject,
    ) -> Result<u64, Failure> {
        match subject {
            Subject::New(metadata) => self.create(transport, path, payload, metadata).await,
            Subject::Known(record) if op == OpType::Read => {
                self.read(transport, path, record).await
            }
            Subject::Known(record) => self.delete(transport, path, record).await,
            Subject::Page => self.list(transport).await,
        }
    }

    fn failed(&self, trouble: Trouble) -> Failure {
        self.step.plan.blame(trouble)
    }

    async fn create(
        &self,
        transport: &mut impl Transport,
        path: &str,
        payload: &[u8],
        metadata: &Metadata,
    ) -> Result<u64, Failure> {
        let mut seen = Seen::default();
        self.requests();
        let object = Object {
            headers: &metadata.headers(),
            sha256: Some(&metadata.sha256),
            ..Object::plain(path)
        };
        let bytes = transport
            .exchange("PUT", object, payload, &mut seen)
            .await
            .map_err(|reason| self.failed(reason))?;
        let version = named((!seen.ambiguous).then_some(seen.version));
        let version = version.inspect_err(|_| transport.refute(RequestError::Unnamed))?;
        self.created(path, metadata.size, version)?;
        Ok(bytes)
    }

    /// Record a stored object under the version that it got.
    pub fn created(&self, path: &str, size: u64, version: String) -> Result<(), Failure> {
        let (bucket, key) = path
            .strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .ok_or_else(|| Failure::Fatal("missing target bucket".into()))?;
        self.evidence.succeeded(&Record {
            bucket: bucket.into(),
            key: key.into(),
            size,
            version,
        })
    }

    async fn read(
        &mut self,
        transport: &mut impl Transport,
        path: &str,
        record: &Record,
    ) -> Result<u64, Failure> {
        let mut received = Received::default();
        let object = Object {
            version: &record.version,
            ..Object::plain(path)
        };
        let (bytes, damage) = match transport.exchange("GET", object, &[], &mut received).await {
            Ok(bytes) => (bytes, None),
            // All of the content is there, and its metadata says more about it.
            Err(reason @ (_, RequestError::Checksum)) => (0, Some(reason)),
            Err(reason) => return Err(self.failed(reason)),
        };
        let Received {
            seen,
            claims,
            length,
            framed,
            content,
            landed,
        } = received;
        // The end of the connection may have come early, which is not the
        // object's fault. It says nothing about registered memory.
        let cut = !framed && landed.is_none();
        let verdict = landed.unwrap_or_else(|| content.finish(&claims, length));
        let sizes = verdict.expected.map(|expected| expected.size);
        let cut = cut && sizes.is_some_and(|size| verdict.actual.size < size);
        if !cut {
            self.hashing.add(Hashing {
                objects: 1,
                parted: 0,
                bytes: verdict.actual.size,
                time: verdict.hashing,
            });
        }
        // Its digest says nothing about the selected version.
        let mut refused = |reason| {
            transport.refute(reason);
            Err(self.failed((Failure::Storage, reason)))
        };
        if !seen.can_be(&record.version) {
            return refused(RequestError::WrongVersion);
        }
        if !record.version.is_empty() && seen.version.is_empty() {
            self.evidence.unnamed.fetch_add(1, Relaxed);
        }
        if cut {
            return refused(RequestError::Transport);
        }
        // It is intact, but was stored after the selection.
        if verdict.failure.is_none() && verdict.actual.size != record.size {
            return refused(RequestError::WrongSize);
        }
        if verdict.failure.is_some() {
            transport.refute(RequestError::Checksum);
            // The engine records the failed operation right after this, even
            // if its row cannot be written.
            self.step.mark_corrupt(self.shard, path);
            let attempt = self.attempt;
            self.evidence.failed(record, &seen, &verdict, attempt)?;
            return Err(Failure::Storage);
        }
        if let Some(reason) = damage {
            return Err(self.failed(reason));
        }
        self.evidence.succeeded(record)?;
        Ok(bytes)
    }

    async fn delete(
        &self,
        transport: &mut impl Transport,
        path: &str,
        record: &Record,
    ) -> Result<u64, Failure> {
        let object = Object {
            version: &record.version,
            ..Object::plain(path)
        };
        let mut seen = Seen::default();
        let bytes = transport
            .exchange("DELETE", object, &[], &mut seen)
            .await
            .map_err(|reason| self.failed(reason))?;
        if !seen.can_be(&record.version) {
            transport.refute(RequestError::OtherVersion);
            return Err(self.failed((Failure::Storage, RequestError::OtherVersion)));
        }
        self.evidence.succeeded(record)?;
        Ok(bytes)
    }
}

impl Checker {
    async fn list(&mut self, transport: &mut impl Transport) -> Result<u64, Failure> {
        let listing = self.evidence.listing.as_ref().expect("a LIST step");
        let part = self.part.take().expect("a part of the listing");
        let sent = transport
            .list(&listing.bucket, listing.request(&part))
            .await;
        let page = sent
            .and_then(|page| {
                let checked = part.check(&page).inspect_err(|e| transport.refute(*e));
                checked.map(|()| page)
            })
            .map_err(|reason| {
                self.gave_up();
                self.failed((Failure::Storage, reason))
            })?;
        self.evidence.listed(&listing.bucket, &page.entries)?;
        let (
            Found {
                objects,
                delete_markers,
                ..
            },
            rest,
        ) = listing.advance(part, page);
        self.part = rest;
        // The engine records the page right after this.
        let meters = self.step.metrics.meters();
        meters.mark_listed(self.shard, objects + delete_markers);
        Ok(0)
    }
}

/// The default route in metadata mode.
pub(crate) struct Checked {
    pub step: Arc<Step>,
    pub evidence: Arc<Evidence>,
}

pub(crate) struct Lane {
    plan: Arc<Plan>,
    checker: Checker,
    client: Client,
    path: String,
    scratch: Vec<u8>,
}

impl by_bucket::Located for Lane {
    fn path(&self) -> &str {
        &self.path
    }
}

impl Direct for Lane {
    fn client(&self) -> &Client {
        &self.client
    }

    fn client_mut(&mut self) -> &mut Client {
        &mut self.client
    }

    fn attempt(&mut self, tries: u32) {
        self.checker.attempt = tries.saturating_add(1);
    }

    fn checker(&mut self) -> Option<&mut Checker> {
        Some(&mut self.checker)
    }
}

impl Connection for Lane {
    fn ready(&mut self) -> bool {
        self.checker.ready()
    }

    async fn prepare(&mut self, _: u64) -> Result<(), Failure> {
        self.client.prepare().await;
        Ok(())
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let items = &self.plan.items;
        let index = self.plan.row(index);
        let client = &mut self.client;
        let mut payload = &[] as &[u8];
        let subject = if self.plan.op == OpType::Create {
            items.path(index, &mut self.path).map_err(Failure::Fatal)?;
            payload = items
                .payload(index, &self.path, &mut self.scratch)
                .map_err(Failure::Fatal)?;
            Subject::New(self.checker.describe(payload))
        } else if self.plan.op == OpType::List {
            Subject::Page
        } else {
            let record = items.record(index).map_err(Failure::Fatal)?;
            record.path(&mut self.path);
            Subject::Known(record)
        };
        let bytes = self
            .checker
            .perform(self.plan.op, client, &self.path, payload, &subject)
            .await?;
        Ok(Sample {
            bytes,
            latency_us: client.latency_us(),
            first_byte_us: Some(client.ttfb_us()),
        })
    }
}

impl Workload for Checked {
    type Client = Lane;
    fn connect(&self, shard: usize, _: usize) -> Result<Lane, String> {
        let config = self.step.client.as_ref().ok_or("missing S3 client")?;
        Ok(Lane {
            plan: self.step.plan.clone(),
            checker: Checker::new(self.step.clone(), self.evidence.clone(), shard),
            client: config.client(),
            path: String::with_capacity(128),
            scratch: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        if self.evidence.listing.is_some() {
            self.step.record_page(shard, duration, result);
        } else {
            self.step.record(shard, duration, result);
        }
    }
    fn gives_up(&self) -> bool {
        self.step.gives_up()
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.step.byte_progress()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.step.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.step.close_window(stop, in_flight)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> Settings {
        Settings {
            selected: None,
            origin: None,
            exact: None,
            selection: None,
            run_id: 7,
            sums: false,
            twice: false,
            identity: Identity {
                node: "local".into(),
                step: "s".into(),
                driver: "s3".into(),
            },
        }
    }

    fn file(bytes: &[u8]) -> Option<File> {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(bytes).unwrap();
        Some(file)
    }

    fn failures(step: &str, rows: usize) -> Option<File> {
        let mut out = Vec::new();
        write_header(&mut out, &FAILURES_HEADER).unwrap();
        for i in 0..rows {
            let mut row = [""; 16];
            let key = format!("key {i}");
            (row[1], row[2], row[3], row[4]) = ("host", step, "s3", &key);
            row[8] = "digest_mismatch";
            write_record(&mut out, row);
        }
        file(&out)
    }

    fn performance(op: OpType, driver: &str, objects: &[u64]) -> Option<File> {
        let mut out = Vec::new();
        write_header(&mut out, &PERFORMANCE_HEADER).unwrap();
        for (i, &objects) in objects.iter().enumerate() {
            let work = Work {
                phase: phase(op).unwrap(),
                objects,
                bytes: 1 << 20,
                seconds: 0.5,
                first_request: (op == OpType::Create).then_some(0.25),
                passes: 0,
            };
            let origin = tables::Origin {
                node: &format!("host {i}"),
                step: "s",
                driver,
            };
            work.write(&mut out, origin).unwrap();
        }
        file(&out)
    }

    #[test]
    fn a_worker_has_to_agree_with_its_own_counts() {
        use OpType::{Create, Delete, List, Read};
        let check = |op, failures, performance, counts, reconciled| {
            let mut proof = Proof {
                rows: None,
                failures,
                performance,
            };
            proof.check(&settings(), op, counts, reconciled).is_ok()
        };
        let read = |n: &[u64]| performance(Read, "s3", n);
        let write = |n: &[u64]| performance(Create, "s3", n);
        assert!(check(Read, failures("s", 2), read(&[5]), [3, 2, 2], true));
        assert!(check(Read, failures("s", 0), read(&[]), [0, 0, 0], true));
        assert!(check(Create, None, write(&[9]), [5, 0, 0], true));
        assert!(check(Delete, None, None, [5, 0, 0], true));
        assert!(check(List, None, None, [5, 0, 0], true));
        // An intact object of another size was hashed as well.
        assert!(check(Read, failures("s", 2), read(&[6]), [3, 3, 2], true));
        // A result can be lost after its hash only in an unreconciled step.
        assert!(check(Read, failures("s", 2), read(&[6]), [3, 2, 2], false));
        for (op, failures, performance, counts) in [
            (Read, failures("s", 2), read(&[6]), [3, 2, 2]),
            (Read, failures("s", 1), read(&[5]), [3, 2, 2]),
            (Read, failures("other", 2), read(&[5]), [3, 2, 2]),
            (Read, failures("s", 2), read(&[4]), [3, 2, 2]),
            (Read, failures("s", 2), read(&[]), [3, 2, 2]),
            (Read, failures("s", 2), read(&[5, 0, 0]), [3, 2, 2]),
            (Read, failures("s", 2), write(&[5]), [3, 2, 2]),
            (
                Read,
                failures("s", 2),
                performance(Read, "fs", &[5]),
                [3, 2, 2],
            ),
            (Read, failures("s", 2), None, [3, 2, 2]),
            (Read, None, read(&[5]), [3, 2, 2]),
            (Read, file(b"key\n"), read(&[5]), [3, 2, 2]),
            (Create, None, write(&[4]), [5, 0, 0]),
            (Create, None, None, [5, 0, 0]),
            (Create, failures("s", 0), write(&[5]), [5, 0, 0]),
            (Create, None, write(&[5]), [4, 1, 1]),
            (Delete, None, read(&[5]), [5, 0, 0]),
            (List, None, read(&[5]), [5, 0, 0]),
            (List, failures("s", 0), None, [5, 0, 0]),
        ] {
            assert!(!check(op, failures, performance, counts, true));
        }
    }

    #[test]
    fn only_a_whole_listing_becomes_a_selection() {
        let dir = tempfile::tempdir().unwrap();
        let mut runs = 0;
        // Two workers list the same three objects.
        let mut run = |max, nonempty, keys: &[&str], failed, complete| {
            let mut settings = settings();
            settings.selection = Some(Selection { max, nonempty });
            let parts = (0..2).map(|_| {
                let mut writer = Writer::new(tempfile::tempfile().unwrap()).unwrap();
                for key in keys {
                    let record = Record {
                        bucket: "b".into(),
                        key: (*key).into(),
                        size: 3,
                        version: String::new(),
                    };
                    writer.write(&record).unwrap();
                }
                writer.finish().unwrap()
            });
            let end = Outcome {
                succeeded: 2 * keys.len() as u64,
                delete_markers: 4,
                failed,
                complete,
            };
            runs += 1;
            let path = dir.path().join(format!("{runs}.csv"));
            let never = AtomicBool::new(false);
            settings
                .hand_off(&path, parts.collect(), &end, &never)
                .map(|()| {
                    let rows = std::fs::read_to_string(&path).ok()?;
                    let record = Completion::claim(&path, 7, Producer::EngineStep, "s");
                    Some((rows.lines().count() - 1, record.unwrap().counts()))
                })
                .inspect_err(|_| assert!(!path.exists()))
        };
        let counts = |selected| Counts {
            source: 6,
            unique: 3,
            selected,
            delete_markers: 4,
        };
        let keys = ["c", "a", "b"];
        assert_eq!(run(0, true, &keys, 0, true), Ok(Some((3, counts(3)))));
        assert_eq!(run(2, true, &keys, 0, true), Ok(Some((2, counts(2)))));
        assert_eq!(run(9, false, &keys, 0, true), Ok(Some((3, counts(3)))));
        // Cancelled. The step itself reports it.
        assert_eq!(run(0, false, &keys, 0, false), Ok(None));
        let failed = run(0, false, &keys, 2, true).unwrap_err();
        assert!(failed.contains("2 failed operation(s)"), "{failed}");
        let none = run(0, false, &[], 0, true).unwrap().unwrap();
        assert_eq!((none.0, none.1.selected), (0, 0));
        assert!(
            run(0, true, &[], 0, true)
                .unwrap_err()
                .contains("no objects")
        );
    }

    #[test]
    fn a_worker_cannot_add_an_object() {
        let dir = tempfile::tempdir().unwrap();
        let manifest = |out: File, keys: &[(&str, u64)]| {
            let mut writer = Writer::new(out).unwrap();
            for &(key, size) in keys {
                let record = Record {
                    bucket: "b".into(),
                    key: key.into(),
                    size,
                    version: String::new(),
                };
                writer.write(&record).unwrap();
            }
            writer.finish().unwrap()
        };
        let rows = [("a", 1), ("b", 2), ("c", 3)];
        let input = manifest(tempfile::tempfile().unwrap(), &rows);
        (&input).rewind().unwrap();
        let evidence = spt_integrity::validate(&input).unwrap();
        let mut settings = settings();
        settings.selected = Some(Proven::new(input, evidence));
        let end = Outcome {
            succeeded: 2,
            delete_markers: 0,
            failed: 0,
            complete: true,
        };
        let never = AtomicBool::new(false);
        for (i, (rows, right)) in [
            ([("c", 3), ("a", 1)], true),
            ([("c", 3), ("foreign", 1)], false),
            ([("c", 3), ("a", 2)], false),
        ]
        .into_iter()
        .enumerate()
        {
            let path = dir.path().join(format!("{i}.csv"));
            let parts = rows.map(|row| manifest(tempfile::tempfile().unwrap(), &[row]));
            let result = settings.hand_off(&path, parts.into(), &end, &never);
            assert_eq!(
                (result.is_ok(), path.exists()),
                (right, right),
                "{result:?}"
            );
            assert_eq!(Completion::path(&path).exists(), right);
        }
    }

    #[test]
    fn the_rows_of_all_workers_become_one_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("verified.csv");
        let part = |keys: &[&str]| {
            let mut writer = Writer::new(tempfile::tempfile().unwrap()).unwrap();
            for key in keys {
                let record = Record {
                    bucket: "b".into(),
                    key: (*key).into(),
                    size: 3,
                    version: String::new(),
                };
                writer.write(&record).unwrap();
            }
            let mut file = writer.finish().unwrap();
            assert_eq!(Proof::count(&mut file).unwrap(), keys.len() as u64);
            Some(file)
        };
        let proofs = || {
            [(&["z", "b"][..], 2), (&[], 0), (&["a", "y"], 0)]
                .into_iter()
                .enumerate()
                .map(|(i, (keys, damaged))| {
                    let proof = Proof {
                        rows: part(keys),
                        failures: failures("s", damaged),
                        performance: performance(OpType::Read, "s3", &[1]),
                    };
                    (format!("worker,{i}"), proof)
                })
                .collect::<Vec<_>>()
        };
        let run = |step: &str, succeeded, complete| {
            let step = dir.path().join(step);
            std::fs::create_dir(&step).unwrap();
            let end = Outcome {
                succeeded,
                delete_markers: 0,
                failed: 0,
                complete,
            };
            let never = AtomicBool::new(false);
            let output = Some(path.as_path());
            merge(
                &settings(),
                OpType::Read,
                &step,
                output,
                proofs(),
                &end,
                &never,
            )
        };
        let text = "bucket,key,size,version_id\nb,a,3,\nb,b,3,\nb,y,3,\nb,z,3,\n";
        run("lost", 4, false).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        assert!(!Completion::path(&path).exists());
        std::fs::remove_file(&path).unwrap();
        assert!(run("fewer", 5, true).unwrap_err().contains("4 objects"));
        assert!(!Completion::path(&path).exists());
        std::fs::remove_file(&path).unwrap();
        run("whole", 4, true).unwrap();
        let record = Completion::claim(&path, 7, Producer::EngineStep, "s").unwrap();
        assert_eq!(record.counts(), Counts::all(4));
        let table = |name: &str| std::fs::read_to_string(dir.path().join("whole").join(name));
        let rows = table(FAILURES).unwrap();
        assert_eq!(rows.matches(",\"worker,0\",s,s3,").count(), 2, "{rows}");
        assert_eq!(rows.lines().count(), 3);
        let rows = table(PERFORMANCE).unwrap();
        for i in 0..3 {
            assert_eq!(rows.matches(&format!("\n\"worker,{i}\",s,")).count(), 1);
        }
    }
}
