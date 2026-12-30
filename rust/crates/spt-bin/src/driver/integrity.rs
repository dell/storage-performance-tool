//! Whole-object integrity of one step. A CREATE stores the digest of each
//! payload as object metadata, a READ checks it, and both leave evidence. A
//! step without integrity runs none of this code.
use super::{Plan, Step};
use serde_json::Value;
use spt_core::OpType;
use spt_data::Origin;
use spt_driver_s3::{Client, Object, RequestError, Visitor};
use spt_engine::{Connection, Failure, Sample, Stop, Workload};
use spt_integrity::{
    ALGORITHM, Completion, Counts, Manifest, Producer, Record, Writer,
    metadata::{Headers, Metadata, Observer, Verdict},
    publish::{self, Staged},
    sort, write_record,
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

pub(crate) const FAILURES: &str = "integrity.failures.csv";
pub(crate) const PERFORMANCE: &str = "integrity.performance.csv";
pub(crate) const FAILURES_HEADER: [&str; 16] = [
    "timestamp",
    "node",
    "step",
    "driver",
    "key",
    "requested_version_id",
    "returned_version_id",
    "request_id",
    "reason",
    "algorithm",
    "expected_digest",
    "actual_digest",
    "expected_size",
    "actual_size",
    "first_mismatch_offset",
    "attempt",
];
pub(crate) const PERFORMANCE_HEADER: [&str; 11] = [
    "node",
    "step",
    "driver",
    "phase",
    "algorithm",
    "objects",
    "bytes",
    "hash_worker_seconds",
    "mean_worker_hash_mib_per_second",
    "time_to_first_request_seconds",
    "additional_payload_passes",
];
/// S3 limits a version ID to 1024 bytes.
const MAX_VERSION: usize = 1024;

/// The settings under `storage.integrity`, for a step in metadata mode.
pub(crate) struct Settings {
    /// Who must have committed the input. `None` accepts any manifest.
    pub origin: Option<Origin>,
    exact: Option<u64>,
    run_id: i64,
    identity: Identity,
}

#[derive(Clone)]
struct Identity {
    node: String,
    step: String,
    driver: String,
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
    pub fn parse(v: &Value, op: OpType) -> Result<Option<Self>, String> {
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
        if integrity["selection"]["maxCount"]
            .as_i64()
            .is_none_or(|n| n < 0)
        {
            return Err("storage.integrity.selection.maxCount must be non-negative".into());
        }
        if !spt_core::uses_s3(v) {
            return Err(
                "storage.integrity.mode=metadata needs storage.driver.type s3 or s3-rdma".into(),
            );
        }
        if super::paths::requested(v) {
            return Err("storage.integrity.mode=metadata over a NIC Set or S3-RDMA is unavailable in this build".into());
        }
        if !matches!(op, OpType::Create | OpType::Read | OpType::Delete) {
            return Err(
                "integrity metadata v1 needs load.op.type create, read, list or delete".into(),
            );
        }
        if nonempty {
            return Err(
                "storage.integrity.selection.requireNonEmpty is valid only for LIST".into(),
            );
        }
        let named = |value: &Value| value.as_str().is_some_and(|s| !s.trim().is_empty());
        let item = &v["item"];
        let output = named(&item["output"]["file"]);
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
        let origin = if op == OpType::Create {
            None
        } else {
            origin(&integrity["input"], op, run_id)?
        };
        if run_id <= 0 && (output || origin.is_some()) {
            return Err("integrity manifests require a positive run.id".into());
        }
        let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
        Ok(Some(Self {
            origin,
            exact,
            run_id,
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
    bytes: u64,
    time: Duration,
}

impl Hashing {
    fn add(&mut self, other: Self) {
        self.objects += other.objects;
        self.bytes += other.bytes;
        self.time += other.time;
    }
}

struct Output {
    path: PathBuf,
    // Successful objects in the order in which they finished.
    rows: Mutex<Writer<File>>,
}

/// What a step in metadata mode proves. All lanes share it.
pub(crate) struct Evidence {
    settings: Settings,
    op: OpType,
    output: Option<Output>,
    failures: Option<Mutex<BufWriter<File>>>,
    hashing: Mutex<Hashing>,
    first_hash: OnceLock<Instant>,
    first_request: OnceLock<Duration>,
    corrupt: AtomicU64,
}

/// How the step ended.
pub(crate) struct Outcome {
    pub succeeded: u64,
    /// Every operation has a known result, and nothing ended the step early.
    pub complete: bool,
}

fn directory(path: &Path) -> &Path {
    path.parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

impl Evidence {
    pub fn start(
        settings: Settings,
        op: OpType,
        step: &Path,
        output: Option<PathBuf>,
    ) -> Result<Self, String> {
        let output = output
            .map(|path| {
                if path.exists() || Completion::path(&path).exists() {
                    return Err("cannot create fresh item output".to_owned());
                }
                let rows = publish::unnamed(directory(&path))
                    .map_err(|_| "cannot create fresh item output")?;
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
            output,
            failures,
            hashing: Mutex::default(),
            first_hash: OnceLock::new(),
            first_request: OnceLock::new(),
            corrupt: AtomicU64::new(0),
        })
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

    /// Objects that failed their verification so far.
    pub fn corrupt(&self) -> u64 {
        self.corrupt.load(Relaxed)
    }

    fn failed(&self, record: &Record, seen: &Seen, verdict: &Verdict) -> Result<(), Failure> {
        let (Some(failures), Some(reason)) = (&self.failures, verdict.failure) else {
            return Ok(());
        };
        self.corrupt.fetch_add(1, Relaxed);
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
                "1",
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
        if self.op != OpType::Delete {
            performance(
                step,
                &self.settings.identity,
                self.op,
                self.hashing.into_inner().unwrap(),
                self.first_request.get().copied(),
            )
            .map_err(unwritten)?;
        }
        let Some(output) = self.output else {
            return Ok(());
        };
        let exact = self.settings.exact.is_none_or(|n| n == end.succeeded);
        commit(output, &self.settings, end, exact, cancel)
            .map_err(|e| format!("cannot commit the integrity manifest: {e}"))?;
        if end.complete && !exact {
            return Err(format!(
                "expected {} created objects, but {} succeeded",
                self.settings.exact.unwrap_or_default(),
                end.succeeded
            ));
        }
        Ok(())
    }
}

fn commit(
    output: Output,
    settings: &Settings,
    end: &Outcome,
    exact: bool,
    cancel: &AtomicBool,
) -> Result<(), spt_integrity::Error> {
    let io = |e| spt_integrity::Error::Io("read the finished objects", e);
    let mut rows = output.rows.into_inner().unwrap().finish()?;
    rows.rewind().map_err(io)?;
    let mut rows = Manifest::new(rows)?;
    let dir = directory(&output.path);
    let mut staged = Staged::new(dir)?;
    // A cancelled step still lists its objects, without a completion record.
    let never = AtomicBool::new(false);
    let cancel = if end.complete { cancel } else { &never };
    let (_, source, unique) = sort(|| rows.read(), dir, staged.file(), cancel)?;
    staged.create(&output.path)?;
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
        selected: unique,
        delete_markers: 0,
    };
    Completion::new(
        &output.path,
        settings.run_id,
        Producer::EngineStep,
        &settings.identity.step,
        counts,
    )?
    .publish(&output.path)
}

fn table(step: &Path, name: &str, header: &[&str]) -> io::Result<BufWriter<File>> {
    let mut row = Vec::new();
    write_record(&mut row, header.iter().copied());
    let mut out = BufWriter::new(File::create_new(step.join(name))?);
    out.write_all(&row)?;
    Ok(out)
}

fn performance(
    step: &Path,
    identity: &Identity,
    op: OpType,
    total: Hashing,
    first_request: Option<Duration>,
) -> io::Result<()> {
    let mut out = table(step, PERFORMANCE, &PERFORMANCE_HEADER)?;
    if total.objects > 0 {
        let seconds = total.time.as_secs_f64();
        let decimal = |n: f64| format!("{n:.9}");
        let mean = if seconds > 0.0 {
            decimal(total.bytes as f64 / f64::from(1 << 20) / seconds)
        } else {
            String::new()
        };
        let mut row = Vec::new();
        write_record(
            &mut row,
            [
                &*identity.node,
                &identity.step,
                &identity.driver,
                if op == OpType::Create {
                    "write_prehash"
                } else {
                    "read_verify"
                },
                ALGORITHM,
                &total.objects.to_string(),
                &total.bytes.to_string(),
                &decimal(seconds),
                &mean,
                &first_request
                    .map(|delay| decimal(delay.as_secs_f64()))
                    .unwrap_or_default(),
                // The payload is hashed where it already is in memory.
                "0",
            ],
        );
        out.write_all(&row)?;
    }
    out.flush()
}

/// Response headers that name the object and the request.
#[derive(Default)]
struct Seen {
    version: String,
    request: String,
}

impl Visitor for Seen {
    fn header(&mut self, name: &str, value: &[u8]) {
        let field = if name.eq_ignore_ascii_case("x-amz-version-id") {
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
    content: Observer,
}

impl Visitor for Received {
    fn header(&mut self, name: &str, value: &[u8]) {
        self.seen.header(name, value);
        self.claims.add(name, value);
        if name.eq_ignore_ascii_case("content-length") {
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
            bytes: metadata.size,
            time: start.elapsed(),
        });
        metadata
    }

    fn failed(&self, reason: RequestError) -> Failure {
        self.step.plan.storage_error.get_or_init(|| reason);
        Failure::Storage
    }

    pub async fn create<const ACQUIRED: bool>(
        &self,
        client: &mut Client,
        path: &str,
        payload: &[u8],
        metadata: &Metadata,
    ) -> Result<u64, Failure> {
        let mut seen = Seen::default();
        if let Some(start) = self.evidence.first_hash.get() {
            let first = &self.evidence.first_request;
            first.get_or_init(|| start.elapsed());
        }
        let object = Object {
            path,
            version: "",
            headers: &metadata.headers(),
        };
        let bytes = client
            .request_object::<ACQUIRED>("PUT", object, payload, &mut seen)
            .await
            .map_err(|reason| self.failed(reason))?;
        self.created(path, metadata.size, seen.version)?;
        Ok(bytes)
    }

    /// Record a stored object under the version that the service returned.
    fn created(&self, path: &str, size: u64, version: String) -> Result<(), Failure> {
        let (bucket, key) = path
            .strip_prefix('/')
            .and_then(|path| path.split_once('/'))
            .ok_or_else(|| Failure::Fatal("missing target bucket".into()))?;
        if version.len() > MAX_VERSION {
            return Err(Failure::Fatal(
                "the service returned an invalid object version".into(),
            ));
        }
        self.evidence.succeeded(&Record {
            bucket: bucket.into(),
            key: key.into(),
            size,
            version,
        })
    }

    pub async fn read<const ACQUIRED: bool>(
        &mut self,
        client: &mut Client,
        path: &str,
        record: &Record,
    ) -> Result<u64, Failure> {
        let mut received = Received::default();
        let object = Object {
            path,
            version: &record.version,
            headers: &[],
        };
        let bytes = client
            .request_object::<ACQUIRED>("GET", object, &[], &mut received)
            .await
            .map_err(|reason| self.failed(reason))?;
        let Received {
            seen,
            claims,
            length,
            content,
        } = received;
        let verdict = content.finish(&claims, length);
        self.hashing.add(Hashing {
            objects: 1,
            bytes: verdict.actual.size,
            time: verdict.hashing,
        });
        if verdict.failure.is_some() {
            self.evidence.failed(record, &seen, &verdict)?;
            // The engine records the failed operation right after this.
            self.step.metrics.mark_corrupt(self.shard);
            return Err(Failure::Storage);
        }
        self.evidence.succeeded(record)?;
        Ok(bytes)
    }

    pub async fn delete<const ACQUIRED: bool>(
        &self,
        client: &mut Client,
        path: &str,
        record: &Record,
    ) -> Result<u64, Failure> {
        let object = Object {
            path,
            version: &record.version,
            headers: &[],
        };
        let bytes = client
            .request_object::<ACQUIRED>("DELETE", object, &[], &mut Seen::default())
            .await
            .map_err(|reason| self.failed(reason))?;
        self.evidence.succeeded(record)?;
        Ok(bytes)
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

impl Connection for Lane {
    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let items = &self.plan.items;
        let index = self.plan.row(index);
        let client = &mut self.client;
        let bytes = if self.plan.op == OpType::Create {
            items.path(index, &mut self.path).map_err(Failure::Fatal)?;
            let payload = items
                .payload(index, &self.path, &mut self.scratch)
                .map_err(Failure::Fatal)?;
            let metadata = self.checker.describe(payload);
            self.checker
                .create::<false>(client, &self.path, payload, &metadata)
                .await?
        } else {
            let record = items.record(index).map_err(Failure::Fatal)?;
            record.path(&mut self.path);
            if self.plan.op == OpType::Read {
                self.checker
                    .read::<false>(client, &self.path, &record)
                    .await?
            } else {
                self.checker
                    .delete::<false>(client, &self.path, &record)
                    .await?
            }
        };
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
        self.step.record(shard, duration, result);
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
