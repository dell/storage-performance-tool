//! The buckets that a step uses. All of them are checked before it starts, and
//! a missing one is created if the step writes to it.
mod versions;
use super::mixed;
use crate::artifacts;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use spt_core::{
    OpType, StepKind,
    buckets::{self, Buckets},
    redaction::is_disruptive,
};
use spt_data::{BucketSet, Items};
use spt_driver_s3::{Client, MAX_BUCKET, RequestError};
use spt_metrics::native::MetricsConfig;
use std::{
    collections::HashSet,
    fmt,
    future::Future,
    io,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use versions::{State, UNSAID};

/// How long one request may take.
const REQUEST: Duration = Duration::from_secs(30);

/// Refuse a set of several buckets if the step has nothing to spread over it,
/// or could not do so. As in v5, nothing of this applies to one bucket.
pub(crate) fn validate(v: &Value, op: OpType, kind: StepKind) -> Result<(), String> {
    let input = v.pointer("/item/input/path").and_then(Value::as_str);
    if spt_core::uses_s3(v) && input.is_some_and(buckets::is_dynamic) {
        return Err("the bucket segment of item.input.path must be static: expressions cannot name a bucket".into());
    }
    let set = BucketSet::parse(v)?;
    if !set.has_several() {
        return Ok(());
    }
    let setting = set.setting();
    let text = |path: &str| v.pointer(path).and_then(Value::as_str).unwrap_or_default();
    let driver = text("/storage/driver/type");
    if !spt_core::uses_s3(v) {
        return Err(format!(
            "{setting} requires the s3, s3-rdma or s3-aws storage driver, not \"{driver}\""
        ));
    }
    if spt_core::has_users(v) {
        return Err(format!(
            "{setting} cannot be combined with storage.auth.file: every bucket uses storage.auth.uid and storage.auth.secret"
        ));
    }
    if op == OpType::List {
        return Err(format!(
            "{setting} cannot be combined with LIST, which lists a single bucket"
        ));
    }
    let item = text("/item/type").to_ascii_lowercase();
    if item != "data" {
        return Err(format!("{setting} requires item.type data, not {item}"));
    }
    let mixed = kind == StepKind::Mixed;
    let (path, file) = (text("/item/input/path"), text("/item/input/file"));
    if mixed && !path.is_empty() {
        return Err(format!(
            "{setting} cannot be combined with item.input.path in a mixed step: its PUTs would copy from that path instead of writing new objects"
        ));
    }
    if mixed || op != OpType::Create {
        return Ok(());
    }
    if !path.is_empty() {
        return Err(format!(
            "{setting} cannot be combined with item.input.path in a CREATE step, which would copy objects instead of writing new ones"
        ));
    }
    if !file.is_empty() {
        let scope = if set.is_listed() {
            "the bucket list"
        } else {
            "the bucket count"
        };
        return Err(format!(
            "{setting} cannot be combined with item.input.file in a CREATE step: {scope} applies only to newly generated objects"
        ));
    }
    Ok(())
}

/// Of several buckets, measure each one too, unless the settings say no.
pub(crate) fn measure(metrics: MetricsConfig, v: &Value) -> Result<MetricsConfig, String> {
    let wanted = match v.pointer("/output/metrics/bucket/enabled") {
        None | Some(Value::Null) => true,
        Some(value) => value
            .as_bool()
            .ok_or("output.metrics.bucket.enabled must be true or false")?,
    };
    if !wanted {
        return Ok(metrics);
    }
    Ok(metrics.with_buckets(BucketSet::parse(v)?.members(v)?))
}

/// Whether there is room for that, in `loads` with so many shards.
pub(crate) fn afford<'a>(
    loads: impl Iterator<Item = (&'a MetricsConfig, usize)>,
) -> Result<(), String> {
    let needs = loads.map(|(metrics, shards)| metrics.bucket_memory(shards));
    let (bytes, meters) = needs.fold((0, 0), |(a, b), (bytes, meters)| (a + bytes, b + meters));
    if bytes == 0 {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    {
        let host = spt_nic::linux::capacity()?;
        let limit = host.cgroup_limit_bytes.unwrap_or(u64::MAX);
        fits(bytes as u64, meters, host.mem_total_bytes.min(limit))
    }
    // The memory of another system is not known here.
    #[cfg(not(target_os = "linux"))]
    {
        let _ = meters;
        Ok(())
    }
}

#[cfg(any(test, target_os = "linux"))]
fn fits(bytes: u64, meters: usize, memory: u64) -> Result<(), String> {
    /// In percent.
    const MOST: u64 = 40;
    if bytes / MOST <= memory / 100 {
        return Ok(());
    }
    let mib = |bytes| bytes >> 20;
    Err(format!(
        "Bucket metrics for this step need about {} MiB of memory for {meters} meter sets, above {MOST}% of the {} MiB that the engine can use. Rerun with --bucket-metrics=false, or give the engine more memory.",
        mib(bytes),
        mib(memory)
    ))
}

/// A bucket that a step uses.
struct Wanted {
    name: String,
    /// The step creates objects in it, and can create it.
    written: bool,
    /// Only the prefix of new names has it.
    prefix: bool,
}

/// The buckets of a load. Those that it only uses come first.
pub(crate) struct Targets(Vec<Wanted>);

pub(crate) const LATE: &str =
    "the check of the target buckets took longer than load.step.preparation.timeout";

/// Who checks the buckets, and for how long.
pub(crate) struct Errand<'a> {
    pub client: Client,
    /// Whether the step may create a bucket, and this engine is the one to do
    /// it.
    pub create: bool,
    pub first: bool,
    pub deadline: Option<Instant>,
    pub cancel: &'a AtomicBool,
}

impl Errand<'_> {
    /// Whether there is still time for another request.
    fn go_on(&self) -> Result<(), String> {
        if self.cancel.load(Relaxed) {
            return Err("cancelled".into());
        }
        if self.deadline.is_some_and(|end| Instant::now() >= end) {
            return Err(LATE.into());
        }
        Ok(())
    }

    async fn exists(&mut self, path: &str) -> Result<Result<bool, Cause>, String> {
        self.go_on()?;
        Ok(within(self.client.bucket_exists(path)).await)
    }

    async fn create(&mut self, path: &str) -> Result<Result<u64, Cause>, String> {
        self.go_on()?;
        Ok(within(self.client.request_typed("PUT", path, &[])).await)
    }
}

impl Targets {
    /// Of a step with these `items`, and those of a mixed step with its lists.
    pub fn of(items: &Items, op: OpType, mix: Option<&mixed::Mix>) -> Result<Self, String> {
        let own = items.buckets();
        let mut used = Buckets::default();
        let lists = mix.iter().flat_map(|mix| mix.lists());
        let sources = items.source_buckets().filter(|_| op == OpType::Create);
        for found in lists.map(Items::buckets).chain(sources) {
            let others = found.names().iter().filter(|name| !own.has(name));
            others.for_each(|name| used.add(name));
        }
        let wanted = |names: &Buckets, written, prefix| -> Vec<_> {
            let names = names.names().iter().cloned();
            let wanted = |name| Wanted {
                name,
                written,
                prefix,
            };
            names.map(wanted).collect()
        };
        let mut all = wanted(&used, false, false);
        let (creates, kept) = (op == OpType::Create, items.keep_places());
        let prefix = creates && kept && items.is_generated();
        all.extend(wanted(&own, creates && !kept, prefix));
        if all.iter().any(|bucket| bucket.name.is_empty()) {
            return Err("missing target bucket".into());
        }
        if let Some(bucket) = all.iter().find(|b| matches!(&*b.name, "." | "..")) {
            let name = &bucket.name;
            return Err(format!("the target bucket cannot be \"{name}\""));
        }
        if all.iter().any(|bucket| bucket.name.len() > MAX_BUCKET) {
            return Err(format!(
                "the name of a target bucket is longer than {MAX_BUCKET} bytes"
            ));
        }
        Ok(Self(all))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The names of those in which the load creates objects.
    pub fn written(&self) -> impl Iterator<Item = &str> {
        let written = self.0.iter().filter(|bucket| bucket.written);
        written.map(|bucket| &*bucket.name)
    }

    /// Have all of them keep the versions of their objects, except for those
    /// that the report has already. It gets what they say, and also what was
    /// done if this does not come to its end.
    pub async fn adjust(&self, mut errand: Errand<'_>, report: &mut Report) -> Result<(), String> {
        for Wanted { name, .. } in &self.0 {
            if report.versions.iter().all(|(other, _)| other != name) {
                let path = format!("/{name}");
                let found = State::find(&mut errand, &path).await?;
                let never = found.is_none();
                let state = found.unwrap_or(State::Asked(None));
                report.versions.push((name.clone(), state));
                if never {
                    let state = State::change(&mut errand, &path).await;
                    report.versions.last_mut().expect("its state").1 = state;
                }
            }
        }
        Ok(())
    }

    /// The same buckets again, after [Self::apart].
    pub fn join(&mut self, others: Self) {
        self.0.splice(..0, others.0);
    }

    /// Those that are not in `others`, which stay here.
    pub fn apart(&mut self, others: &HashSet<String>) -> Self {
        let all = std::mem::take(&mut self.0);
        let (stay, go) = (all.into_iter()).partition(|bucket| others.contains(&bucket.name));
        self.0 = stay;
        Self(go)
    }

    pub async fn check(&self, mut errand: Errand<'_>) -> Result<Report, String> {
        let mut report = Report::default();
        for bucket in &self.0 {
            let Wanted { name, written, .. } = bucket;
            let path = format!("/{name}");
            let problem = match errand.exists(&path).await? {
                Ok(true) => {
                    report.found.push((name.clone(), false));
                    continue;
                }
                Ok(false) if bucket.prefix => Problem::Unnamed,
                Ok(false) if !written => Problem::Missing,
                Ok(false) if !errand.first => Problem::Unseen,
                Ok(false) if !errand.create => Problem::Barred,
                Ok(false) => match errand.create(&path).await? {
                    Ok(_) => {
                        report.found.push((name.clone(), true));
                        continue;
                    }
                    // Another client may have created it since. Never send the
                    // request again, and look only once.
                    Err(create) => match errand.exists(&path).await? {
                        Ok(true) => {
                            report.found.push((name.clone(), false));
                            continue;
                        }
                        Ok(false) => Problem::Uncreated(create, Cause::Http(404)),
                        Err(check) => Problem::Uncreated(create, check),
                    },
                },
                Err(cause) => Problem::Closed(cause),
            };
            report.refusal = Some(Refusal {
                bucket: name.clone(),
                problem,
            });
            break;
        }
        Ok(report)
    }
}

async fn within<T>(request: impl Future<Output = Result<T, RequestError>>) -> Result<T, Cause> {
    match tokio::time::timeout(REQUEST, request).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(RequestError::Http(status))) => Err(Cause::Http(status)),
        Ok(Err(RequestError::Expression(_))) => Err(Cause::Unsent),
        Ok(Err(_)) => Err(Cause::Unreachable),
        Err(_) => Err(Cause::Late),
    }
}

const UNSENT: &str = "a header or argument with an expression cannot be sent";

/// Why a request about a bucket failed. It says nothing about the endpoint or
/// its answer, as v5 does not either.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Cause {
    Http(u16),
    Late,
    Unreachable,
    /// A header or argument of the request could not be sent, so nothing was.
    Unsent,
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(404) => f.write_str("not found"),
            Self::Http(status) => write!(f, "HTTP {status}"),
            Self::Late => write!(f, "timed out after {} s", REQUEST.as_secs()),
            Self::Unreachable => f.write_str("connection failed"),
            Self::Unsent => f.write_str(UNSENT),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Problem {
    Closed(Cause),
    /// The step only uses existing objects.
    Missing,
    /// The settings have no path for the new objects.
    Unnamed,
    /// The step may not create a bucket.
    Barred,
    /// Another engine has just found or created it.
    Unseen,
    /// It could not be created, and then not be found.
    Uncreated(Cause, Cause),
}

/// Why a step cannot start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Refusal {
    bucket: String,
    problem: Problem,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { bucket, problem } = self;
        match problem {
            Problem::Closed(cause) => {
                write!(f, "target bucket \"{bucket}\" is not accessible ({cause})")
            }
            Problem::Missing => write!(
                f,
                "target bucket \"{bucket}\" does not exist; this step uses existing objects only and never creates a bucket"
            ),
            Problem::Unnamed => write!(
                f,
                "target bucket \"{bucket}\" does not exist; it comes from item.naming.prefix, and a step only creates one that item.output.path names"
            ),
            Problem::Barred => write!(
                f,
                "target bucket \"{bucket}\" does not exist and target-bucket provisioning is disabled (--provision-target-bucket=false, storage.targetBucket.provision: false)"
            ),
            Problem::Unseen => write!(
                f,
                "target bucket \"{bucket}\" does not exist for this worker, although the entry node has found or created it"
            ),
            Problem::Uncreated(create, check) => write!(
                f,
                "failed to create target bucket \"{bucket}\" ({create}); it is still not accessible ({check})"
            ),
        }
    }
}

/// What the check of all buckets has found.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Report {
    /// Each bucket that is there now, and whether this step has created it.
    found: Vec<(String, bool)>,
    /// What each of them says of versions, if the step works with these.
    #[serde(default)]
    versions: Vec<(String, State)>,
    /// A worker may have changed others, and could not say so.
    #[serde(default)]
    unsaid: bool,
    /// What ended the check.
    pub refusal: Option<Refusal>,
    /// Why a worker could not even prepare the step.
    #[serde(default)]
    pub reason: Option<String>,
}

impl Report {
    /// How long a [Report::reason] can be.
    const REASON: usize = 1 << 10;

    /// There is no step for this reason.
    pub fn rejection(reason: String) -> Self {
        Self {
            reason: Some(reason).filter(|reason| reason.len() <= Self::REASON),
            ..Self::default()
        }
    }

    pub fn why(&self) -> Option<String> {
        let refusal = self.refusal.as_ref().map(Refusal::to_string);
        refusal.or_else(|| self.reason.clone())
    }

    /// What the check of another load has found, after this one.
    pub fn add(&mut self, other: Self) {
        self.found.extend(other.found);
        self.versions.extend(other.versions);
        self.refusal = self.refusal.take().or(other.refusal);
    }

    /// For the controller, which has to know why there is no step even if the
    /// names of all buckets are too much.
    pub fn encode(mut self, limit: usize) -> Vec<u8> {
        let encoded = serde_json::to_vec(&self).unwrap_or_default();
        if encoded.len() <= limit {
            return encoded;
        }
        self.found.clear();
        self.unsaid |= !self.versions.is_empty();
        self.versions.clear();
        serde_json::to_vec(&self).unwrap_or_default()
    }

    pub fn decode(report: &[u8]) -> Option<Self> {
        let report: Self = serde_json::from_slice(report).ok()?;
        if let Some(reason) = &report.reason
            && (reason.len() > Self::REASON
                || reason.trim().is_empty()
                || reason.contains(is_disruptive))
        {
            return None;
        }
        let found = report.found.iter().map(|(name, _)| name);
        let refused = report.refusal.iter().map(|refusal| &refusal.bucket);
        let asked = report.versions.iter().map(|(name, _)| name);
        if !report.versions.iter().all(|(_, state)| state.is_safe()) {
            return None;
        }
        found
            .chain(refused)
            .chain(asked)
            .all(|name| (1..=MAX_BUCKET).contains(&name.len()) && !name.contains(is_disruptive))
            .then_some(report)
    }

    /// Say in the log of the step which buckets it has. As in v5, a run names
    /// each of them only once.
    pub fn note(&self, dir: &Path, id: &str, run: &Value) -> Result<(), String> {
        static TOLD: Mutex<Option<(String, HashSet<String>)>> = Mutex::new(None);
        let run = run.to_string();
        let mut told = TOLD.lock().unwrap();
        if told.as_ref().is_none_or(|(other, _)| *other != run) {
            *told = None;
        }
        let (_, told) = told.get_or_insert_with(|| (run, HashSet::new()));
        let new = self
            .found
            .iter()
            .filter(|(name, _)| told.insert(name.clone()));
        let lines = new.map(|(name, created)| {
            let what = if *created {
                "created"
            } else {
                "using existing"
            };
            ("INFO", format!("{id}: {what} target bucket \"{name}\""))
        });
        artifacts::log(dir, "messages.log", "TargetBucketProvisioning", lines)
            .and_then(|()| self.note_versions(dir, id))
            .map_err(|_| "cannot write the notes of the step".into())
    }

    /// As in v5, each step says this, and its warnings are beside its errors.
    fn note_versions(&self, dir: &Path, id: &str) -> io::Result<()> {
        let notes = self.versions.iter().map(|(name, state)| state.note(name));
        let unsaid = self.unsaid.then_some(("WARN", UNSAID.into()));
        let notes = notes.chain(unsaid);
        let notes = notes.map(|(level, text)| (level, format!("{id}: {text}")));
        let (good, bad): (Vec<_>, Vec<_>) = notes.partition(|(level, _)| *level == "INFO");
        for (name, lines) in [("messages.log", good), ("errors.log", bad)] {
            if !lines.is_empty() {
                artifacts::log(dir, name, "BucketVersioningNotice", lines)?;
            }
        }
        Ok(())
    }

    /// What another worker of the same step says of the versions in buckets,
    /// if anybody knows that.
    pub fn add_versions(&mut self, other: Option<Self>) {
        let Some(other) = other else {
            self.unsaid = true;
            return;
        };
        self.unsaid |= other.unsaid;
        for (name, state) in other.versions {
            match self.versions.iter_mut().find(|(known, _)| *known == name) {
                Some((_, known)) => known.join(state),
                None => self.versions.push((name, state)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;

    #[test]
    fn bucket_metrics_get_a_part_of_the_memory() {
        let gib = 1 << 30;
        assert_eq!(fits(0, 0, gib), Ok(()));
        assert_eq!(fits(4 * gib, 9, 10 * gib), Ok(()));
        let refused = fits(4 * gib + (1 << 20), 1001, 10 * gib).unwrap_err();
        for part in [
            "4097 MiB",
            "1001 meter sets",
            "40% of the 10240 MiB",
            "--bucket-metrics=false",
        ] {
            assert!(refused.contains(part), "{refused}");
        }
        // No sum is too large for it.
        assert!(fits(u64::MAX, 1, u64::MAX / 2).is_err());
    }

    #[test]
    fn nobody_forgets_that_a_bucket_may_have_changed() {
        let said = |name: &str, state| Report {
            versions: vec![(name.into(), state)],
            ..Report::default()
        };
        let log = |report: &Report| {
            let dir = tempfile::tempdir().unwrap();
            for name in ["messages.log", "errors.log"] {
                File::create(dir.path().join(name)).unwrap();
            }
            report.note_versions(dir.path(), "step").unwrap();
            std::fs::read_to_string(dir.path().join("errors.log")).unwrap()
        };
        let mut all = said("a", State::Enabled);
        all.add_versions(Some(said("b", State::Enabled)));
        assert_eq!((all.versions.len(), log(&all)), (2, String::new()));
        // A lost worker said nothing.
        let mut one = all.clone();
        one.add_versions(None);
        assert!(log(&one).contains(UNSAID));
        // This one has too many names.
        let decoded = Report::decode(&said("c", State::Started).encode(60)).unwrap();
        assert!(decoded.versions.is_empty());
        all.add_versions(Some(decoded));
        assert!(log(&all).contains(UNSAID));
    }

    #[test]
    fn a_report_of_a_worker_cannot_disturb_the_log() {
        let read =
            |report: serde_json::Value| Report::decode(&serde_json::to_vec(&report).unwrap());
        let reason = |text: &str| {
            let report = Report::rejection(text.into()).encode(1 << 20);
            Report::decode(&report).and_then(|report| report.why())
        };
        assert_eq!(reason("no such file: ä").unwrap(), "no such file: ä");
        for text in [
            "",
            " \t",
            "a\nb",
            "\x1b[2J",
            "a\u{2028}b",
            "a\u{202e}b",
            "a\u{200f}",
        ] {
            assert_eq!(reason(text), None, "{text:?}");
        }
        for (name, good) in [("b", true), ("", false), ("b\u{2029}", false)] {
            let report = Report {
                found: vec![(name.into(), true)],
                ..Report::default()
            };
            assert_eq!(
                read(serde_json::to_value(report).unwrap()).is_some(),
                good,
                "{name:?}"
            );
        }
    }
}
