//! The buckets that a step uses. All of them are checked before it starts, and
//! a missing one is created if the step writes to it.
use super::mixed;
use crate::artifacts;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use spt_core::{OpType, StepKind, buckets::Buckets};
use spt_data::{BucketSet, Items};
use spt_driver_s3::{Client, MAX_BUCKET, RequestError};
use spt_metrics::native::MetricsConfig;
use std::{
    collections::HashSet,
    fmt,
    future::Future,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// How long one request may take.
const REQUEST: Duration = Duration::from_secs(30);

/// Refuse a set of several buckets if the step has nothing to spread over it,
/// or could not do so. As in v5, nothing of this applies to one bucket.
pub(crate) fn validate(v: &Value, op: OpType, kind: StepKind) -> Result<(), String> {
    let set = BucketSet::parse(v)?;
    if !set.has_several() {
        return Ok(());
    }
    let setting = set.setting();
    let text = |path: &str| v.pointer(path).and_then(Value::as_str).unwrap_or_default();
    let driver = text("/storage/driver/type");
    if !spt_core::uses_s3(v) {
        return Err(format!(
            "{setting} requires the s3 or s3-rdma storage driver, not \"{driver}\""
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
    /// The step creates objects in it.
    written: bool,
}

/// The buckets of a step. Those that it only uses come first, so that nothing
/// is created if one of them is missing.
pub(crate) struct Targets(Vec<Wanted>);

impl Targets {
    /// Of a step with these `items`, and those of a mixed step with its lists.
    pub fn of(items: &Items, op: OpType, mix: Option<&mixed::Mix>) -> Result<Self, String> {
        let own = items.buckets();
        let mut used = Buckets::default();
        for list in mix.iter().flat_map(|mix| mix.lists()) {
            let found = list.buckets();
            let others = found.names().iter().filter(|name| !own.has(name));
            others.for_each(|name| used.add(name));
        }
        let wanted = |names: &Buckets, written| -> Vec<_> {
            let names = names.names().iter().cloned();
            names.map(|name| Wanted { name, written }).collect()
        };
        let mut all = wanted(&used, false);
        all.extend(wanted(&own, op == OpType::Create));
        if all.iter().any(|bucket| bucket.name.is_empty()) {
            return Err("missing target bucket".into());
        }
        if all.iter().any(|bucket| bucket.name.len() > MAX_BUCKET) {
            return Err(format!(
                "the name of a target bucket is longer than {MAX_BUCKET} bytes"
            ));
        }
        Ok(Self(all))
    }

    /// Check all of them with `client`. `create` says whether the step may
    /// create one, and `first` whether this engine is the one to do it.
    pub async fn check(
        &self,
        client: &mut Client,
        [create, first]: [bool; 2],
        deadline: Option<Instant>,
        cancel: &AtomicBool,
    ) -> Result<Report, String> {
        let mut report = Report::default();
        for Wanted { name, written } in &self.0 {
            if cancel.load(Relaxed) {
                return Err("cancelled".into());
            }
            if deadline.is_some_and(|end| Instant::now() >= end) {
                return Err("NIC preparation timed out".into());
            }
            let path = format!("/{name}");
            let problem = match within(client.bucket_exists(&path)).await {
                Ok(true) => {
                    report.found.push((name.clone(), false));
                    continue;
                }
                Ok(false) if !written => Problem::Missing,
                Ok(false) if !first => Problem::Unseen,
                Ok(false) if !create => Problem::Barred,
                Ok(false) => match within(client.request_typed("PUT", &path, &[])).await {
                    Ok(_) => {
                        report.found.push((name.clone(), true));
                        continue;
                    }
                    // Another client may have created it since. Never send the
                    // request again, and look only once.
                    Err(create) => match within(client.bucket_exists(&path)).await {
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
        Ok(Err(_)) => Err(Cause::Unreachable),
        Err(_) => Err(Cause::Late),
    }
}

/// Why a request about a bucket failed. It says nothing about the endpoint or
/// its answer, as v5 does not either.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Cause {
    Http(u16),
    Late,
    Unreachable,
}

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(404) => f.write_str("not found"),
            Self::Http(status) => write!(f, "HTTP {status}"),
            Self::Late => write!(f, "timed out after {} s", REQUEST.as_secs()),
            Self::Unreachable => f.write_str("connection failed"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Problem {
    Closed(Cause),
    /// The step only uses existing objects.
    Missing,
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
    /// What ended the check.
    pub refusal: Option<Refusal>,
}

impl Report {
    /// What the check of another load has found, after this one.
    pub fn add(&mut self, other: Self) {
        self.found.extend(other.found);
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
        serde_json::to_vec(&self).unwrap_or_default()
    }

    pub fn decode(report: &[u8]) -> Option<Self> {
        let report: Self = serde_json::from_slice(report).ok()?;
        let found = report.found.iter().map(|(name, _)| name);
        let refused = report.refusal.iter().map(|refusal| &refusal.bucket);
        found
            .chain(refused)
            .all(|name| (1..=MAX_BUCKET).contains(&name.len()) && !name.contains(char::is_control))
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
            .map_err(|_| "cannot write the notes of the step".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
