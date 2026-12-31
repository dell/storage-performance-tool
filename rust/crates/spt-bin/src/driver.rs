//! One immutable plan per step, one mutable client per lane.
pub(crate) mod integrity;
pub(crate) mod listing;
#[cfg_attr(
    not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )),
    allow(dead_code)
)]
pub(crate) mod paths;
use serde_json::Value;
use spt_api::Publisher;
use spt_core::OpType;
use spt_data::Items;
use spt_driver_s3::{Client, ClientConfig, RequestError};
use spt_engine::{Connection, Failure, Sample, Stop, Workload};
use spt_metrics::native::StepMetrics;
use std::{
    fs::File,
    io::BufWriter,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

pub struct Plan {
    pub items: Items,
    pub shuffle: Option<crate::shuffle::Shuffle>,
    pub op: OpType,
    pub output: Option<Mutex<BufWriter<File>>>,
    pub mock_root: Option<String>,
    pub storage_error: OnceLock<RequestError>,
}

impl Plan {
    /// The item of one operation, after recycling and shuffling.
    #[inline(always)]
    fn row(&self, index: u64) -> u64 {
        let index = self.items.len().map_or(index, |n| index % n);
        self.shuffle
            .as_ref()
            .map_or(index, |order| order.row(index))
    }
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
    pub precondition: bool,
}

pub struct Lane {
    plan: Arc<Plan>,
    client: Option<Client>,
    path: String,
    scratch: Vec<u8>,
}

impl Connection for Lane {
    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        let plan = &self.plan;
        let index = plan.row(index);
        let size = plan
            .items
            .path(index, &mut self.path)
            .map_err(Failure::Fatal)?;
        let sample = if let Some(client) = &mut self.client {
            let (method, data) = match plan.op {
                OpType::Create => (
                    "PUT",
                    plan.items
                        .payload(index, &self.path, &mut self.scratch)
                        .map_err(Failure::Fatal)?,
                ),
                OpType::Read => ("GET", &[] as &[u8]),
                OpType::Delete => ("DELETE", &[] as &[u8]),
                _ => return Err(Failure::Fatal("unsupported operation".into())),
            };
            let bytes = client
                .request_typed(method, &self.path, data)
                .await
                .map_err(|reason| {
                    plan.storage_error.get_or_init(|| reason);
                    Failure::Storage
                })?;
            Sample {
                bytes,
                latency_us: client.latency_us(),
                first_byte_us: Some(client.ttfb_us()),
            }
        } else {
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
            // Java dummy-mock returns the generated item name without the
            // destination. S3 returns the complete object path for handoff.
            let name = plan
                .mock_root
                .as_deref()
                .and_then(|root| self.path.strip_prefix(root))
                .unwrap_or(&self.path);
            plan.items
                .write_row(&mut *output.lock().unwrap(), index, name, size)
                .map_err(|_| Failure::Fatal("cannot persist item handoff".into()))?;
        }
        Ok(sample)
    }
}

impl Step {
    /// One page of a listing counts as what it named.
    fn record_page(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        let Some(sample) = result else {
            return self.record(shard, duration, None);
        };
        let ttfb = sample.first_byte_us.unwrap_or_default();
        self.metrics
            .record_page(shard, duration, sample.latency_us, ttfb);
    }
}

impl Workload for Step {
    type Client = Lane;
    fn connect(&self, _: usize, _: usize) -> Result<Lane, String> {
        Ok(Lane {
            plan: self.plan.clone(),
            client: self.client.as_ref().map(ClientConfig::client),
            path: String::with_capacity(128),
            scratch: Vec::new(),
        })
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        if let Some(sample) = result {
            if let Some(ttfb) = sample.first_byte_us {
                self.metrics.record_with_ttfb(
                    shard,
                    true,
                    sample.bytes,
                    duration,
                    sample.latency_us,
                    ttfb,
                );
            } else {
                self.metrics
                    .record(shard, true, sample.bytes, duration, duration);
            }
        } else {
            self.metrics.record(shard, false, 0, duration, 0);
        }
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
        self.metrics.tick(in_flight, 0);
        if !self.precondition {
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
                (self.publish)(self.metrics.json());
            }
            *last = Instant::now();
        }
        Ok(())
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.metrics.close_window(stop.cause(), in_flight);
    }
}

/// Wait for a few requests outside the step's own threads.
fn control<T>(
    budget: Duration,
    late: &str,
    cancel: &AtomicBool,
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
                while !cancel.load(Relaxed) {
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
    bucket: String,
    checked: bool,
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

/// The bucket of the first item, as a request path.
pub(crate) fn first_bucket(items: &Items) -> Result<String, String> {
    let mut path = String::new();
    items.path(0, &mut path)?;
    Ok(format!("/{}", bucket_name(&path)?))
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
        match v["storage"]["driver"]["type"].as_str() {
            Some("dummy-mock") => return Ok(None),
            _ if s3 && op == OpType::Noop => return Ok(None),
            _ if s3 => {}
            _ => return Err("driver unavailable in the native single-node build".into()),
        }
        if v["storage"]["targetBucket"]["count"] != 1
            || v["storage"]["targetBucket"]["names"]
                .as_array()
                .is_some_and(|a| a.len() > 1)
        {
            return Err("native S3 requires one target bucket".into());
        }
        let route = if paths::requested(v) {
            Route::Planned(paths::Selection::parse(v)?)
        } else {
            Route::Default(ClientConfig::from_config(v)?)
        };
        let create = op == OpType::Create && v["storage"]["targetBucket"]["provision"] == true;
        Ok(Some(Self { route, create }))
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn idle_paths(
        self,
        op: OpType,
        limits: &mut spt_engine::Limits,
        stop: &dyn Fn() -> bool,
    ) -> Result<Option<Arc<paths::Paths>>, crate::StepError> {
        let Route::Planned(selection) = self.route else {
            return Ok(None);
        };
        let (_, paths) = selection.resolve(paths::Work {
            op,
            items: None,
            limits,
            stop,
        })?;
        // The devices opened. An idle slice needs nothing else from them.
        paths.release()?;
        Ok(Some(paths))
    }

    pub fn resolve(
        self,
        op: OpType,
        bucket: String,
        items: &Items,
        limits: &mut spt_engine::Limits,
        stop: &dyn Fn() -> bool,
    ) -> Result<Target, crate::StepError> {
        let (config, paths) = match self.route {
            Route::Default(config) => (config, None),
            Route::Planned(selection) => {
                let (control, paths) = selection.resolve(paths::Work {
                    op,
                    items: Some(items),
                    limits,
                    stop,
                })?;
                (control, Some(paths))
            }
        };
        Ok(Target {
            deadline: None,
            paths,
            config,
            bucket,
            checked: false,
            create: self.create,
        })
    }
}

impl Target {
    pub fn connect(mut self, cancel: &AtomicBool) -> Result<ClientConfig, String> {
        if !self.checked {
            self.check(true, cancel)?;
        }
        Ok(self.config)
    }

    pub fn check(&mut self, provision: bool, cancel: &AtomicBool) -> Result<(), String> {
        let budget = match self.deadline {
            Some(deadline) => deadline
                .checked_duration_since(Instant::now())
                .ok_or("NIC preparation timed out")?,
            None => Duration::from_secs(30),
        }
        .min(Duration::from_secs(30));
        let bucket = self.bucket.as_str();
        let create = provision && self.create;
        control(budget, "target bucket check timed out", cancel, async {
            let mut client = self.config.client();
            if !client.bucket_exists(bucket).await? {
                if !create {
                    return Err("target bucket does not exist".into());
                }
                if cancel.load(Relaxed) {
                    return Err("cancelled".into());
                }
                if self.deadline.is_some_and(|end| Instant::now() >= end) {
                    return Err("NIC preparation timed out".into());
                }
                // Another client may have created the same
                // bucket after our HEAD. Never replay the PUT.
                if let Err(error) = client.request_typed("PUT", bucket, &[]).await
                    && (error != RequestError::Http(409) || !client.bucket_exists(bucket).await?)
                {
                    return Err(format!("S3 PUT returned {error}"));
                }
            }
            Ok(())
        })?;
        if self.deadline.is_some_and(|end| Instant::now() >= end) {
            return Err("NIC preparation timed out".into());
        }
        self.checked = true;
        Ok(())
    }
}
