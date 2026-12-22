//! Shared staged worker admission for verification and distributed runs.
use super::{argument, failure};
use spt_build_info::{EngineBuildInfo, RecordStatus};
use spt_cli::verify::Verify;
use spt_cluster::{
    fleet::Member,
    session::{Controller, InspectNics},
};
use spt_orchestrator::{Payload, Platform, RemoteWorker, SshHost, WorkerImage};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::task::JoinSet;

mod cache;
const PARALLEL: usize = 4;
type Result<T> = std::result::Result<T, &'static str>;

fn destinations(options: &Verify) -> std::result::Result<Vec<Option<SshHost>>, (u8, String)> {
    let hosts = options
        .hosts
        .iter()
        .map(|host| {
            if host.local {
                Ok(None)
            } else {
                SshHost::new(&host.label, options.config.clone())
                    .map(Some)
                    .map_err(|e| argument(e.into()))
            }
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(hosts)
}

pub(super) struct Probe {
    pub source: &'static str,
    pub passed: bool,
    pub details: String,
}

pub(super) fn probe(options: &Verify) -> std::result::Result<Vec<Result<Probe>>, (u8, String)> {
    let hosts = destinations(options)?;
    let preview = &options.preview;
    let requests = Arc::new(
        preview
            .interfaces
            .iter()
            .enumerate()
            .map(|(index, interfaces)| {
                let endpoints = if interfaces.is_empty() {
                    vec![]
                } else if preview.slice {
                    spt_cluster::endpoint_slice(&preview.endpoints, hosts.len(), index).to_vec()
                } else {
                    preview.endpoints.clone()
                };
                let request = InspectNics {
                    interfaces: interfaces.clone(),
                    endpoints,
                    rdma: preview.pools.rdma() && !interfaces.is_empty(),
                    capacity: preview.pools.requested(),
                };
                Controller::check_inspection(&request).map_err(|e| argument(e.into()))?;
                Ok(request)
            })
            .collect::<std::result::Result<Vec<_>, (u8, String)>>()?,
    );
    let threads = preview.threads;
    let pools = Arc::new(super::verify::pools::Preview::new(&preview.pools, threads));
    let inventory = Arc::new(super::verify::pools::Preview::default());
    let has_policy = preview.has_interface_policy;
    let runtime = crate::control()?;
    let results = runtime.block_on(async {
        let mut tasks = JoinSet::new();
        let result = tokio::select! {
            biased;
            _ = crate::signal() => Err("verification interrupted"),
            outcome = admit(options, hosts, &mut tasks, move |index,mut worker, source| {
                let request=requests[index].clone();
                let pools = if has_policy && request.interfaces.is_empty() {
                    inventory.clone()
                } else {
                    pools.clone()
                };
                async move {
                    let build=worker.build().clone();
                    let reply=worker.controller().inspect_nics(request.clone()).await;
                    let closed=worker.close_idle().await;
                    let bytes=reply?;
                    closed?;
                    super::verify::describe(source,&build,&request,&bytes,threads,&pools)
                }
            }) => outcome,
        };
        // Process owners schedule reaping on drop. Finish cancellation
        // while the runtime can still accept that work.
        tasks.shutdown().await;
        result
    });
    // Bound shutdown even when name resolution or local disk I/O stalls.
    runtime.shutdown_timeout(Duration::from_secs(3));
    results.map_err(|e| failure(e.into()))
}

#[cfg(target_os = "linux")]
fn local_platform() -> Option<Platform> {
    Platform::current().ok()
}

#[cfg(not(target_os = "linux"))]
fn local_platform() -> Option<Platform> {
    None
}

// A local participant fixes the platform. Only a release can select an
// executable after asking the remote hosts which platform they run.
fn fixed_platform(
    local: Option<Platform>,
    needs_local: bool,
    development: bool,
) -> Result<Option<Platform>> {
    if needs_local && local.is_none() {
        return Err("local worker launch requires Linux x86-64 or arm64");
    }
    if development && local.is_none() {
        return Err("remote worker launch from this platform requires a release controller");
    }
    Ok(if needs_local || development {
        local
    } else {
        None
    })
}

struct Image {
    #[cfg(target_os = "linux")]
    digest: String,
    upload: Option<WorkerImage>,
    reference: OnceLock<EngineBuildInfo>,
}

impl Image {
    async fn prepare(
        controller: EngineBuildInfo,
        platform: Platform,
        remote: bool,
    ) -> Result<Self> {
        let current = Some(platform) == local_platform();
        let release = if current {
            None
        } else {
            let cache = tokio::task::spawn_blocking(cache::directory)
                .await
                .map_err(|_| "cannot prepare worker cache")?;
            Some(Payload::download(platform, &controller, cache).await?)
        };
        tokio::task::spawn_blocking(move || {
            let (payload, reference) = match release {
                Some(payload) => (payload, OnceLock::new()),
                None => (
                    Payload::current(platform, controller.clone())?,
                    OnceLock::from(controller),
                ),
            };
            Ok(Self {
                #[cfg(target_os = "linux")]
                digest: payload.sha256(),
                upload: remote.then(|| WorkerImage::new(payload)).transpose()?,
                reference,
            })
        })
        .await
        .map_err(|_| "worker image preparation failed")?
    }
}

pub struct Admitted {
    pub member: Member<RemoteWorker>,
    pub build: EngineBuildInfo,
}

pub(super) async fn launch(
    options: &Verify,
    cancelled: &AtomicBool,
) -> std::result::Result<Vec<Result<Admitted>>, (u8, String)> {
    let hosts = destinations(options)?;
    let mut tasks = JoinSet::new();
    let stop = async {
        while !cancelled.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let result = tokio::select! {
        biased;
        _ = stop => Err("worker launch interrupted"),
        result = admit(options, hosts, &mut tasks, |_,worker, _| async move {
            Ok(Admitted {
                build: worker.build().clone(),
                member: Member::new(worker),
            })
        }) => result,
    };
    tasks.shutdown().await;
    result.map_err(|e| failure(e.into()))
}

async fn admit<T: Send + 'static, F: Future<Output = Result<T>> + Send + 'static>(
    options: &Verify,
    hosts: Vec<Option<SshHost>>,
    tasks: &mut JoinSet<(usize, Result<T>)>,
    finish: impl Fn(usize, RemoteWorker, &'static str) -> F + Send + Clone + 'static,
) -> Result<Vec<Result<T>>> {
    let controller = crate::build();
    if controller.status() != RecordStatus::Complete {
        return Err("worker launch requires a complete native controller build record");
    }
    let local = hosts.iter().any(Option::is_none);
    let remote = hosts.iter().any(Option::is_some);
    let mut pending = hosts.into_iter().enumerate().peekable();
    let mut results = Vec::from_iter(
        options
            .hosts
            .iter()
            .map(|_| Err("worker admission did not finish")),
    );
    let platform =
        if let Some(platform) = fixed_platform(local_platform(), local, controller.development)? {
            platform
        } else {
            // Pick one platform deterministically, even when an earlier host is
            // unreachable. The staging channel will check every host again.
            loop {
                let Some((index, Some(host))) = pending.peek() else {
                    return Ok(results);
                };
                match host.platform().await {
                    Ok(platform) => break platform,
                    Err(error) => results[*index] = Err(error),
                }
                pending.next();
            }
        };
    let image = match Image::prepare(controller, platform, remote).await {
        Ok(image) => Arc::new(image),
        Err(error) => {
            for (index, _) in pending {
                results[index] = Err(error);
            }
            return Ok(results);
        }
    };
    loop {
        while tasks.len() < PARALLEL {
            let Some((index, host)) = pending.next() else {
                break;
            };
            let image = image.clone();
            let finish = finish.clone();
            let slice = options.slice.clone();
            let dir = options.directory.clone();
            tasks.spawn(async move {
                let result = match start(host, &image, dir.as_deref(), slice.as_deref()).await {
                    Ok((worker, source)) => finish(index, worker, source).await,
                    Err(e) => Err(e),
                };
                (index, result)
            });
        }
        match tasks.join_next().await {
            None => break,
            Some(Ok((index, result))) => results[index] = result,
            Some(Err(_)) => return Err("worker probe failed"),
        }
    }
    Ok(results)
}

async fn start(
    host: Option<SshHost>,
    image: &Image,
    dir: Option<&str>,
    slice: Option<&str>,
) -> Result<(RemoteWorker, &'static str)> {
    let (mut worker, source) = if let Some(host) = host {
        let upload = image.upload.as_ref().ok_or("missing worker image")?;
        let staged = host.stage(upload, dir).await?;
        let source = if staged.preinstalled() {
            "preinstalled"
        } else {
            "uploaded"
        };
        // The desktop controller is not a Linux engine. Only a staged
        // build verified against the exact payload may set the reference.
        let entry = image.reference.get_or_init(|| staged.build().clone());
        (staged.launch_with_slice(entry, slice).await?, source)
    } else {
        #[cfg(not(target_os = "linux"))]
        return Err("local workers require Linux");
        #[cfg(target_os = "linux")]
        {
            let entry = image.reference.get().ok_or("missing local worker build")?;
            (
                spt_orchestrator::RemoteWorker::local(entry, &image.digest, slice).await?,
                "current executable",
            )
        }
    };
    if let Err(error) = worker.heartbeat().await {
        let _ = worker.close_idle().await;
        return Err(error);
    }
    Ok((worker, source))
}

#[cfg(test)]
#[test]
fn only_remote_release_checks_can_select_a_foreign_platform() {
    for platform in [Platform::LinuxAmd64, Platform::LinuxArm64] {
        let here = Some(platform);
        assert_eq!(fixed_platform(here, false, true), Ok(here));
        assert_eq!(fixed_platform(here, true, true), Ok(here));
        assert_eq!(fixed_platform(here, true, false), Ok(here));
        assert_eq!(fixed_platform(here, false, false), Ok(None));
    }
    assert_eq!(fixed_platform(None, false, false), Ok(None));
    assert!(fixed_platform(None, true, false).is_err());
    assert!(fixed_platform(None, false, true).is_err());
    assert!(fixed_platform(None, true, true).is_err());
}
