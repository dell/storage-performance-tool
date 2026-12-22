use super::{Probe, Verify, argument, failure};
use spt_build_info::{EngineBuildInfo, RecordStatus};
use spt_orchestrator::{Payload, Platform, SshHost, WorkerImage};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::task::JoinSet;

mod cache;
const PARALLEL: usize = 4;
type Result<T> = std::result::Result<T, &'static str>;

pub(super) fn probe(options: &Verify) -> std::result::Result<Vec<Probe>, (u8, String)> {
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
    let runtime = crate::control()?;
    let results = runtime.block_on(async {
        let mut tasks = JoinSet::new();
        let result = tokio::select! {
            biased;
            _ = crate::signal() => Err("verification interrupted"),
            outcome = probe_all(options, hosts, &mut tasks) => outcome,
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
        return Err("local verification requires Linux x86-64 or arm64");
    }
    if development && local.is_none() {
        return Err("remote verification from this platform requires a release controller");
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

async fn probe_all(
    options: &Verify,
    hosts: Vec<Option<SshHost>>,
    tasks: &mut JoinSet<(usize, Probe)>,
) -> Result<Vec<Probe>> {
    let controller = crate::build();
    if controller.status() != RecordStatus::Complete {
        return Err("verification requires a complete native controller build record");
    }
    let local = hosts.iter().any(Option::is_none);
    let remote = hosts.iter().any(Option::is_some);
    let mut pending = hosts.into_iter().enumerate().peekable();
    let mut results = vec![Err("worker probe did not finish"); options.hosts.len()];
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
            let slice = options.slice.clone();
            let dir = options.directory.clone();
            tasks.spawn(async move {
                let result = probe_one(host, &image, dir.as_deref(), slice.as_deref()).await;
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

async fn probe_one(
    host: Option<SshHost>,
    image: &Image,
    dir: Option<&str>,
    slice: Option<&str>,
) -> Probe {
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
    worker.heartbeat().await?;
    worker.cancel(Duration::from_secs(35)).await?;
    Ok(source)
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
