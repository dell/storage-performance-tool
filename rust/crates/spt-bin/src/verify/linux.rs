use super::{Probe, Verify, argument, failure};
use spt_orchestrator::{Payload, Platform, RemoteWorker, SshHost, WorkerImage, validate_stage_dir};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

const PARALLEL: usize = 4;

pub(super) fn probe(options: &Verify) -> Result<Vec<Probe>, (u8, String)> {
    validate_stage_dir(options.directory.as_deref()).map_err(|e| argument(e.into()))?;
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
        .collect::<Result<Vec<_>, _>>()?;
    crate::control()?
        .block_on(probe_all(options, hosts))
        .map_err(|e| failure(e.into()))
}

async fn probe_all(
    options: &Verify,
    hosts: Vec<Option<SshHost>>,
) -> Result<Vec<Probe>, &'static str> {
    let remote = hosts.iter().any(Option::is_some);
    let stop = crate::signal();
    tokio::pin!(stop);
    let (digest, image) = tokio::select! {
        biased;
        _ = &mut stop => return Err("verification interrupted"),
        result = tokio::task::spawn_blocking(move || {
            let payload = Payload::current(Platform::current()?, crate::build())?;
            let digest = payload.sha256();
            let image = remote.then(|| WorkerImage::new(payload).map(Arc::new)).transpose()?;
            Ok::<_, &'static str>((digest, image))
        }) => result.map_err(|_| "worker image preparation failed")??,
    };

    // Keep only a bounded number of transfers and live sessions. Each
    // probe closes its own worker before its slot can be reused.
    let mut pending = hosts.into_iter().enumerate();
    let mut results = vec![Err("worker probe did not finish"); options.hosts.len()];
    let mut tasks = JoinSet::new();
    loop {
        while tasks.len() < PARALLEL {
            let Some((index, host)) = pending.next() else {
                break;
            };
            let image = image.clone();
            let digest = digest.clone();
            let slice = options.slice.clone();
            let dir = options.directory.clone();
            tasks.spawn(async move {
                let result = probe_one(
                    host,
                    image.as_deref(),
                    &digest,
                    dir.as_deref(),
                    slice.as_deref(),
                )
                .await;
                (index, result)
            });
        }
        tokio::select! {
            biased;
            _ = &mut stop => {
                tasks.shutdown().await;
                return Err("verification interrupted");
            },
            next = tasks.join_next() => match next {
                None => break,
                Some(Ok((index, result))) => results[index] = result,
                Some(Err(_)) => {
                    tasks.shutdown().await;
                    return Err("worker probe failed");
                }
            }
        }
    }
    Ok(results)
}

async fn probe_one(
    host: Option<SshHost>,
    image: Option<&WorkerImage>,
    digest: &str,
    dir: Option<&str>,
    slice: Option<&str>,
) -> Probe {
    let entry = crate::build();
    let (mut worker, source) = if let Some(host) = host {
        let image = image.ok_or("missing worker image")?;
        let staged = host.stage(image, dir).await?;
        let source = if staged.preinstalled() {
            "preinstalled"
        } else {
            "uploaded"
        };
        (staged.launch_with_slice(&entry, slice).await?, source)
    } else {
        (
            RemoteWorker::local(&entry, digest, slice).await?,
            "current executable",
        )
    };
    worker.heartbeat().await?;
    worker.cancel(Duration::from_secs(35)).await?;
    Ok(source)
}
