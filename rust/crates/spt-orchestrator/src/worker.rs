//! Linux worker side of the launch protocol. No controller subprocesses.
use crate::launch::{CONTACT_LIMIT, Result, STARTUP};
use spt_build_info::EngineBuildInfo;
use std::time::Duration;
use tokio::time::timeout;

/// Check the worker without reading the key, changing process state or
/// requesting placement. Recheck the actual process after any re-exec.
pub fn check_worker_session(build: &EngineBuildInfo) -> Result<crate::Platform> {
    use rustix::fs::{FileType, OFlags, fcntl_getfl, fstat};
    use rustix::process::{getpgrp, getpid, getsid};
    use std::{io, os::fd::AsFd};

    let platform = crate::Platform::current()?;
    if getpid() != getpgrp() || getsid(None).ok() != Some(getpid()) {
        return Err("worker requires a dedicated session");
    }
    // A read-write FIFO or the same pipe on both ends masks launch EOF.
    fn pipe(fd: impl AsFd, mode: OFlags) -> Result<rustix::fs::Stat> {
        const INVALID: &str = "worker requires one-way launch and reply pipes";
        let flags = fcntl_getfl(&fd).map_err(|_| INVALID)?;
        let stat = fstat(fd).map_err(|_| INVALID)?;
        if flags & (OFlags::RWMODE | OFlags::PATH) != mode
            || FileType::from_raw_mode(stat.st_mode) != FileType::Fifo
        {
            return Err(INVALID);
        }
        Ok(stat)
    }
    let input = pipe(io::stdin(), OFlags::RDONLY)?;
    let output = pipe(io::stdout(), OFlags::WRONLY)?;
    if (input.st_dev, input.st_ino) == (output.st_dev, output.st_ino) {
        return Err("worker requires separate launch and reply pipes");
    }
    if !crate::payload::complete(build) || !platform.accepts(&build.target) {
        return Err("worker requires a complete native build for this platform");
    }
    Ok(platform)
}

/// Entry point for a dedicated Linux worker process. The launcher must
/// establish a new session with exclusive pipes and no pseudo-terminal.
/// Reserve stdout for the protocol from process start, including before this call.
/// Redirects all three process-wide standard streams before admission.
pub async fn serve_session<F, Fut>(
    build: EngineBuildInfo,
    lease: Duration,
    drain: Duration,
    interrupt: impl Future<Output = ()>,
    on_open: F,
) -> Result<spt_cluster::session::Stop>
where
    F: FnOnce(std::sync::Arc<std::sync::atomic::AtomicBool>, spt_cluster::session::Steps) -> Fut
        + Send
        + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    use crate::Payload;
    use rustix::stdio::{dup2_stderr, dup2_stdin, dup2_stdout};
    use spt_cluster::session::Worker;
    use std::{io, os::fd::AsFd};
    use tokio::{
        io::AsyncWriteExt,
        net::unix::pipe::{Receiver, Sender},
    };

    tokio::pin!(interrupt);
    let startup = async {
        let platform = check_worker_session(&build)?;
        let input = io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .and_then(Receiver::from_owned_fd)
            .map_err(|_| "worker requires a launch pipe")?;
        let mut output = io::stdout()
            .as_fd()
            .try_clone_to_owned()
            .and_then(Sender::from_owned_fd)
            .map_err(|_| "worker requires a reply pipe")?;
        // The private duplicates are close-on-exec. Leave no other copies
        // for a child to read, write or hold open past worker shutdown.
        let null = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/null")
            .map_err(|_| "cannot open worker null device")?;
        dup2_stdin(&null)
            .and_then(|()| dup2_stdout(&null))
            .and_then(|()| dup2_stderr(&null))
            .map_err(|_| "cannot isolate worker streams")?;
        drop(null);
        let actual = build.clone();
        let digest = tokio::task::spawn_blocking(move || {
            Payload::current(platform, actual).map(|p| p.sha256())
        })
        .await
        .map_err(|_| "cannot hash running worker")??;
        let worker = timeout(STARTUP, async {
            let failure = "cannot send worker launch reply";
            output
                .write_all(format!("{digest}\n").as_bytes())
                .await
                .map_err(|_| failure)?;
            let (worker, contact) = Worker::bind(input, build, lease).await?;
            let contact = format!(
                "{} {}\n",
                contact.port,
                hex::encode(contact.certificate_der)
            );
            if contact.len() > CONTACT_LIMIT + 1 {
                return Err("oversized worker contact");
            }
            output
                .write_all(contact.as_bytes())
                .await
                .map_err(|_| failure)?;
            Ok(worker)
        })
        .await
        .map_err(|_| "worker startup timed out")??;
        Ok::<_, &'static str>((worker, output))
    };
    let (worker, _output) = tokio::select! {
        biased;
        _ = &mut interrupt => return Err("worker interrupted"),
        result = startup => result?,
    };
    worker.serve_until(drain, interrupt, on_open).await
}
