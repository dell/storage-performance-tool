//! The lifetime pipe and the encrypted RPC stream use distinct SSH channels.
use super::{Channel, ClientProcess, EngineBuildInfo, Result, StagedWorker};
use spt_build_info::{Consistency, assess_native};
use spt_cluster::session::{Contact, Controller, LaunchKey};
use std::time::Duration;
use tokio::time::timeout;

const STARTUP: Duration = Duration::from_secs(30);
const CONTACT_LIMIT: usize = 8192;

impl StagedWorker {
    /// Consume the verified descriptor exactly once. The caller is responsible
    /// for heartbeats and must drop the whole session on ambiguous failure.
    pub async fn launch(self, entry: &EngineBuildInfo) -> Result<RemoteWorker> {
        self.launch_with_slice(entry, None).await
    }

    /// Request placement only on the remote worker. Its digest reply must
    /// follow successful placement, before the controller sends the key.
    pub async fn launch_with_slice(
        self,
        entry: &EngineBuildInfo,
        slice: Option<&str>,
    ) -> Result<RemoteWorker> {
        let action = launch_action(slice)?;
        if assess_native(&[entry.clone(), self.build.clone()]) != Consistency::Consistent {
            return Err("incompatible worker build before launch");
        }
        timeout(STARTUP, self.start(entry, &action))
            .await
            .map_err(|_| "worker launch timed out")?
    }

    async fn start(mut self, entry: &EngineBuildInfo, action: &str) -> Result<RemoteWorker> {
        self.channel.send(action.as_bytes()).await?;
        // Wait until the executable owns stdin. The shell must never see
        // or buffer any bytes belonging to the launch credential.
        if self.channel.line(64).await? != self.digest {
            return Err("running worker executable digest mismatch");
        }
        let key = LaunchKey::send(&mut self.channel.input).await?;
        let contact = parse_contact(&self.channel.line(CONTACT_LIMIT).await?)?;
        let forward = Channel::spawn(self.host.command("ssh").args([
            "-T",
            "-W",
            &format!("127.0.0.1:{}", contact.port),
            "--",
            &self.host.destination,
        ]))?;
        let stream = tokio::io::join(forward.output, forward.input);
        let control = Controller::open_over(&contact, key, entry, stream).await?;
        Ok(RemoteWorker {
            control,
            process: self.channel,
            _forward: forward.child,
        })
    }
}

fn launch_action(slice: Option<&str>) -> Result<String> {
    match slice {
        None => Ok("launch\n".into()),
        Some(name) => {
            spt_core::validate_system_slice(name)?;
            Ok(format!("launch {name}\n"))
        }
    }
}

fn parse_contact(line: &str) -> Result<Contact> {
    const INVALID: &str = "invalid worker launch contact";
    let (port, certificate) = line.split_once(' ').ok_or(INVALID)?;
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(INVALID);
    }
    let port = port.parse::<u16>().map_err(|_| INVALID)?;
    if port == 0 || certificate.is_empty() || line.len() > CONTACT_LIMIT {
        return Err(INVALID);
    }
    Ok(Contact {
        port,
        certificate_der: hex::decode(certificate).map_err(|_| INVALID)?,
    })
}

/// Dropping the handle closes both SSH channels. Only cancel confirms
/// that the worker acknowledged the stop, drained and exited successfully.
pub struct RemoteWorker {
    control: Controller,
    process: Channel,
    _forward: ClientProcess,
}

impl RemoteWorker {
    pub fn build(&self) -> &EngineBuildInfo {
        self.control.build()
    }

    pub fn lease(&self) -> Duration {
        self.control.lease()
    }

    pub async fn heartbeat(&mut self) -> Result<()> {
        self.control.heartbeat().await
    }

    pub async fn cancel(self, exit_timeout: Duration) -> Result<()> {
        if exit_timeout.is_zero() || exit_timeout > Duration::from_secs(86400 + 30) {
            return Err("invalid worker exit timeout");
        }
        self.control.cancel().await?;
        timeout(exit_timeout, self.process.finish())
            .await
            .map_err(|_| "worker exit timed out")?
    }
}

/// Check the worker without reading the key, changing process state or
/// requesting placement. Recheck the actual process after any re-exec.
#[cfg(target_os = "linux")]
pub fn check_worker_session(build: &EngineBuildInfo) -> Result<crate::Platform> {
    use crate::Platform;
    use rustix::fs::{FileType, OFlags, fcntl_getfl, fstat};
    use rustix::process::{getpgrp, getpid, getsid};
    use std::{io, os::fd::AsFd};

    let platform = match std::env::consts::ARCH {
        "x86_64" => Platform::LinuxAmd64,
        "aarch64" => Platform::LinuxArm64,
        _ => return Err("unsupported worker platform"),
    };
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
#[cfg(target_os = "linux")]
pub async fn serve_session<F, Fut>(
    build: EngineBuildInfo,
    lease: Duration,
    drain: Duration,
    on_open: F,
) -> Result<spt_cluster::session::Stop>
where
    F: FnOnce(std::sync::Arc<std::sync::atomic::AtomicBool>) -> Fut + Send + 'static,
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
    let digest =
        tokio::task::spawn_blocking(move || Payload::current(platform, actual).map(|p| p.sha256()))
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
    worker.serve(drain, on_open).await
}

#[test]
fn contact_is_bounded_and_never_controls_the_destination() {
    for invalid in [
        "",
        "0 ff",
        "+1 ff",
        "65536 ff",
        "127.0.0.1:1234 ff",
        "10 ",
        "10 a",
        "2 ff ff",
        "1234 zz",
    ] {
        assert!(parse_contact(invalid).is_err());
    }
    assert!(parse_contact(&format!("1 {}", "ff".repeat(CONTACT_LIMIT))).is_err());
    let contact = parse_contact("65535 01fe").unwrap();
    assert_eq!(contact.port, 65535);
    assert_eq!(contact.certificate_der, [1, 254]);
}

#[test]
fn placement_is_one_bounded_launch_line() {
    assert_eq!(launch_action(None).unwrap(), "launch\n");
    assert_eq!(
        launch_action(Some("io-test.slice")).unwrap(),
        "launch io-test.slice\n"
    );
    for invalid in [
        "",
        "-.slice",
        "_io.slice",
        "a-.slice",
        "a b.slice",
        "a\nb.slice",
        "a\rb.slice",
        "a/b.slice",
        "a$HOME.slice",
        "--help",
        &format!("{}.slice", "a".repeat(250)),
    ] {
        assert!(launch_action(Some(invalid)).is_err());
    }
}
