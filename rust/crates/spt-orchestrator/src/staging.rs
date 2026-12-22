//! Stage on a control runtime. Each attempt owns its own SSH child and remote directory.
use crate::{Payload, Platform, launch::Result};
use spt_build_info::EngineBuildInfo;
use std::{fs::File, io, path::PathBuf, process::Stdio, time::Duration};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    time::timeout,
};

mod launch;
pub use launch::RemoteWorker;

const STAGE_TIMEOUT: Duration = Duration::from_secs(300);
const PROBE_TIMEOUT: Duration = Duration::from_secs(15);
const SCRIPT: &str = include_str!("stage.sh");
const SSH_FAILURE: &str = "check SSH connectivity, host key and authentication";

mod process;
use process::{ChildStdin, ChildStdout, ClientProcess, Command};

/// The optional configuration is a trusted local OpenSSH file, never remote input.
#[derive(Clone)]
pub struct SshHost {
    destination: String,
    config: Option<PathBuf>,
    #[cfg(test)]
    slow: bool,
}

impl SshHost {
    pub fn new(destination: &str, config: Option<PathBuf>) -> Result<Self> {
        let valid = |part: &str| {
            !part.starts_with('-')
                && part.bytes().any(|b| b.is_ascii_alphanumeric())
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        };
        let (user, host) = destination.split_once('@').unzip();
        let name = host.unwrap_or(destination);
        let ip = name
            .strip_prefix('[')
            .and_then(|v| v.strip_suffix(']'))
            .unwrap_or(name);
        if destination.len() > 512
            || user.is_some_and(|u| !valid(u))
            || (!valid(name) && ip.parse::<std::net::IpAddr>().is_err())
            || config.as_ref().is_some_and(|p| !p.is_absolute())
        {
            return Err("invalid SSH destination or configuration path");
        }
        Ok(Self {
            destination: user.map_or_else(|| ip.to_owned(), |user| format!("{user}@{ip}")),
            config,
            #[cfg(test)]
            slow: false,
        })
    }

    fn command(&self, program: &str) -> Command {
        let mut cmd = Command::new(program);
        if let Some(path) = &self.config {
            cmd.arg("-F").arg(path);
        }
        for option in [
            "BatchMode=yes",
            "StrictHostKeyChecking=yes",
            "UpdateHostKeys=no",
            "ControlMaster=no",
            "ControlPath=none",
            "ForwardAgent=no",
            "ForwardX11=no",
            "ClearAllForwardings=yes",
            "ConnectTimeout=10",
            "ServerAliveInterval=10",
            "ServerAliveCountMax=2",
        ] {
            cmd.arg("-o").arg(option);
        }
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        cmd
    }

    fn ssh(&self, command: &str) -> Result<Channel> {
        Channel::spawn(
            self.command("ssh")
                .args(["-T", "--", &self.destination, command]),
        )
    }

    pub async fn platform(&self) -> Result<Platform> {
        timeout(PROBE_TIMEOUT, async {
            let mut channel = self.ssh("uname -sm")?;
            let platform = Platform::from_uname(&channel.line(128).await?)?;
            channel.finish().await?;
            Ok(platform)
        })
        .await
        .map_err(|_| "worker platform probe timed out")?
    }

    fn sftp_destination(&self) -> String {
        let mut destination = self.destination.clone();
        // SFTP interprets a colon as a path separator unless IPv6 is bracketed.
        if destination.contains(':') {
            let start = destination.find('@').map_or(0, |i| i + 1);
            destination.insert(start, '[');
            destination.push(']');
        }
        destination
    }

    async fn upload(&self, image: &WorkerImage, dir: &str) -> Result<()> {
        // Use a fixed local basename. No local path is interpolated in the batch language.
        if !safe_path(dir)
            || !dir
                .rsplit('/')
                .next()
                .is_some_and(|s| s.starts_with(".spt-worker."))
        {
            return Err("invalid worker upload path");
        }
        let mut command = self.command("sftp");
        #[cfg(test)]
        if self.slow {
            command.args(["-l", "1024"]);
        }
        command
            .args(["-b", "-", "--", &self.sftp_destination()])
            .current_dir(image.local.path())
            .stdout(Stdio::null());
        let mut child =
            ClientProcess::spawn(&mut command).map_err(|_| "cannot start SFTP client")?;
        let mut input = child.input()?;
        input
            .write_all(format!("put payload \"{dir}/upload\"\n").as_bytes())
            .await
            .map_err(|_| "cannot send SFTP batch")?;
        drop(input);
        child.check_exit("worker SFTP upload failed").await
    }

    /// Dropping the future closes both children. The remote shell owns cleanup on EOF.
    pub async fn stage(
        &self,
        image: &WorkerImage,
        directory: Option<&str>,
    ) -> Result<StagedWorker> {
        validate_stage_dir(directory)?;
        timeout(STAGE_TIMEOUT, self.transfer(image, directory.unwrap_or("")))
            .await
            .map_err(|_| "worker staging timed out")?
    }

    async fn transfer(&self, image: &WorkerImage, directory: &str) -> Result<StagedWorker> {
        let command = format!(
            "exec sh -c '{}' spt '{}' '{}'",
            SCRIPT.replace('\'', "'\\''"),
            image.payload.sha256(),
            directory
        );
        let mut channel = self.ssh(&command)?;
        if Platform::from_uname(&channel.line(128).await?)? != image.payload.platform() {
            return Err("worker platform changed before staging");
        }
        channel.send(b"prepare\n").await?;
        let request = channel.line(4096).await?;
        let installed = match request.as_str() {
            "installed" => true,
            "unavailable" => return Err("worker staging directory unavailable or noexec"),
            _ => {
                let dir = request
                    .strip_prefix("upload ")
                    .ok_or("invalid worker staging reply")?;
                if !directory.is_empty()
                    && dir.rsplit_once('/').map(|(root, _)| root) != Some(directory)
                {
                    return Err("worker staging directory changed");
                }
                self.upload(image, dir).await?;
                channel.send(b"uploaded\n").await?;
                false
            }
        };
        let digest = channel.line(64).await?;
        if digest == "mismatch" {
            return Err("worker executable digest mismatch");
        }
        let matched = image.payload.match_digest(&digest)?;
        channel.send(b"version\n").await?;
        let build = matched.verify_build(channel.line(16 * 1024).await?.as_bytes())?;
        if channel.line(16).await? != "ready" {
            return Err("unexpected worker version output");
        }
        Ok(StagedWorker {
            host: self.clone(),
            digest: image.payload.sha256(),
            channel,
            build,
            installed,
        })
    }
}

pub fn validate_stage_dir(directory: Option<&str>) -> Result<()> {
    if directory.is_some_and(|dir| !safe_path(dir)) {
        return Err("worker staging requires a safe absolute Linux directory");
    }
    Ok(())
}

// Paths cross the remote shell and the SFTP batch parser. Deliberately exclude
// expansions, quoting characters, control bytes, globs and parent traversal.
fn safe_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 4096
        && !path.split('/').any(|p| p == "..")
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._- ".contains(&b))
}

struct Channel {
    child: ClientProcess,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Channel {
    fn spawn(command: &mut Command) -> Result<Self> {
        let child = ClientProcess::spawn(command).map_err(|_| "cannot start SSH client")?;
        Self::from_child(child)
    }

    fn from_child(mut child: ClientProcess) -> Result<Self> {
        Ok(Channel {
            input: child.input()?,
            output: BufReader::new(child.output()?),
            child,
        })
    }

    async fn line(&mut self, limit: usize) -> Result<String> {
        let mut bytes = Vec::new();
        (&mut self.output)
            .take(limit as u64 + 1)
            .read_until(b'\n', &mut bytes)
            .await
            .map_err(|_| "cannot read SSH reply")?;
        if bytes.is_empty() {
            // SSH closes stdout just before exit. Do not block indefinitely
            // on a command that only closed its output stream.
            timeout(
                Duration::from_secs(1),
                self.child.check_exit("worker SSH command failed"),
            )
            .await
            .map_err(|_| "worker SSH command stopped responding")??;
            return Err("missing SSH reply");
        }
        if bytes.pop() != Some(b'\n') {
            return Err("incomplete or oversized SSH reply");
        }
        String::from_utf8(bytes).map_err(|_| "invalid SSH reply")
    }

    async fn send(&mut self, command: &[u8]) -> Result<()> {
        self.input
            .write_all(command)
            .await
            .map_err(|_| "worker channel closed")
    }

    async fn finish(mut self) -> Result<()> {
        drop(self.input);
        if self.output.read(&mut [0]).await.ok() != Some(0) {
            return Err("unexpected worker SSH output");
        }
        self.child.check_exit("worker SSH command failed").await
    }
}

/// Materialize a private upload source once, before concurrent staging.
/// This is blocking local file I/O. Keep it off the control runtime.
pub struct WorkerImage {
    payload: Payload,
    local: TempDir,
}

impl WorkerImage {
    pub fn new(mut payload: Payload) -> Result<Self> {
        let mut builder = tempfile::Builder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let local = builder
            .tempdir()
            .map_err(|_| "cannot create worker image directory")?;
        let mut file = File::create_new(local.path().join("payload"))
            .map_err(|_| "cannot create worker image")?;
        io::copy(&mut payload.reader()?, &mut file).map_err(|_| "cannot copy worker image")?;
        Ok(Self { payload, local })
    }
}

/// The remote process holds the verified executable open, with no staging
/// path left to reopen. A new staging attempt requires fresh verification.
pub struct StagedWorker {
    host: SshHost,
    digest: String,
    channel: Channel,
    build: EngineBuildInfo,
    installed: bool,
}

impl StagedWorker {
    pub fn build(&self) -> &EngineBuildInfo {
        &self.build
    }
    pub fn preinstalled(&self) -> bool {
        self.installed
    }

    pub async fn release(mut self) -> Result<()> {
        timeout(PROBE_TIMEOUT, async {
            self.channel.send(b"release\n").await?;
            self.channel.finish().await
        })
        .await
        .map_err(|_| "worker release timed out")?
    }
}

#[test]
fn reject_options_and_unsafe_shell_or_batch_input() {
    for bad in [
        "",
        "-v",
        "user@",
        "user@-h",
        "user@host:22",
        "bad host",
        "x@y@z",
        "a\nb",
        "a;ls",
    ] {
        assert!(SshHost::new(bad, None).is_err());
    }
    for label in ["user@[2001:db8::1]", "user@2001:db8::1"] {
        let host = SshHost::new(label, None).unwrap();
        assert_eq!(host.destination, "user@2001:db8::1");
        assert_eq!(host.sftp_destination(), "user@[2001:db8::1]");
    }
    assert!(SshHost::new("user@host-1.example", None).is_ok());
    assert!(SshHost::new("host", Some("relative".into())).is_err());
    for bad in [
        "",
        "../dir",
        "/tmp/../var",
        "/tmp/\n",
        "/tmp/*",
        "/tmp/\"",
        "/tmp/'",
        "/tmp/$HOME",
        "/tmp/\\",
    ] {
        assert!(!safe_path(bad));
    }
    assert!(safe_path("/tmp/worker binaries/.spt-worker.abc"));
}

#[cfg(all(test, target_os = "linux"))]
mod tests;

#[cfg(all(test, target_os = "linux"))]
mod protocol_tests;
