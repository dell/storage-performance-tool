//! The lifetime pipe and the encrypted RPC stream use distinct SSH channels.
use super::{Channel, ClientProcess, EngineBuildInfo, Result, StagedWorker};
use crate::launch::{CONTACT_LIMIT, STARTUP};
use spt_build_info::{Consistency, assess_native};
use spt_cluster::session::{Contact, Controller, LaunchKey};
use std::time::Duration;
use tokio::time::timeout;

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
        let failure = if slice.is_some() {
            "remote worker startup failed, check system slice permissions and unified cgroup v2"
        } else {
            "remote worker startup failed, check worker prerequisites"
        };
        timeout(STARTUP, self.start(entry, &action, failure))
            .await
            .map_err(|_| "worker launch timed out")?
    }

    async fn start(
        mut self,
        entry: &EngineBuildInfo,
        action: &str,
        failure: &'static str,
    ) -> Result<RemoteWorker> {
        self.channel.send(action.as_bytes()).await?;
        let (key, contact) = self
            .channel
            .authenticate_launch(&self.digest, failure)
            .await?;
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
            forward: Some(forward.child),
        })
    }
}

impl Channel {
    async fn authenticate_launch(
        &mut self,
        digest: &str,
        failure: &'static str,
    ) -> Result<(LaunchKey, Contact)> {
        // Wait until the executable owns stdin. The shell must never see
        // or buffer any bytes belonging to the launch credential.
        if self.reply(64, failure).await? != digest {
            return Err("running worker executable digest mismatch");
        }
        let key = LaunchKey::send(&mut self.input).await?;
        let contact = parse_contact(&self.line(CONTACT_LIMIT).await?)?;
        Ok((key, contact))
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

/// Dropping the handle closes the worker channels. Only cancel confirms
/// that the worker acknowledged the stop, drained and exited successfully.
pub struct RemoteWorker {
    control: Controller,
    process: Channel,
    forward: Option<ClientProcess>,
}

impl RemoteWorker {
    /// Launch a separate worker from the running controller inode, without
    /// resolving a pathname on PATH or involving the local SSH server.
    #[cfg(target_os = "linux")]
    pub async fn local(entry: &EngineBuildInfo, digest: &str, slice: Option<&str>) -> Result<Self> {
        use super::{Command, Stdio};
        let mut command = Command::new("/proc/self/exe");
        command
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .current_dir("/");
        if let Some(bus) = std::env::var_os("DBUS_SYSTEM_BUS_ADDRESS") {
            command.env("DBUS_SYSTEM_BUS_ADDRESS", bus);
        }
        command
            .args(["node", "--worker-session"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        if let Some(name) = slice {
            spt_core::validate_system_slice(name)?;
            command.arg(format!("--cgroup-slice={name}"));
        }
        let child =
            ClientProcess::session(&mut command).map_err(|_| "cannot start local worker")?;
        let mut process = Channel::from_child(child)?;
        timeout(STARTUP, async {
            const START_FAILED: &str = "local worker startup failed, check placement and build";
            let (key, contact) = process
                .authenticate_launch(digest, START_FAILED)
                .await
                .map_err(|_| START_FAILED)?;
            let control = Controller::open(&contact, key, entry).await?;
            Ok(Self {
                control,
                process,
                forward: None,
            })
        })
        .await
        .map_err(|_| "local worker launch timed out")?
    }

    pub fn build(&self) -> &EngineBuildInfo {
        self.control.build()
    }

    /// Use the same authenticated sequence for work and heartbeats.
    pub fn controller(&mut self) -> &mut Controller {
        &mut self.control
    }

    pub fn lease(&self) -> Duration {
        self.control.lease()
    }

    pub async fn heartbeat(&mut self) -> Result<()> {
        self.control.heartbeat().await
    }

    /// A liveness probe or a released step needs only the base exit budget.
    pub async fn close_idle(self) -> Result<()> {
        self.cancel(spt_cluster::session::IDLE_EXIT_TIMEOUT).await
    }

    pub async fn cancel(self, exit_timeout: Duration) -> Result<()> {
        if exit_timeout.is_zero() || exit_timeout > Duration::from_secs(86400 + 30) {
            return Err("invalid worker exit timeout");
        }
        // Even a fenced sequence or broken tunnel must close stdin and
        // give the worker a bounded chance to drain on lifetime-pipe EOF.
        let acknowledged = self.control.cancel().await;
        let result = timeout(exit_timeout, self.process.finish())
            .await
            .map_err(|_| "worker exit timed out")?;
        acknowledged?;
        if self.forward.is_none() {
            result.map_err(|_| "local worker did not exit cleanly")
        } else {
            result
        }
    }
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

impl spt_cluster::fleet::Session for RemoteWorker {
    fn control(&mut self) -> &mut Controller {
        self.controller()
    }

    async fn close(self, exit_timeout: Duration) -> Result<()> {
        self.cancel(exit_timeout).await
    }
}
