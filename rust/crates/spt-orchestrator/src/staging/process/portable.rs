use super::*;
use tokio::process::Child;
pub(in crate::staging) use tokio::process::{ChildStdin, ChildStdout, Command};
// OpenSSH may fork helpers (notably sftp's ssh subprocess). Keep the
// process group scoped to this invocation, including during async waits.
pub(in crate::staging) struct ClientProcess(Child);

impl ClientProcess {
    pub(super) async fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        self.0.wait().await
    }

    pub(in crate::staging) fn input(&mut self) -> Result<ChildStdin> {
        self.0.stdin.take().ok_or("missing child input")
    }

    pub(in crate::staging) fn output(&mut self) -> Result<ChildStdout> {
        self.0.stdout.take().ok_or("missing child output")
    }

    pub(in crate::staging) fn spawn(command: &mut Command) -> io::Result<Self> {
        #[cfg(unix)]
        command.process_group(0);
        command.kill_on_drop(true).spawn().map(Self)
    }
}

#[cfg(unix)]
impl Drop for ClientProcess {
    fn drop(&mut self) {
        use rustix::process::{Pid, Signal, kill_process_group};

        // Child::id becomes None once reaped. Never retain or signal
        // a numeric group ID past that point, when it could be reused.
        if let Some(id) = self.0.id()
            && id > 1
            && let Ok(raw) = i32::try_from(id)
            && let Some(group) = Pid::from_raw(raw)
        {
            let _ = kill_process_group(group, Signal::KILL);
        }
    }
}
