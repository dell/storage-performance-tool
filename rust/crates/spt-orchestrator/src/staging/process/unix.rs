// Keep Tokio's process driver (and its global orphan queue) out of the
// shipping engine. Command creates blocking pipes at the child end. Only
// the parent's ends are converted to nonblocking runtime-owned descriptors.
use super::*;
pub(in crate::staging) use std::process::Command;
use std::{
    os::unix::process::CommandExt,
    process::{Child, ExitStatus},
    time::Duration,
};
pub(in crate::staging) use tokio::net::unix::pipe::{
    Receiver as ChildStdout, Sender as ChildStdin,
};

pub(in crate::staging) struct ClientProcess(Option<Child>);

impl ClientProcess {
    pub(in crate::staging) fn spawn(command: &mut Command) -> io::Result<Self> {
        command
            .process_group(0)
            .spawn()
            .map(|child| Self(Some(child)))
    }

    #[cfg(target_os = "linux")]
    pub(in crate::staging) fn session(command: &mut Command) -> io::Result<Self> {
        // SAFETY: between fork and exec only call the async-signal-safe
        // setsid syscall and return its errno. No locks or allocation.
        unsafe {
            command.pre_exec(|| rustix::process::setsid().map(|_| ()).map_err(Into::into));
        }
        command.spawn().map(|child| Self(Some(child)))
    }

    pub(in crate::staging) fn input(&mut self) -> Result<ChildStdin> {
        let input = self
            .0
            .as_mut()
            .and_then(|child| child.stdin.take())
            .ok_or("missing child input")?;
        ChildStdin::from_owned_fd(input.into()).map_err(|_| "cannot open child input")
    }

    pub(in crate::staging) fn output(&mut self) -> Result<ChildStdout> {
        let output = self
            .0
            .as_mut()
            .and_then(|child| child.stdout.take())
            .ok_or("missing child output")?;
        ChildStdout::from_owned_fd(output.into()).map_err(|_| "cannot open child output")
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(in crate::staging) fn stderr(&mut self) -> io::Result<ChildStdout> {
        ChildStdout::from_owned_fd(self.0.as_mut().unwrap().stderr.take().unwrap().into())
    }

    pub(super) async fn wait(&mut self) -> io::Result<ExitStatus> {
        // Only poll during teardown. Keep ownership across cancellation
        // and clear it immediately on reap, before any other await.
        let child = self.0.as_mut().ok_or(io::ErrorKind::InvalidInput)?;
        loop {
            match child.try_wait() {
                Ok(Some(status)) => {
                    self.0 = None;
                    return Ok(status);
                }
                Ok(None) => tokio::time::sleep(Duration::from_millis(10)).await,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    if error.raw_os_error() == Some(rustix::io::Errno::CHILD.raw_os_error()) {
                        self.0 = None;
                    }
                    return Err(error);
                }
            }
        }
    }
}

impl Drop for ClientProcess {
    fn drop(&mut self) {
        use rustix::process::{Pid, Signal, kill_process_group};
        let Some(mut child) = self.0.take() else {
            return;
        };
        // An unreaped leader reserves the group ID. Kill helpers too,
        // then reap the direct child away from the control runtime.
        if child.id() > 1
            && let Some(group) = Pid::from_raw(child.id() as i32)
        {
            let _ = kill_process_group(group, Signal::KILL);
        }
        let _ = child.kill();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || child.wait());
        } else {
            let _ = child.wait();
        }
    }
}
