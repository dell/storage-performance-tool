// The child ends stay synchronous for OpenSSH. Use the blocking pool for
// the parent ends. Closing the job stops all writers, including sftp's ssh.
use super::*;
pub(in crate::staging) use std::process::Command;
use std::{
    os::windows::{
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::{ChildExt, CommandExt},
    },
    process::{Child, ExitStatus},
    ptr::null,
    time::Duration,
};
pub(in crate::staging) use tokio::fs::File as ChildStdin;
pub(in crate::staging) use tokio::fs::File as ChildStdout;
use windows_sys::Win32::System::{
    JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    },
    Threading::{CREATE_SUSPENDED, ResumeThread},
};

pub(in crate::staging) struct ClientProcess {
    child: Child,
    // The only job handle. Never pass it to the child or its descendants.
    _job: OwnedHandle,
}

fn job() -> io::Result<OwnedHandle> {
    // SAFETY: null attributes and name create a private, non-inheritable job.
    let raw = unsafe { CreateJobObjectW(null(), null()) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the successful call transferred this handle to us.
    let job = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    // SAFETY: the structure matches the information class and both it and
    // the job remain live throughout this synchronous call.
    if unsafe {
        SetInformationJobObject(
            job.as_raw_handle(),
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast(),
            std::mem::size_of_val(&limits) as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(job)
}

impl ClientProcess {
    pub(in crate::staging) fn spawn(command: &mut Command) -> io::Result<Self> {
        let job = job()?;
        let mut child = command.creation_flags(CREATE_SUSPENDED).spawn()?;
        // SAFETY: all handles are borrowed from live owners. The suspended
        // process cannot start a helper before being assigned to the job.
        let ok = unsafe {
            AssignProcessToJobObject(job.as_raw_handle(), child.as_raw_handle()) != 0
                && ResumeThread(child.main_thread_handle().as_raw_handle()) != u32::MAX
        };
        if !ok {
            let error = io::Error::last_os_error();
            let _ = child.kill();
            return Err(error);
        }
        Ok(Self { child, _job: job })
    }

    pub(in crate::staging) fn input(&mut self) -> Result<ChildStdin> {
        let pipe = self.child.stdin.take().ok_or("missing child input")?;
        Ok(ChildStdin::from_std(OwnedHandle::from(pipe).into()))
    }

    pub(in crate::staging) fn output(&mut self) -> Result<ChildStdout> {
        let pipe = self.child.stdout.take().ok_or("missing child output")?;
        Ok(ChildStdout::from_std(OwnedHandle::from(pipe).into()))
    }

    pub(super) async fn wait(&mut self) -> io::Result<ExitStatus> {
        loop {
            if let Some(status) = self.child.try_wait()? {
                return Ok(status);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
