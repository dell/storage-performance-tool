use super::{Result, SSH_FAILURE, io};

#[cfg(not(target_os = "linux"))]
#[path = "process/portable.rs"]
mod platform;
#[cfg(target_os = "linux")]
#[path = "process/linux.rs"]
mod platform;
pub(super) use platform::*;

impl ClientProcess {
    pub(super) async fn check_exit(&mut self, failure: &'static str) -> Result<()> {
        match self.wait().await {
            Ok(status) if status.success() => Ok(()),
            Ok(status) if status.code() == Some(255) => Err(SSH_FAILURE),
            _ => Err(failure),
        }
    }
}
