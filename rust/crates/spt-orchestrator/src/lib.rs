//! Binary selection and verification for native Linux workers.
//! The caller authenticates the release source and the remote host.
mod payload;
mod release;
#[cfg(any(
    test,
    feature = "ssh",
    all(target_os = "linux", feature = "linux-controller")
))]
mod staging;
#[cfg(any(
    test,
    feature = "ssh",
    all(target_os = "linux", feature = "linux-controller")
))]
pub use staging::{RemoteWorker, SshHost, StagedWorker, WorkerImage, validate_stage_dir};
#[cfg(target_os = "linux")]
mod worker;
#[cfg(target_os = "linux")]
pub use worker::{check_worker_session, serve_session};

#[cfg(any(test, feature = "ssh", target_os = "linux"))]
mod launch {
    pub(super) type Result<T> = std::result::Result<T, &'static str>;
    pub(super) const STARTUP: std::time::Duration = std::time::Duration::from_secs(30);
    pub(super) const CONTACT_LIMIT: usize = 8192;
}

pub use payload::{MatchedPayload, Payload};
use spt_build_info::is_valid_semver;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Platform {
    LinuxAmd64,
    LinuxArm64,
}

impl Platform {
    #[cfg(target_os = "linux")]
    pub fn current() -> Result<Self, &'static str> {
        match std::env::consts::ARCH {
            "x86_64" => Ok(Self::LinuxAmd64),
            "aarch64" => Ok(Self::LinuxArm64),
            _ => Err("unsupported worker platform"),
        }
    }

    /// Parse the OS and machine from a single uname -sm probe.
    pub fn from_uname(output: &str) -> Result<Self, &'static str> {
        let mut fields = output.split_ascii_whitespace();
        match (fields.next(), fields.next(), fields.next()) {
            (Some("Linux"), Some("x86_64" | "amd64"), None) => Ok(Self::LinuxAmd64),
            (Some("Linux"), Some("aarch64" | "arm64"), None) => Ok(Self::LinuxArm64),
            _ => Err("unsupported worker platform"),
        }
    }

    pub fn release_name(self, version: &str) -> Result<String, &'static str> {
        // The Go updater excludes build metadata and requires a prerelease
        // to begin with an alphanumeric character. Engine records allow more.
        if version.len() > 200
            || !is_valid_semver(version)
            || version.contains('+')
            || version
                .split_once('-')
                .is_some_and(|(_, pre)| pre.starts_with('-'))
        {
            return Err("invalid worker release version");
        }
        let arch = match self {
            Self::LinuxAmd64 => "amd64",
            Self::LinuxArm64 => "arm64",
        };
        Ok(format!("spt-{version}-linux-{arch}.gz"))
    }

    fn accepts(self, target: &str) -> bool {
        matches!(
            (self, target),
            (
                Self::LinuxAmd64,
                "x86_64-unknown-linux-gnu" | "x86_64-unknown-linux-musl"
            ) | (
                Self::LinuxArm64,
                "aarch64-unknown-linux-gnu" | "aarch64-unknown-linux-musl"
            )
        )
    }

    // This is a platform check only. The loader validates the full executable.
    fn check_elf(self, header: &[u8; 64]) -> Result<(), &'static str> {
        let machine = match self {
            Self::LinuxAmd64 => 62,  // EM_X86_64
            Self::LinuxArm64 => 183, // EM_AARCH64
        };
        if &header[..7] != b"\x7fELF\x02\x01\x01"
            || !matches!(u16::from_le_bytes([header[16], header[17]]), 2 | 3)
            || u16::from_le_bytes([header[18], header[19]]) != machine
        {
            return Err("worker executable does not match the Linux platform");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
