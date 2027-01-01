//! The releases of SPT on GitHub: which there are, what is in their archives
//! and how the executable of this process becomes a newer one.
mod archive;
mod github;
mod install;
mod zip;

pub use archive::{
    CHECKSUMS, MAX_ARCHIVE, MAX_CHECKSUMS, MAX_EXECUTABLE, checksum, extract, verify,
};
pub use github::{Asset, Error, GitHub, Release, latest, parse_tag, parse_version};
pub use install::{Target, write};
pub use semver::Version;

/// The archive of a version for this platform, as Rust names it.
pub fn asset_name(version: &str, os: &str, arch: &str) -> Result<String, String> {
    let suffix = match (os, arch) {
        ("linux", "x86_64") => "linux-amd64.gz",
        ("linux", "aarch64") => "linux-arm64.gz",
        ("macos", "x86_64") => "darwin-amd64.gz",
        ("macos", "aarch64") => "darwin-arm64.gz",
        ("windows", "x86_64") => "windows-amd64.zip",
        _ => return Err(format!("unsupported platform {os}/{arch}")),
    };
    Ok(format!("spt-{version}-{suffix}"))
}
