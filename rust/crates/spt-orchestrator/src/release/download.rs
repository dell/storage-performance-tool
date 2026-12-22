//! Only the official release supplies the archive checksum. The cache never does.
use super::{MAX_CHECKSUMS, MAX_COMPRESSED, checksum};
use crate::{Payload, Platform, payload::complete};
use spt_build_info::EngineBuildInfo;
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{task::spawn_blocking, time::timeout};

mod https;
use https::Client;

type Result<T> = std::result::Result<T, &'static str>;
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(180);
const ORIGIN: &str = "https://github.com/dell/storage-performance-tool/releases/download";

impl Payload {
    /// Acquire the official worker for a release controller. The caller
    /// supplies an optional existing, private cache directory. Fetch the
    /// checksum list even on a cache hit, then verify the executable as usual.
    pub async fn download(
        platform: Platform,
        controller: &EngineBuildInfo,
        cache: Option<PathBuf>,
    ) -> Result<Self> {
        if !complete(controller) || controller.development {
            return Err("worker download requires a complete release controller build");
        }
        let asset = platform.release_name(&controller.version)?;
        timeout(DOWNLOAD_TIMEOUT, async {
            let client = spawn_blocking(Client::native)
                .await
                .map_err(|_| "cannot load TLS roots")??;
            acquire(&client, platform, &controller.version, &asset, cache).await
        })
        .await
        .map_err(|_| "worker release download timed out")?
    }
}

async fn acquire(
    client: &Client,
    platform: Platform,
    version: &str,
    asset: &str,
    cache: Option<PathBuf>,
) -> Result<Payload> {
    let base = format!("{ORIGIN}/v{version}");
    let sums = client
        .get(&format!("{base}/SHA256SUMS"), MAX_CHECKSUMS)
        .await?;
    let sums = String::from_utf8(sums).map_err(|_| "invalid release checksum list")?;
    let expected = checksum(&sums, asset)?;
    let version = version.to_owned();
    let path = cache
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(format!("{}.gz", hex::encode(expected))));
    if let Some(file) = path.clone() {
        let version = version.clone();
        let sums = sums.clone();
        let cached = spawn_blocking(move || {
            let archive = read_cache(&file)?;
            Payload::release(platform, &version, &sums, &archive).ok()
        })
        .await
        .map_err(|_| "cannot check worker cache")?;
        if let Some(payload) = cached {
            return Ok(payload);
        }
    }
    let archive = client
        .get(&format!("{base}/{asset}"), MAX_COMPRESSED)
        .await?;
    spawn_blocking(move || {
        let payload = Payload::release(platform, &version, &sums, &archive)?;
        if let Some(file) = path {
            // A read-only, corrupt or concurrently populated cache does
            // not invalidate bytes already verified on our own descriptor.
            let _ = save_cache(&file, &archive);
        }
        Ok(payload)
    })
    .await
    .map_err(|_| "cannot prepare worker release")?
}

fn read_cache(path: &Path) -> Option<Vec<u8>> {
    let metadata = path.symlink_metadata().ok()?;
    if !metadata.is_file() || metadata.len() > MAX_COMPRESSED as u64 {
        return None;
    }
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    let file = options.open(path).ok()?;
    let opened = file.metadata().ok()?;
    if !opened.is_file() || opened.len() > MAX_COMPRESSED as u64 {
        return None;
    }
    let mut data = Vec::new();
    file.take(MAX_COMPRESSED as u64 + 1)
        .read_to_end(&mut data)
        .ok()?;
    Some(data)
}

fn save_cache(path: &Path, archive: &[u8]) -> std::io::Result<()> {
    // Avoid writing a second full archive for a stale entry. Publication
    // still uses no-clobber semantics if a writer races this check.
    if path.symlink_metadata().is_ok() {
        return Err(std::io::ErrorKind::AlreadyExists.into());
    }
    let mut file = tempfile::NamedTempFile::new_in(path.parent().expect("cache directory"))?;
    file.write_all(archive)?;
    file.as_file().sync_all()?;
    file.persist_noclobber(path)?;
    Ok(())
}

#[cfg(test)]
mod tests;
