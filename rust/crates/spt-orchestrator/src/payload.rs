use std::{
    fs::File,
    io::{Read, Seek},
};

use crate::{Platform, release};
use aws_lc_rs::digest::{Context, SHA256};
use spt_build_info::{Consistency, EngineBuildInfo, RecordStatus, assess_native};

enum Source {
    Running(EngineBuildInfo),
    Release(String),
}

/// Retain the descriptor that was hashed. Never reopen a caller-selected path.
pub struct Payload {
    file: File,
    digest: [u8; 32],
    platform: Platform,
    source: Source,
}

impl Payload {
    /// Only for the single native binary on a compatible Linux controller.
    pub fn current(platform: Platform, build: EngineBuildInfo) -> Result<Self, &'static str> {
        if !complete(&build) {
            return Err("self-staging requires a complete native controller build record");
        }
        if !cfg!(target_os = "linux") || !platform.accepts(&build.target) {
            return Err("controller executable does not match the Linux worker platform");
        }
        let file = File::open("/proc/self/exe").map_err(|_| "cannot open controller executable")?;
        Self::read(platform, Source::Running(build), file)
    }

    /// Supply the exact archive and SHA256SUMS from a trusted release.
    pub fn release(
        platform: Platform,
        version: &str,
        sums: &str,
        archive: &[u8],
    ) -> Result<Self, &'static str> {
        let name = platform.release_name(version)?;
        let file = release::extract(&name, sums, archive)?;
        Self::read(platform, Source::Release(version.to_owned()), file)
    }

    fn read(platform: Platform, source: Source, mut file: File) -> Result<Self, &'static str> {
        file.rewind()
            .map_err(|_| "cannot rewind worker executable")?;
        let digest = hash(&mut file, platform)?;
        Ok(Self {
            file,
            digest,
            source,
            platform,
        })
    }

    pub fn reader(&mut self) -> Result<impl Read + '_, &'static str> {
        self.file
            .rewind()
            .map_err(|_| "cannot rewind worker executable")?;
        Ok(&self.file)
    }

    #[cfg(any(
        test,
        feature = "ssh",
        all(target_os = "linux", feature = "linux-controller")
    ))]
    pub(super) fn platform(&self) -> Platform {
        self.platform
    }

    pub fn sha256(&self) -> String {
        hex::encode(self.digest)
    }

    /// Accept only a single hex digest, without filenames or other output.
    /// Do this before executing even the candidate's version command.
    pub fn match_digest(&self, remote_hex: &str) -> Result<MatchedPayload<'_>, &'static str> {
        let mut remote = [0; 32];
        hex::decode_to_slice(remote_hex.trim_ascii(), &mut remote)
            .map_err(|_| "invalid worker executable digest")?;
        if self.digest != remote {
            return Err("worker executable digest mismatch");
        }
        Ok(MatchedPayload(self))
    }
}

fn hash(file: &mut impl Read, platform: Platform) -> Result<[u8; 32], &'static str> {
    let mut header = [0; 64];
    file.read_exact(&mut header)
        .map_err(|_| "cannot read worker executable header")?;
    platform.check_elf(&header)?;
    let mut ctx = Context::new(&SHA256);
    ctx.update(&header);
    let mut block = [0; 64 * 1024];
    loop {
        match file.read(&mut block) {
            Ok(0) => break,
            Ok(n) => ctx.update(&block[..n]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return Err("cannot read worker executable"),
        }
    }
    Ok(ctx
        .finish()
        .as_ref()
        .try_into()
        .expect("SHA-256 is 32 bytes"))
}

pub(super) fn complete(build: &EngineBuildInfo) -> bool {
    build.schema_version == 2 && build.status() == RecordStatus::Complete
}

/// A digest match for one probe. A later transfer or launch needs a fresh probe.
pub struct MatchedPayload<'a>(&'a Payload);

impl MatchedPayload<'_> {
    /// Check the matching binary's version output. For cross-platform staging,
    /// retain the actual Linux build record for the subsequent fleet assessment.
    pub fn verify_build(self, output: &[u8]) -> Result<EngineBuildInfo, &'static str> {
        if output.len() > 16 * 1024 {
            return Err("worker version output too large");
        }
        let build: EngineBuildInfo =
            serde_json::from_slice(output).map_err(|_| "invalid worker version output")?;
        if !complete(&build) || !self.0.platform.accepts(&build.target) {
            return Err("incomplete or incompatible worker build");
        }
        let matches = match &self.0.source {
            Source::Running(expected) => {
                assess_native(&[expected.clone(), build.clone()]) == Consistency::Consistent
            }
            Source::Release(version) => !build.development && build.version == *version,
        };
        if !matches {
            return Err("worker build mismatch");
        }
        Ok(build)
    }
}

#[cfg(test)]
#[test]
fn hashing_retries_only_interrupted_reads_after_partial_progress() {
    use std::io::{self, ErrorKind};
    struct Fault<'a> {
        bytes: &'a [u8],
        error: Option<ErrorKind>,
    }
    impl Read for Fault<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.bytes.len() == 32
                && let Some(kind) = self.error.take()
            {
                return Err(kind.into());
            }
            let n = buf.len().min(32);
            self.bytes.read(&mut buf[..n])
        }
    }
    let bytes = crate::tests::elf(62);
    let run = |error| {
        hash(
            &mut Fault {
                bytes: &bytes,
                error: Some(error),
            },
            Platform::LinuxAmd64,
        )
    };
    assert_eq!(
        run(ErrorKind::Interrupted).unwrap().as_slice(),
        aws_lc_rs::digest::digest(&SHA256, &bytes).as_ref()
    );
    assert_eq!(run(ErrorKind::Other), Err("cannot read worker executable"));
}
