mod download;

use aws_lc_rs::digest::{SHA256, digest};
use flate2::bufread::GzDecoder;
use std::{
    fs::File,
    io::{self, Read},
};

// Match the Go updater's compressed and extracted size limits.
const MAX_COMPRESSED: usize = 100 * 1024 * 1024;
const MAX_CHECKSUMS: usize = 1024 * 1024;
const MAX_EXECUTABLE: u64 = 250 * 1024 * 1024;

fn checksum(sums: &str, asset: &str) -> Result<[u8; 32], &'static str> {
    let mut found = None;
    for line in sums.lines() {
        // Match Go's strings.Fields so Unicode separators cannot hide a duplicate.
        let mut fields = line.split_whitespace();
        let (Some(sum), Some(name)) = (fields.next(), fields.next()) else {
            continue;
        };
        if name.strip_prefix('*').unwrap_or(name) != asset {
            continue;
        }
        if found.is_some() || fields.next().is_some() {
            return Err("ambiguous worker archive checksum");
        }
        let mut expected = [0; 32];
        hex::decode_to_slice(sum, &mut expected).map_err(|_| "invalid worker archive checksum")?;
        found = Some(expected);
    }
    found.ok_or("missing worker archive checksum")
}

pub(super) fn extract(asset: &str, sums: &str, archive: &[u8]) -> Result<File, &'static str> {
    if archive.len() > MAX_COMPRESSED || sums.len() > MAX_CHECKSUMS {
        return Err("worker release asset too large");
    }
    let expected = checksum(sums, asset)?;
    if digest(&SHA256, archive).as_ref() != expected {
        return Err("worker archive checksum mismatch");
    }
    let mut file = tempfile::tempfile().map_err(|_| "cannot create temporary worker file")?;
    unpack(archive, &mut file, MAX_EXECUTABLE)?;
    Ok(file)
}

fn unpack(archive: &[u8], file: &mut File, max: u64) -> Result<(), &'static str> {
    let mut reader = GzDecoder::new(archive).take(max + 1);
    let size = io::copy(&mut reader, file).map_err(|_| "cannot extract worker archive")?;
    if size == 0 || size > max || !reader.into_inner().into_inner().is_empty() {
        return Err("expected one bounded worker executable");
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn decompression_limit_is_inclusive() {
    let mut file = tempfile::tempfile().unwrap();
    let archive = crate::tests::gzip(b"12345");
    assert!(unpack(&archive, &mut file, 4).is_err());
    unpack(&archive, &mut file, 5).unwrap();
}
