//! The files of a release. Nothing of an archive is used before its digest
//! is the one of the release.
use crate::zip;
use aws_lc_rs::digest::{SHA256, digest};
use flate2::bufread::GzDecoder;
use std::io::{self, Read, Write};

/// The digests of all archives of a release.
pub const CHECKSUMS: &str = "SHA256SUMS";

pub const MAX_ARCHIVE: usize = 100 * 1024 * 1024;
pub const MAX_CHECKSUMS: usize = 1024 * 1024;
pub const MAX_EXECUTABLE: u64 = 250 * 1024 * 1024;

const NOT_ONE: &str = "expected one executable of limited size in the archive";

pub fn checksum(sums: &str, asset: &str) -> Result<[u8; 32], &'static str> {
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
            return Err("ambiguous release checksum");
        }
        let mut expected = [0; 32];
        hex::decode_to_slice(sum, &mut expected).map_err(|_| "invalid release checksum")?;
        found = Some(expected);
    }
    found.ok_or("missing release checksum")
}

/// Whether `archive` is the one that the release calls `asset`.
pub fn verify(asset: &str, sums: &str, archive: &[u8]) -> Result<(), &'static str> {
    if archive.len() > MAX_ARCHIVE || sums.len() > MAX_CHECKSUMS {
        return Err("release asset too large");
    }
    if digest(&SHA256, archive).as_ref() != checksum(sums, asset)? {
        return Err("release checksum mismatch");
    }
    Ok(())
}

/// Write the only file of a verified archive, which is an executable for the
/// platform in its name.
pub fn extract(asset: &str, archive: &[u8], to: &mut impl Write) -> Result<(), &'static str> {
    let mut to = Begin {
        to,
        bytes: Vec::new(),
    };
    unpack(asset, archive, &mut to, MAX_EXECUTABLE)?;
    match runs(asset, &to.bytes) {
        true => Ok(()),
        false => Err("the release archive has no executable for its platform"),
    }
}

/// Keeps what is written first.
struct Begin<'a, W> {
    to: &'a mut W,
    bytes: Vec<u8>,
}

/// So much of a file tells its kind.
const HEADER: usize = 20;

impl<W: Write> Write for Begin<'_, W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.to.write(data)?;
        let missing = HEADER - self.bytes.len();
        self.bytes.extend(data[..written].iter().take(missing));
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.to.flush()
    }
}

fn runs(asset: &str, header: &[u8]) -> bool {
    const ELF: &[u8] = b"\x7fELF\x02\x01\x01";
    const MACH_O: &[u8] = b"\xcf\xfa\xed\xfe";
    let (format, at, machine): (&[u8], _, &[u8]) = match asset.rsplit_once("-") {
        Some((name, "amd64.gz")) if name.ends_with("linux") => (ELF, 18, &[62, 0]),
        Some((name, "arm64.gz")) if name.ends_with("linux") => (ELF, 18, &[183, 0]),
        Some((name, "amd64.gz")) if name.ends_with("darwin") => (MACH_O, 4, &[7, 0, 0, 1]),
        Some((name, "arm64.gz")) if name.ends_with("darwin") => (MACH_O, 4, &[12, 0, 0, 1]),
        Some((name, "amd64.zip")) if name.ends_with("windows") => (b"MZ", 0, b"MZ"),
        _ => return false,
    };
    header.starts_with(format) && header.get(at..at + machine.len()) == Some(machine)
}

fn unpack(asset: &str, archive: &[u8], to: &mut impl Write, most: u64) -> Result<(), &'static str> {
    const FAILED: &str = "cannot extract the release archive";
    if let Some(name) = asset.strip_suffix(".zip") {
        let entry = zip::only_entry(archive, &format!("{name}.exe"))?;
        let size = entry.copy(to, most).map_err(|_| FAILED)?;
        return if size == 0 { Err(NOT_ONE) } else { Ok(()) };
    }
    let mut reader = GzDecoder::new(archive).take(most + 1);
    let size = io::copy(&mut reader, to).map_err(|_| FAILED)?;
    if size == 0 || size > most || !reader.into_inner().into_inner().is_empty() {
        return Err(NOT_ONE);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};

    fn gzip(data: &[u8]) -> Vec<u8> {
        let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
        writer.write_all(data).unwrap();
        writer.finish().unwrap()
    }

    #[test]
    fn archives_have_one_file_of_limited_size() {
        let unpack = |asset: &str, archive: &[u8], most| {
            let mut file = Vec::new();
            unpack(asset, archive, &mut file, most).map(|()| file)
        };
        let archive = gzip(b"12345");
        assert_eq!(unpack("a.gz", &archive, 5), Ok(b"12345".to_vec()));
        assert_eq!(unpack("a.gz", &archive, 4), Err(NOT_ONE));
        assert_eq!(unpack("a.gz", &archive.repeat(2), 50), Err(NOT_ONE));
        assert_eq!(unpack("a.gz", &gzip(b""), 5), Err(NOT_ONE));
        assert!(unpack("a.gz", &archive[..archive.len() - 1], 5).is_err());
        for packed in [false, true] {
            let archive = zip::tests::archive(&[("a.exe", b"12345")], packed);
            assert_eq!(unpack("a.zip", &archive, 5), Ok(b"12345".to_vec()));
            assert!(unpack("a.zip", &archive, 4).is_err());
            assert!(unpack("b.zip", &archive, 5).is_err());
        }
    }

    #[test]
    fn an_executable_is_for_its_platform() {
        let linux = |machine| [&b"\x7fELF\x02\x01\x01"[..], &[0; 11], &[machine, 0, 1]].concat();
        let mac = |machine| [&b"\xcf\xfa\xed\xfe"[..], &[machine, 0, 0, 1], &[0; 20]].concat();
        let files = [
            ("linux", "x86_64", linux(62)),
            ("linux", "aarch64", linux(183)),
            ("macos", "x86_64", mac(7)),
            ("macos", "aarch64", mac(12)),
            ("windows", "x86_64", b"MZ and more".to_vec()),
        ];
        for (os, arch, _) in &files {
            let asset = crate::asset_name("6.0.0", os, arch).unwrap();
            let log = b"error: no such target".to_vec();
            for (one, other, file) in files.iter().chain([&("no", "program", log)]) {
                let archive = match asset.strip_suffix(".zip") {
                    Some(name) => zip::tests::archive(&[(&format!("{name}.exe"), file)], true),
                    None => gzip(file),
                };
                let mut out = Vec::new();
                let fits = (os, arch) == (one, other);
                let extracted = extract(&asset, &archive, &mut out);
                assert_eq!(extracted.is_ok(), fits, "{asset} {one} {other}");
                assert_eq!(out, *file);
            }
        }
        assert!(!runs("spt-6.0.0-linux-amd64.gz", b"\x7fELF\x02\x01\x01"));
    }

    #[test]
    fn a_checksum_is_that_of_one_file() {
        let sum = hex::encode(digest(&SHA256, b"data"));
        let sums = format!("{sum}  a.gz\n{}  b.gz\n{sum} *c.gz\n\nx\n", "0".repeat(64));
        for (asset, result) in [
            ("a.gz", Ok(())),
            ("c.gz", Ok(())),
            ("b.gz", Err("release checksum mismatch")),
            ("d.gz", Err("missing release checksum")),
        ] {
            assert_eq!(verify(asset, &sums, b"data"), result, "{asset}");
        }
        let twice = Err("ambiguous release checksum");
        assert_eq!(verify("a.gz", &sums.repeat(2), b"data"), twice);
        let broken = Err("invalid release checksum");
        assert_eq!(verify("a.gz", "12  a.gz", b"data"), broken);
    }
}
