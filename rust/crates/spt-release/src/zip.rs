//! Zip archives with one file, which is all that a release has of them.
use flate2::{Crc, bufread::DeflateDecoder};
use std::io::{self, Read, Write};

/// A file in an archive.
pub struct Entry<'a> {
    data: &'a [u8],
    packed: bool,
    size: u64,
    crc: u32,
}

const BROKEN: &str = "the release archive is not a valid zip file";

fn part(data: &[u8], at: usize, size: usize) -> Result<&[u8], &'static str> {
    let end = at.checked_add(size).ok_or(BROKEN)?;
    data.get(at..end).ok_or(BROKEN)
}

fn short(data: &[u8], at: usize) -> usize {
    u16::from_le_bytes([data[at], data[at + 1]]).into()
}

fn long(data: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]])
}

/// The file of an archive that has only `name`.
pub fn only_entry<'a>(archive: &'a [u8], name: &str) -> Result<Entry<'a>, &'static str> {
    const END: [u8; 4] = *b"PK\x05\x06";
    const END_SIZE: usize = 22;
    let position = |at: u32| usize::try_from(at).map_err(|_| BROKEN);
    // Only a comment can follow the end of the directory.
    let last = archive.len().checked_sub(END_SIZE).ok_or(BROKEN)?;
    let end = (last.saturating_sub(usize::from(u16::MAX))..=last).rev();
    let mut end = end.map(|at| (at, &archive[at..]));
    let (after, end) = end
        .find(|(_, end)| end.starts_with(&END) && END_SIZE + short(end, 20) == end.len())
        .ok_or(BROKEN)?;
    if [4, 6].iter().any(|at| short(end, *at) != 0) || [8, 10].iter().any(|at| short(end, *at) != 1)
    {
        return Err("the release archive must have exactly one file");
    }
    let at = position(long(end, 16))?;
    // Otherwise something else is in front of it.
    if at.checked_add(position(long(end, 12))?) != Some(after) {
        return Err(BROKEN);
    }
    let directory = part(archive, at, 46)?;
    let named = part(archive, at + 46, short(directory, 28))?;
    if !directory.starts_with(b"PK\x01\x02") || named != name.as_bytes() {
        return Err("the release archive has another file");
    }
    // Bit 0 is that of a password.
    let packed = match (short(directory, 8) & 1, short(directory, 10)) {
        (0, 0) => false,
        (0, 8) => true,
        _ => return Err(BROKEN),
    };
    let at = position(long(directory, 42))?;
    let header = part(archive, at, 30)?;
    if !header.starts_with(b"PK\x03\x04") {
        return Err(BROKEN);
    }
    let at = at + 30 + short(header, 26) + short(header, 28);
    Ok(Entry {
        data: part(archive, at, position(long(directory, 20))?)?,
        packed,
        size: long(directory, 24).into(),
        crc: long(directory, 16),
    })
}

impl Entry<'_> {
    /// Copy all of it, which can be `most` bytes. Returns how many it has.
    pub fn copy(&self, to: &mut impl Write, most: u64) -> io::Result<u64> {
        let mut plain = self.data;
        let mut packed = DeflateDecoder::new(self.data);
        let from: &mut dyn Read = match self.packed {
            true => &mut packed,
            false => &mut plain,
        };
        let mut from = from.take(most + 1);
        let (mut size, mut crc) = (0, Crc::new());
        let mut block = vec![0; 64 * 1024];
        loop {
            let n = from.read(&mut block)?;
            if n == 0 {
                break;
            }
            size += n as u64;
            crc.update(&block[..n]);
            to.write_all(&block[..n])?;
        }
        if size > most || size != self.size || crc.sum() != self.crc {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(size)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use flate2::{Compression, write::DeflateEncoder};

    pub fn archive(files: &[(&str, &[u8])], packed: bool) -> Vec<u8> {
        let (mut all, mut directory) = (Vec::new(), Vec::new());
        for (name, data) in files {
            let mut crc = Crc::new();
            crc.update(data);
            let stored = if packed {
                let mut writer = DeflateEncoder::new(Vec::new(), Compression::fast());
                writer.write_all(data).unwrap();
                writer.finish().unwrap()
            } else {
                data.to_vec()
            };
            // What both headers have: version, flags, method, time, sums, lengths.
            let mut common = vec![20, 0, 0, 0, if packed { 8 } else { 0 }, 0, 0, 0, 0, 0];
            common.extend(crc.sum().to_le_bytes());
            common.extend((stored.len() as u32).to_le_bytes());
            common.extend((data.len() as u32).to_le_bytes());
            common.extend((name.len() as u16).to_le_bytes());
            common.extend([0; 2]);
            let at = all.len() as u32;
            all.extend(b"PK\x03\x04");
            all.extend(&common);
            all.extend(name.as_bytes());
            all.extend(stored);
            directory.extend(b"PK\x01\x02\x14\0");
            directory.extend(&common);
            directory.extend([0; 10]);
            directory.extend(at.to_le_bytes());
            directory.extend(name.as_bytes());
        }
        let at = all.len() as u32;
        let count = (files.len() as u16).to_le_bytes();
        all.extend(&directory);
        all.extend(b"PK\x05\x06\0\0\0\0");
        all.extend([count, count].concat());
        all.extend((directory.len() as u32).to_le_bytes());
        all.extend(at.to_le_bytes());
        all.extend([0; 2]);
        all
    }

    fn read(archive: &[u8]) -> Result<Vec<u8>, &'static str> {
        let mut file = Vec::new();
        let entry = only_entry(archive, "a.exe")?;
        entry.copy(&mut file, 1 << 20).map_err(|_| "broken")?;
        Ok(file)
    }

    #[test]
    fn a_broken_archive_has_no_file() {
        let data = b"some data that repeats, some data that repeats".repeat(20);
        for packed in [false, true] {
            let good = archive(&[("a.exe", &data)], packed);
            assert_eq!(read(&good), Ok(data.clone()));
            let mut comment = good.clone();
            let size = comment.len();
            comment[size - 2] = 3;
            comment.extend(b"abc");
            assert_eq!(read(&comment), Ok(data.clone()));
            for end in 0..good.len() {
                assert!(read(&good[..end]).is_err(), "{end}");
            }
            assert_eq!(read(&good.repeat(2)), Err(BROKEN));
            // No byte makes it read out of its bounds, or gives other content.
            for at in 0..good.len() {
                let mut broken = good.clone();
                broken[at] ^= 0x81;
                if let Ok(found) = read(&broken) {
                    assert_eq!(found, data, "{at}");
                }
            }
            for files in [
                &[("a.exe", &data[..]), ("b.exe", b"x")][..],
                &[("../a.exe", b"x")],
                &[],
            ] {
                assert!(read(&archive(files, packed)).is_err());
            }
        }
    }
}
