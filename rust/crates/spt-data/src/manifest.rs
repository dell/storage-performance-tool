//! Legacy CsvItemInput and DataItemImpl records, not integrity manifests.
//! No header, quoting or skipped lines. Never include input text in errors.
use crate::SizeBounds;
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, Write};

pub const MAX_ROW: usize = 8192;
const CACHE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_OFFSETS: usize = 1 << 18;

/// Returns the row's length and item size, or no length at the end.
fn read_row(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    count: u64,
) -> Result<(usize, u64), String> {
    line.clear();
    let n = reader
        .by_ref()
        .take(MAX_ROW as u64 + 1)
        .read_until(b'\n', line)
        .map_err(|_| format!("cannot read items file line {}", count + 1))?;
    if n == 0 {
        return Ok((0, 0));
    }
    if n > MAX_ROW {
        return Err(format!(
            "items file line {} exceeds {MAX_ROW} bytes",
            count + 1
        ));
    }
    let size = Row::parse(line, count)?.size;
    Ok((n, size as u64))
}

/// Read the listed size under the same validation as workload preparation.
pub fn item_size(row: &[u8]) -> Option<u64> {
    Row::parse(row, 0).ok().map(|r| r.size as u64)
}

/// Open for validation by the inventory reader. A named pipe must reach
/// the regular-file check without waiting for a writer.
pub fn open_inventory(path: &std::path::Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        Ok(rustix::fs::open(path, flags, Mode::empty())?.into())
    }
    #[cfg(not(unix))]
    File::open(path)
}

/// Visit validated legacy rows in file order, preserving their original
/// bytes (including line endings). The caller must keep the file immutable.
pub fn visit_inventory(
    mut file: File,
    mut visit: impl FnMut(u64, &[u8]) -> Result<(), String>,
) -> Result<u64, String> {
    let meta = file.metadata().map_err(|_| "cannot inspect items file")?;
    if !meta.is_file() {
        return Err("items file must be a regular file".into());
    }
    file.rewind().map_err(|_| "cannot rewind items file")?;
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut line = Vec::new();
    let mut count = 0;
    let mut remaining = meta.len();
    while read_row(&mut reader, &mut line, count)?.0 != 0 {
        remaining = remaining
            .checked_sub(line.len() as u64)
            .ok_or("items file changed during preparation")?;
        visit(count, &line)?;
        count += 1;
    }
    if remaining != 0 {
        return Err("items file changed during preparation".into());
    }
    Ok(count)
}

enum Storage {
    Memory(Vec<u8>),
    Disk(File),
}

/// Small hot sets stay resident. For arbitrarily large files, thin the index
/// at each doubling and use independent positioned reads, with no shared seek
/// cursor. Keep the input immutable until all shards have finished.
pub(crate) struct Manifest {
    storage: Storage,
    offsets: Vec<u64>,
    stride: u64,
    sizes: SizeBounds,
}

impl Manifest {
    pub(crate) fn open(path: &str) -> Result<Self, String> {
        let file = open_inventory(path.as_ref())
            .map_err(|e| format!("cannot open items file ({})", e.kind()))?;
        Self::from_file(file, || false)
    }

    pub(crate) fn from_file(
        file: File,
        mut cancelled: impl FnMut() -> bool,
    ) -> Result<Self, String> {
        let meta = file.metadata().map_err(|_| "cannot inspect items file")?;
        if !meta.is_file() {
            return Err("items file must be a regular file".into());
        }
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        let mut cached = if meta.len() <= CACHE_BYTES {
            Some(Vec::with_capacity(meta.len() as usize))
        } else {
            None
        };
        let mut offsets = Vec::new();
        let mut stride = 1u64;
        let mut sizes = SizeBounds::default();
        let mut pos = 0u64;
        let mut line = Vec::new();
        loop {
            if cancelled() {
                return Err("inventory preparation cancelled".into());
            }
            let count = sizes.items;
            let (n, size) = read_row(&mut reader, &mut line, count)?;
            if n == 0 {
                break;
            }
            if count.is_multiple_of(stride) {
                if offsets.len() == MAX_OFFSETS {
                    for i in 0..MAX_OFFSETS / 2 {
                        offsets[i] = offsets[i * 2];
                    }
                    offsets.truncate(MAX_OFFSETS / 2);
                    stride *= 2;
                }
                offsets.push(pos);
            }
            pos += n as u64;
            if pos > meta.len() {
                return Err("items file changed during preparation".into());
            }
            if let Some(bytes) = &mut cached {
                bytes.extend_from_slice(&line);
            }
            sizes.record(size);
        }
        if pos != meta.len() {
            return Err("items file changed during preparation".into());
        }
        let storage = match cached {
            Some(bytes) => Storage::Memory(bytes),
            None => Storage::Disk(reader.into_inner()),
        };
        Ok(Self {
            storage,
            offsets,
            stride,
            sizes,
        })
    }

    pub(crate) fn len(&self) -> u64 {
        self.sizes.items
    }

    pub(crate) fn sizes(&self) -> &SizeBounds {
        &self.sizes
    }

    pub(crate) fn with_row<T>(
        &self,
        index: u64,
        f: impl FnOnce(Row<'_>) -> T,
    ) -> Result<T, String> {
        if index >= self.sizes.items {
            return Err("items file index out of range".into());
        }
        let pos = self.offsets[(index / self.stride) as usize];
        let mut skip = index % self.stride;
        match &self.storage {
            Storage::Memory(bytes) => {
                let line = bytes[pos as usize..]
                    .split(|b| *b == b'\n')
                    .nth(skip as usize)
                    .ok_or("missing items file row")?;
                Ok(f(Row::parse(line, index)?))
            }
            Storage::Disk(file) => {
                let mut buf = [0; MAX_ROW];
                let mut offset = pos;
                let mut used = 0;
                loop {
                    let n = read_at(file, &mut buf[used..], offset)
                        .map_err(|_| format!("cannot read items file line {}", index + 1))?;
                    offset += n as u64;
                    used += n;
                    let mut start = 0;
                    for (i, b) in buf[..used].iter().enumerate() {
                        if *b == b'\n' {
                            if skip == 0 {
                                return Ok(f(Row::parse(&buf[start..i], index)?));
                            }
                            skip -= 1;
                            start = i + 1;
                        }
                    }
                    if n == 0 {
                        if skip != 0 || start == used {
                            return Err("items file truncated".into());
                        }
                        return Ok(f(Row::parse(&buf[start..used], index)?));
                    }
                    buf.copy_within(start..used, 0);
                    used -= start;
                }
            }
        }
    }
}

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(buf, offset)
}
#[cfg(windows)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(buf, offset)
}

pub(crate) struct Row<'a> {
    pub name: &'a str,
    pub offset: u64,
    pub size: usize,
    pub layer: i32,
    mask: &'a str,
}

impl<'a> Row<'a> {
    pub(crate) fn parse(bytes: &'a [u8], index: u64) -> Result<Self, String> {
        let invalid = || format!("items file line {} is not a valid item", index + 1);
        let line = std::str::from_utf8(bytes)
            .map_err(|_| invalid())?
            .trim_end_matches(['\r', '\n']);
        if line.trim().is_empty() {
            return Err(format!("items file line {} is blank", index + 1));
        }
        let mut fields = line.splitn(4, ',');
        let name = fields.next().ok_or_else(invalid)?;
        if name.is_empty() || name.contains(['\r', '\n']) {
            return Err(invalid());
        }
        let offset = i64::from_str_radix(fields.next().ok_or_else(invalid)?, 16)
            .map_err(|_| invalid())? as u64
            & i64::MAX as u64;
        let size = fields
            .next()
            .ok_or_else(invalid)?
            .parse::<i64>()
            .map_err(|_| invalid())?;
        let size = usize::try_from(size).map_err(|_| invalid())?;
        let (layer, mask) = fields
            .next()
            .and_then(|s| s.split_once('/'))
            .ok_or_else(invalid)?;
        let layer = i32::from_str_radix(layer, 16).map_err(|_| invalid())?;
        if !mask.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(invalid());
        }
        Ok(Self {
            name,
            offset,
            size,
            layer,
            mask,
        })
    }

    pub(crate) fn write(&self, out: &mut impl Write, path: &str, size: usize) -> io::Result<()> {
        write!(out, "{path},{:x},{size},{:x}/", self.offset, self.layer)?;
        // Java Hex.decodeHex pads odd strings on the left. BitSet.toByteArray
        // removes trailing zero bytes (little endian), not leading zeroes.
        let mut mask = self.mask;
        while let Some(shorter) = mask.strip_suffix("00") {
            mask = shorter;
        }
        if mask.is_empty() || mask == "0" {
            return writeln!(out, "0");
        }
        if mask.len() % 2 == 1 {
            out.write_all(b"0")?;
        }
        for b in mask.bytes() {
            out.write_all(&[b.to_ascii_lowercase()])?;
        }
        writeln!(out)
    }
}
