//! Legacy CsvItemInput and DataItemImpl records, not integrity manifests.
//! No header, quoting or skipped lines. Never include input text in errors.
use crate::{SizeBounds, State};
use spt_core::buckets::Buckets;
use spt_integrity::publish::{open, read_at};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, Write};

pub const MAX_ROW: usize = 8192;
const CACHE_BYTES: u64 = 4 * 1024 * 1024;
const MAX_OFFSETS: usize = 1 << 18;

/// What a whole list has to know about one of its rows.
struct Listed<'a> {
    size: u64,
    name: &'a str,
    /// It names a part that its object does not have.
    odd: bool,
}

/// Returns the row's length and what it lists, or nothing at the end.
fn read_row<'a>(
    reader: &mut impl BufRead,
    line: &'a mut Vec<u8>,
    count: u64,
) -> Result<(usize, Option<Listed<'a>>), String> {
    line.clear();
    let n = reader
        .by_ref()
        .take(MAX_ROW as u64 + 1)
        .read_until(b'\n', line)
        .map_err(|_| format!("cannot read items file line {}", count + 1))?;
    if n == 0 {
        return Ok((0, None));
    }
    if n > MAX_ROW {
        return Err(format!(
            "items file line {} exceeds {MAX_ROW} bytes",
            count + 1
        ));
    }
    let row = Row::parse(line, count)?;
    let listed = Listed {
        size: row.size as u64,
        name: row.name,
        odd: row.is_odd(),
    };
    Ok((n, Some(listed)))
}

/// Read the listed size under the same validation as workload preparation.
pub fn item_size(row: &[u8]) -> Option<u64> {
    Row::parse(row, 0).ok().map(|r| r.size as u64)
}

/// Open a list of the objects that a mixed step finds in its buckets.
pub fn open_existing(path: &std::path::Path) -> Result<File, String> {
    open(path).map_err(|e| match e.kind() {
        io::ErrorKind::NotFound => "was not found".into(),
        kind => format!("could not be opened ({kind})"),
    })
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

pub(crate) enum Storage {
    Memory(Vec<u8>),
    Disk(File),
}

/// Row offsets, thinned at each doubling to bound their memory.
pub(crate) struct Starts {
    offsets: Vec<u64>,
    stride: u64,
}

impl Starts {
    pub(crate) fn new() -> Self {
        Self {
            offsets: Vec::new(),
            stride: 1,
        }
    }

    pub(crate) fn add(&mut self, row: u64, offset: u64) {
        if !row.is_multiple_of(self.stride) {
            return;
        }
        if self.offsets.len() == MAX_OFFSETS {
            for i in 0..MAX_OFFSETS / 2 {
                self.offsets[i] = self.offsets[i * 2];
            }
            self.offsets.truncate(MAX_OFFSETS / 2);
            self.stride *= 2;
        }
        self.offsets.push(offset);
    }

    /// The nearest known offset, and how many rows lie between.
    #[inline]
    pub(crate) fn find(&self, row: u64) -> (u64, u64) {
        let offset = self.offsets[(row / self.stride) as usize];
        (offset, row % self.stride)
    }
}

/// Files up to this size stay in memory.
pub(crate) fn resident(bytes: u64) -> Option<Vec<u8>> {
    (bytes <= CACHE_BYTES).then(|| Vec::with_capacity(bytes as usize))
}

/// Small hot sets stay resident. Larger files use independent positioned
/// reads, with no shared seek cursor. Keep the input immutable until all
/// shards have finished.
pub(crate) struct Manifest {
    storage: Storage,
    starts: Starts,
    sizes: SizeBounds,
    /// Whether any row names an object without a path of its own.
    bare: bool,
    /// Those that the paths of the others start with.
    buckets: Buckets,
    /// The first row that names a part that its object does not have.
    odd: Option<u64>,
}

impl Manifest {
    pub(crate) fn from_file(file: File, cancelled: impl FnMut() -> bool) -> Result<Self, String> {
        Self::visited(file, cancelled, |_, _| {})
    }

    /// The same, and show `visit` the name and the size in each row.
    pub(crate) fn visited(
        file: File,
        mut cancelled: impl FnMut() -> bool,
        mut visit: impl FnMut(&str, u64),
    ) -> Result<Self, String> {
        let meta = file.metadata().map_err(|_| "cannot inspect items file")?;
        if !meta.is_file() {
            return Err("items file must be a regular file".into());
        }
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        let mut cached = resident(meta.len());
        let mut starts = Starts::new();
        let mut sizes = SizeBounds::default();
        let mut bare = false;
        let mut buckets = Buckets::default();
        let mut odd = None;
        let mut pos = 0u64;
        let mut line = Vec::new();
        loop {
            if cancelled() {
                return Err("inventory preparation cancelled".into());
            }
            let count = sizes.items;
            let (n, listed) = read_row(&mut reader, &mut line, count)?;
            let Some(listed) = listed else {
                break;
            };
            sizes.record(listed.size);
            visit(listed.name, listed.size);
            if listed.odd {
                odd.get_or_insert(count);
            }
            if has_path(listed.name) {
                buckets.add(first_segment(listed.name));
            } else {
                bare = true;
            }
            starts.add(count, pos);
            pos += n as u64;
            if pos > meta.len() {
                return Err("items file changed during preparation".into());
            }
            if let Some(bytes) = &mut cached {
                bytes.extend_from_slice(&line);
            }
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
            starts,
            sizes,
            bare,
            buckets,
            odd,
        })
    }

    pub(crate) fn odd(&self) -> Option<u64> {
        self.odd
    }

    pub(crate) fn buckets(&self) -> &Buckets {
        &self.buckets
    }

    pub(crate) fn has_bare(&self) -> bool {
        self.bare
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
        let (pos, mut skip) = self.starts.find(index);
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

/// Whether the name of an existing object is a whole path. As in
/// OperationImpl, no configured one comes before it then.
#[inline]
pub(crate) fn has_path(name: &str) -> bool {
    name.rfind('/').is_some_and(|i| i > 0)
}

/// The bucket of a request path, which can lack its first slash.
pub(crate) fn first_segment(path: &str) -> &str {
    let path = path.strip_prefix('/').unwrap_or(path);
    path.split_once('/').map_or(path, |(bucket, _)| bucket)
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

    /// Whether it names a part that its object does not have.
    pub(crate) fn is_odd(&self) -> bool {
        self.mask != "0" && State::listed(self).is_none()
    }

    /// A new object with these settings, no part of which has had an update.
    pub(crate) fn whole(self) -> Self {
        Self { mask: "0", ..self }
    }

    /// A bit for each cell of the object that has another layer, if there can be
    /// so many. The text is that of the bytes of a Java BitSet.
    pub(crate) fn mask(&self) -> Option<u64> {
        let mut mask = 0;
        let (odd, rest) = self.mask.split_at(self.mask.len() % 2);
        let pairs = rest.as_bytes().chunks(2);
        let pairs = pairs.map(|pair| std::str::from_utf8(pair).unwrap_or_default());
        let bytes = Some(odd).filter(|odd| !odd.is_empty()).into_iter();
        for (i, text) in bytes.chain(pairs).enumerate() {
            let byte = u64::from_str_radix(text, 16).ok()?;
            if byte != 0 {
                mask |= byte.checked_shl(8 * u32::try_from(i).ok()?)?;
            }
        }
        Some(mask)
    }

    /// Write the row for the object at `path`, which has this `size` now.
    pub(crate) fn write(&self, out: &mut impl Write, path: &str, size: usize) -> io::Result<()> {
        if size != self.size
            && let Some(state) = State::listed(self)
        {
            return writeln!(out, "{path},{}", state.resized(size as u64));
        }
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
