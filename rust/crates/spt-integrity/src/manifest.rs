//! `bucket,key,size,version_id`, ordered by the bytes of the identity, with
//! no identity twice.
use crate::{
    Context, Error, Fields, Reader,
    publish::{read_at, unnamed},
    saved, write_record,
};
use aws_lc_rs::digest::{self, SHA256};
use std::{
    collections::BinaryHeap,
    fs::File,
    io::{BufWriter, Read, Seek, Write},
    path::Path,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};

pub(crate) const DOTS: &str = "has only dots for its bucket";

/// In a request path, this is not a bucket but leads to another one.
pub(crate) fn is_dots(bucket: &str) -> bool {
    matches!(bucket, "." | "..")
}

pub const HEADER: [&str; 4] = ["bucket", "key", "size", "version_id"];
/// Records sorted in memory at a time.
const CHUNK: usize = 64 << 10;
/// Files merged at a time.
const FAN_IN: usize = 64;

/// One object and its expected size. An empty version means the latest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub bucket: String,
    pub key: String,
    pub size: u64,
    pub version: String,
}

impl Record {
    /// Decode one line of a manifest that was checked before. Errors name it
    /// as `row`.
    pub fn decode(line: &[u8], row: u64) -> Result<Self, Error> {
        let mut fields = Fields::default();
        fields
            .parse(line.strip_suffix(b"\n").unwrap_or(line))
            .map_err(|reason| Error::invalid(format!("manifest record {row} {reason}")))?;
        Self::parse(&fields, row)
    }

    fn parse(fields: &Fields, row: u64) -> Result<Self, Error> {
        let fail = |reason: &str| Error::invalid(format!("manifest record {row} {reason}"));
        let mut it = fields.iter();
        let (Some(bucket), Some(key), Some(size), Some(version), None) =
            (it.next(), it.next(), it.next(), it.next(), it.next())
        else {
            return Err(fail("must have four fields"));
        };
        if bucket.is_empty() || key.is_empty() {
            return Err(fail("has an empty bucket or key"));
        }
        // It would name an object under another bucket and key.
        if bucket.contains('/') {
            return Err(fail("has a slash in its bucket"));
        }
        if is_dots(bucket) {
            return Err(fail(DOTS));
        }
        let size = size
            .parse::<i64>()
            .ok()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| fail("has an invalid size"))?;
        Ok(Self {
            bucket: bucket.into(),
            key: key.into(),
            size,
            version: version.into(),
        })
    }

    /// Replace `buf` with `/bucket/key`.
    pub fn path(&self, buf: &mut String) {
        buf.clear();
        for part in ["/", &self.bucket, "/", &self.key] {
            buf.push_str(part);
        }
    }

    /// UTF-8 bytes order like code points, which is what Java compares.
    fn identity(&self) -> (&str, &str, &str) {
        (&self.bucket, &self.key, &self.version)
    }

    pub fn write(&self, out: &mut Vec<u8>) {
        let size = self.size.to_string();
        write_record(out, [&*self.bucket, &self.key, &size, &self.version]);
    }
}

/// Appends canonical records. The caller supplies them in order.
pub struct Writer<W: Write> {
    out: BufWriter<W>,
    line: Vec<u8>,
}

impl<W: Write> Writer<W> {
    /// Start a manifest with its header.
    pub fn new(out: W) -> Result<Self, Error> {
        let mut writer = Self::headless(out);
        write_record(&mut writer.line, HEADER);
        writer.flush_line()?;
        Ok(writer)
    }

    fn headless(out: W) -> Self {
        Self {
            out: BufWriter::with_capacity(64 << 10, out),
            line: Vec::new(),
        }
    }

    fn flush_line(&mut self) -> Result<(), Error> {
        self.out.write_all(&self.line).context("write manifest")?;
        self.line.clear();
        Ok(())
    }

    pub fn write(&mut self, record: &Record) -> Result<(), Error> {
        record.write(&mut self.line);
        self.flush_line()
    }

    pub fn finish(self) -> Result<W, Error> {
        self.out
            .into_inner()
            .map_err(|e| e.into_error())
            .context("write manifest")
    }
}

/// Reads the records after a checked header.
pub struct Manifest<R> {
    reader: Reader<R>,
}

impl<R: Read> Manifest<R> {
    pub fn new(input: R) -> Result<Self, Error> {
        Self::after_header(Reader::new(input))
    }

    /// Accept CRLF line ends and a missing final one in a file from a user.
    pub fn lenient(input: R) -> Result<Self, Error> {
        Self::after_header(Reader::lenient(input))
    }

    fn after_header(mut reader: Reader<R>) -> Result<Self, Error> {
        if !reader.read()?.is_some_and(|f| f.equal(&HEADER)) {
            return Err(Error::invalid(
                "manifest must start with the header bucket,key,size,version_id",
            ));
        }
        Ok(Self { reader })
    }

    pub fn read(&mut self) -> Result<Option<Record>, Error> {
        // The number only serves error messages.
        let row = self.reader.row() + 1;
        self.reader
            .read()?
            .map(|fields| Record::parse(fields, row))
            .transpose()
    }

    /// Whether the last record is `name,offset,size,layer/mask` from a saved
    /// `items.csv`. It would name an object that does not exist.
    pub fn has_saved_row(&self) -> bool {
        let mut fields = self.reader.fields().iter().skip(1);
        let (offset, _, layers) = (fields.next(), fields.next(), fields.next());
        offset
            .zip(layers)
            .is_some_and(|(offset, layers)| saved::is_row(offset, layers))
    }
}

/// What a completion record states about its manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Evidence {
    pub rows: u64,
    pub bytes: u64,
    pub sha256: String,
}

/// Hashes a manifest while it is written.
pub struct Sealed<W> {
    out: W,
    hash: digest::Context,
    bytes: u64,
}

impl<W: Write> Sealed<W> {
    pub fn new(out: W) -> Self {
        Self {
            out,
            hash: digest::Context::new(&SHA256),
            bytes: 0,
        }
    }

    /// What was written, with this many records.
    pub fn evidence(mut self, rows: u64) -> Result<Evidence, Error> {
        self.out.flush().context("write manifest")?;
        Ok(Evidence {
            rows,
            bytes: self.bytes,
            sha256: hex::encode(self.hash.finish()),
        })
    }
}

impl<W: Write> Write for Sealed<W> {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let n = self.out.write(data)?;
        self.hash.update(&data[..n]);
        self.bytes += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

/// A manifest that was checked and is still open. Its content can have
/// changed since, so every further use has to find the same bytes.
pub struct Proven {
    file: File,
    evidence: Evidence,
}

impl Proven {
    pub fn new(file: File, evidence: Evidence) -> Self {
        Self { file, evidence }
    }

    pub fn evidence(&self) -> &Evidence {
        &self.evidence
    }
}

/// Hashes a manifest while it is read again.
struct Again<'a> {
    file: &'a File,
    hash: digest::Context,
    bytes: u64,
    expected: &'a Evidence,
}

impl<'a> Again<'a> {
    fn new(manifest: &'a Proven) -> Self {
        Self {
            file: &manifest.file,
            hash: digest::Context::new(&SHA256),
            bytes: 0,
            expected: &manifest.evidence,
        }
    }

    /// Everything has been read.
    fn confirm(self) -> Result<(), Error> {
        let same = self.bytes == self.expected.bytes
            && hex::encode(self.hash.finish()) == self.expected.sha256;
        same.then_some(())
            .ok_or_else(|| Error::invalid("a manifest changed after it was checked"))
    }
}

impl Read for Again<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = read_at(self.file, buf, self.bytes)?;
        self.hash.update(&buf[..n]);
        self.bytes += n as u64;
        Ok(n)
    }
}

/// Check a complete manifest: exact physical form, strict order, no
/// duplicates. Two files with the same rows are therefore the same bytes.
pub fn validate(input: impl Read) -> Result<Evidence, Error> {
    scan(input, |_, _, _| Ok(()))
}

/// Like `validate`, and visit each record with its offset and exact bytes.
/// An error of the visitor ends the scan.
pub fn scan(
    input: impl Read,
    mut visit: impl FnMut(&Record, u64, &[u8]) -> Result<(), Error>,
) -> Result<Evidence, Error> {
    let mut hash = digest::Context::new(&SHA256);
    let mut bytes = 0;
    let mut manifest = Manifest::new(input)?;
    let mut canonical = Vec::new();
    write_record(&mut canonical, HEADER);
    let mut prior: Option<Record> = None;
    let mut rows = 0;
    loop {
        let raw = manifest.reader.raw();
        if raw != canonical {
            return Err(Error::invalid(format!(
                "manifest record {} is not in canonical form",
                rows + 1
            )));
        }
        if let Some(record) = &prior {
            visit(record, bytes, raw)?;
        }
        hash.update(raw);
        bytes += raw.len() as u64;
        let Some(record) = manifest.read()? else {
            break;
        };
        rows += 1;
        if let Some(prior) = &prior {
            let reason = match prior.identity().cmp(&record.identity()) {
                std::cmp::Ordering::Less => None,
                std::cmp::Ordering::Equal => Some("repeats an identity"),
                std::cmp::Ordering::Greater => Some("is out of order"),
            };
            if let Some(reason) = reason {
                return Err(Error::invalid(format!(
                    "manifest record {} {reason}",
                    rows + 1
                )));
            }
        }
        canonical.clear();
        record.write(&mut canonical);
        prior = Some(record);
    }
    Ok(Evidence {
        rows,
        bytes,
        sha256: hex::encode(hash.finish()),
    })
}

struct Head {
    record: Record,
    source: usize,
}

impl Ord for Head {
    // BinaryHeap returns the greatest element first.
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let this = (self.record.identity(), self.source);
        (other.record.identity(), other.source).cmp(&this)
    }
}

impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Head {}

/// Drops repeated identities from ordered records, and writes the first
/// `max` of the others.
struct Unique<W: Write> {
    out: Writer<W>,
    prior: Option<Record>,
    rows: u64,
    max: u64,
}

impl<W: Write> Unique<W> {
    fn new(out: Writer<W>, max: u64) -> Self {
        Self {
            out,
            prior: None,
            rows: 0,
            max,
        }
    }

    fn write(&mut self, record: Record) -> Result<(), Error> {
        if let Some(prior) = &self.prior
            && prior.identity() == record.identity()
        {
            return if prior.size == record.size {
                Ok(())
            } else {
                Err(Error::ConflictingSizes(record.into()))
            };
        }
        if self.rows < self.max {
            self.out.write(&record)?;
        }
        self.rows += 1;
        self.prior = Some(record);
        Ok(())
    }

    fn finish(self) -> Result<(W, u64), Error> {
        Ok((self.out.finish()?, self.rows))
    }
}

fn merge<W: Write>(
    chunks: Vec<File>,
    out: Writer<W>,
    max: u64,
    cancel: &AtomicBool,
) -> Result<(W, u64), Error> {
    let mut sources = Vec::with_capacity(chunks.len());
    let mut heads = BinaryHeap::with_capacity(chunks.len());
    let advance = |sources: &mut Vec<Manifest<File>>, source: usize| {
        sources[source]
            .read()
            .map(|next| next.map(|record| Head { record, source }))
    };
    for mut chunk in chunks {
        chunk.rewind().context("read sorted manifest part")?;
        // These private parts have no header.
        sources.push(Manifest {
            reader: Reader::new(chunk),
        });
        let source = sources.len() - 1;
        heads.extend(advance(&mut sources, source)?);
    }
    let mut out = Unique::new(out, max);
    while let Some(Head { record, source }) = heads.pop() {
        if out.rows.is_multiple_of(4096) && cancel.load(Relaxed) {
            return Err(Error::Cancelled);
        }
        out.write(record)?;
        heads.extend(advance(&mut sources, source)?);
    }
    out.finish()
}

/// Sort any number of records into a canonical manifest, using temporary
/// files in `dir`. Returns the records read and the ones left after removing
/// repeats. One identity with two sizes is an error.
pub fn sort<W: Write>(
    next: impl FnMut() -> Result<Option<Record>, Error>,
    dir: &Path,
    out: W,
    cancel: &AtomicBool,
) -> Result<(W, u64, u64), Error> {
    select(next, dir, out, u64::MAX, cancel)
}

/// Like `sort`, but keep only the first `max` records without repeats. The
/// returned counts include the ones left out.
pub fn select<W: Write>(
    next: impl FnMut() -> Result<Option<Record>, Error>,
    dir: &Path,
    out: W,
    max: u64,
    cancel: &AtomicBool,
) -> Result<(W, u64, u64), Error> {
    sort_parts(next, dir, out, max, cancel, CHUNK, FAN_IN)
}

fn sort_parts<W: Write>(
    mut next: impl FnMut() -> Result<Option<Record>, Error>,
    dir: &Path,
    out: W,
    max: u64,
    cancel: &AtomicBool,
    chunk: usize,
    fan_in: usize,
) -> Result<(W, u64, u64), Error> {
    // Parts at level n hold up to chunk * fan_in^n records. Merging a full
    // level at once bounds the number of open files.
    let mut levels: Vec<Vec<File>> = Vec::new();
    let mut batch = Vec::new();
    let mut rows = 0;
    loop {
        if cancel.load(Relaxed) {
            return Err(Error::Cancelled);
        }
        while batch.len() < chunk
            && let Some(record) = next()?
        {
            batch.push(record);
        }
        if batch.is_empty() {
            break;
        }
        let last = batch.len() < chunk;
        rows += batch.len() as u64;
        batch.sort_unstable_by(|a, b| a.identity().cmp(&b.identity()));
        let mut unique = Unique::new(Writer::headless(unnamed(dir)?), u64::MAX);
        for record in batch.drain(..) {
            unique.write(record)?;
        }
        let mut file = unique.finish()?.0;
        for level in 0.. {
            if level == levels.len() {
                levels.push(Vec::new());
            }
            levels[level].push(file);
            if levels[level].len() < fan_in {
                break;
            }
            let full = std::mem::take(&mut levels[level]);
            file = merge(full, Writer::headless(unnamed(dir)?), u64::MAX, cancel)?.0;
        }
        if last {
            break;
        }
    }
    let mut parts: Vec<_> = levels.into_iter().flatten().collect();
    while parts.len() > fan_in {
        // The smallest parts come first.
        let rest = parts.split_off(fan_in);
        let merged = merge(parts, Writer::headless(unnamed(dir)?), u64::MAX, cancel)?.0;
        parts = rest;
        parts.push(merged);
    }
    let (out, unique) = merge(parts, Writer::new(out)?, max, cancel)?;
    Ok((out, rows, unique))
}

/// Write the records of `input` that `verified` does not have, which must be
/// a subset with equal sizes. What was written counts only without an error.
pub fn subtract<W: Write>(
    input: &Proven,
    verified: &Proven,
    out: W,
    cancel: &AtomicBool,
) -> Result<(W, u64), Error> {
    let (mut input, mut verified) = (Again::new(input), Again::new(verified));
    let rest = difference(&mut input, &mut verified, out, cancel)?;
    input.confirm()?;
    verified.confirm()?;
    Ok(rest)
}

fn difference<W: Write>(
    input: impl Read,
    verified: impl Read,
    out: W,
    cancel: &AtomicBool,
) -> Result<(W, u64), Error> {
    let foreign = || Error::invalid("a verified object is not in the selected input");
    let mut input = Manifest::new(input)?;
    let mut verified = Manifest::new(verified)?;
    let mut out = Writer::new(out)?;
    let mut done = verified.read()?;
    let mut rows: u64 = 0;
    let mut remaining = 0;
    while let Some(record) = input.read()? {
        if rows.is_multiple_of(4096) && cancel.load(Relaxed) {
            return Err(Error::Cancelled);
        }
        rows += 1;
        match &done {
            Some(other) if other.identity() < record.identity() => return Err(foreign()),
            Some(other) if other.identity() == record.identity() => {
                if other.size != record.size {
                    return Err(Error::invalid(
                        "a verified object has another size in the selected input",
                    ));
                }
                done = verified.read()?;
            }
            _ => {
                out.write(&record)?;
                remaining += 1;
            }
        }
    }
    if done.is_some() {
        return Err(foreign());
    }
    Ok((out.finish()?, remaining))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_small_parts_merge_in_levels() {
        let dir = tempfile::tempdir().unwrap();
        let sizes = [0, 1, 3, 11, 12, 13, 47, 48, 49, 50, 191, 192, 1000];
        for (n, max) in sizes.into_iter().flat_map(|n| [(n, u64::MAX), (n, 12)]) {
            let mut keys = (0..n).chain(0..n / 2).map(|i| Record {
                bucket: "b".into(),
                key: format!("{:04}", (i * 37) % 1009),
                size: 1,
                version: String::new(),
            });
            let (out, rows, unique) = sort_parts(
                || Ok(keys.next()),
                dir.path(),
                Vec::new(),
                max,
                &AtomicBool::new(false),
                3,
                4,
            )
            .unwrap();
            assert_eq!((rows, unique), (n + n / 2, n));
            assert_eq!(validate(&*out).unwrap().rows, n.min(max));
            let mut sorted: Vec<_> = (0..n).map(|i| format!("{:04}", (i * 37) % 1009)).collect();
            sorted.sort_unstable();
            let mut kept = Manifest::new(&*out).unwrap();
            for key in sorted.iter().take(n.min(max) as usize) {
                assert_eq!(kept.read().unwrap().unwrap().key, *key);
            }
        }
    }
}
