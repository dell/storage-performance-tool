//! Random access to an integrity manifest that was checked completely. What
//! was checked is private, since a later step may delete what it names.
use crate::manifest::{MAX_ROW, Starts, Storage, resident};
use crate::{MANIFEST_HEADER, SizeBounds, UNLISTED};
use spt_core::{buckets::Buckets, versions};
use spt_integrity::{
    Completion, Error, Evidence, Producer, Proven, Record,
    publish::{Staged, open as open_inventory, read_at, unnamed},
    record_length, scan,
};
use std::{
    fs::File,
    io::{Read, Seek, Write, copy},
    ops::Range,
    path::Path,
};

/// Who must have committed a manifest.
pub struct Origin {
    pub run_id: i64,
    pub kind: Producer,
    pub producer: String,
}

pub(crate) struct Canonical {
    storage: Storage,
    starts: Starts,
    sizes: SizeBounds,
    /// An item file cannot have the name of each object.
    unlisted: bool,
    /// It cannot have each version.
    unversioned: bool,
    /// There are any.
    versioned: bool,
    buckets: Buckets,
    /// Who has committed it, if that was asked for.
    claim: Option<Completion>,
}

/// Read what `origin` committed about the manifest at `path`, and open it.
fn claimed(path: &Path, origin: Option<&Origin>) -> Result<(File, Option<Completion>), String> {
    let claim = origin
        .map(|o| Completion::claim(path, o.run_id, o.kind, &o.producer))
        .transpose()
        .map_err(uncommitted)?;
    let file = open_inventory(path)
        .map_err(|e| format!("cannot open the integrity manifest ({})", e.kind()))?;
    Ok((file, claim))
}

pub(crate) fn length(file: &File) -> Result<u64, String> {
    let meta = file
        .metadata()
        .map_err(|_| "cannot inspect the integrity manifest")?;
    if !meta.is_file() {
        return Err("the integrity manifest must be a regular file".into());
    }
    Ok(meta.len())
}

/// Whether a list of objects is an integrity manifest and not an ordinary
/// item file, whose rows can never look like the header of one. The next
/// read starts at the beginning of the file.
pub fn is_manifest(mut file: &File) -> bool {
    let mut start = [0; MANIFEST_HEADER.len()];
    let mut used = 0;
    while let Ok(n @ 1..) = read_at(file, &mut start[used..], used as u64) {
        used += n;
    }
    // Reading at an offset moves the cursor on Windows.
    let _ = file.rewind();
    start == *MANIFEST_HEADER
}

/// Copy a manifest that is too large for memory. Other processes can change
/// the file at `path` at any time.
fn private(file: File, path: &Path, stop: &dyn Fn() -> bool) -> Result<File, String> {
    let mut own = path
        .parent()
        .and_then(|dir| unnamed(dir).ok())
        .map_or_else(|| unnamed(&std::env::temp_dir()), Ok)
        .map_err(|e| e.to_string())?;
    let failed = |e: std::io::Error| format!("cannot copy the integrity manifest ({})", e.kind());
    while !stop() {
        if copy(&mut (&file).take(16 << 20), &mut own).map_err(failed)? == 0 {
            own.rewind().map_err(failed)?;
            return Ok(own);
        }
    }
    Err(Error::Cancelled.to_string())
}

/// Check a manifest completely, and visit each record with its offset and
/// exact bytes.
fn check(
    file: &File,
    mut visit: impl FnMut(&Record, u64, &[u8]) -> Result<(), Error>,
) -> Result<Evidence, String> {
    let bytes = length(file)?;
    let mut row: u64 = 1;
    let evidence = scan(file, |record, offset, line| {
        row += 1;
        if line.len() > MAX_ROW {
            return Err(Error::Invalid(format!(
                "manifest record {row} is longer than {MAX_ROW} bytes"
            )));
        }
        visit(record, offset, line)
    })
    .map_err(|e| e.to_string())?;
    if evidence.bytes != bytes {
        return Err("the integrity manifest changed while it was read".into());
    }
    Ok(evidence)
}

/// Visit every record of the manifest at `path` with its exact bytes. An
/// error can come after the last one, when the content is not what `origin`
/// committed. Returns the file, which may soon have another name or none.
pub fn visit_manifest(
    path: &Path,
    origin: Option<&Origin>,
    mut visit: impl FnMut(&Record, &[u8]) -> Result<(), String>,
) -> Result<Proven, String> {
    let (file, claim) = claimed(path, origin)?;
    let evidence = check(&file, |record, _, line| {
        visit(record, line).map_err(Error::Invalid)
    })?;
    if let Some(claim) = claim {
        claim.matches(&evidence).map_err(uncommitted)?;
    }
    Ok(Proven::new(file, evidence))
}

impl Canonical {
    /// The same pass checks the content against its completion record.
    pub(crate) fn open(
        path: &Path,
        origin: Option<&Origin>,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, String> {
        let (file, claim) = claimed(path, origin)?;
        let mut file = file;
        let mut bytes = length(&file)?;
        if resident(bytes).is_none() {
            file = private(file, path, stop)?;
            bytes = length(&file)?;
        }
        let (mut manifest, evidence) = Self::index(file, bytes, stop)?;
        if let Some(claim) = &claim {
            claim.matches(&evidence).map_err(uncommitted)?;
        }
        manifest.claim = claim;
        Ok(manifest)
    }

    /// Nobody else may have access to a `file` whose `length` is too large
    /// for memory.
    pub(crate) fn index(
        file: File,
        length: u64,
        stop: &dyn Fn() -> bool,
    ) -> Result<(Self, Evidence), String> {
        let mut cached = resident(length);
        let mut starts = Starts::new();
        let mut sizes = SizeBounds::default();
        let (mut unlisted, mut unversioned, mut versioned) = (false, false, false);
        let mut buckets = Buckets::default();
        let changed = "the integrity manifest changed while it was read";
        // Offsets are relative to the file, so keep the header as well.
        let evidence = check(&file, |record, offset, line| {
            if sizes.items.is_multiple_of(4096) && stop() {
                return Err(Error::Cancelled);
            }
            starts.add(sizes.items, offset);
            sizes.record(record.size);
            unlisted |= record.key.contains(UNLISTED) || record.bucket.contains(UNLISTED);
            unversioned |= !versions::can_be_listed(&record.version);
            versioned |= !record.version.is_empty();
            buckets.add(&record.bucket);
            if let Some(bytes) = &mut cached {
                if bytes.is_empty() {
                    bytes.resize(offset as usize, 0);
                }
                if bytes.len() + line.len() > length as usize {
                    return Err(Error::Invalid(changed.into()));
                }
                bytes.extend_from_slice(line);
            }
            Ok(())
        })?;
        if evidence.bytes != length {
            return Err(changed.into());
        }
        let storage = cached.map_or(Storage::Disk(file), Storage::Memory);
        let manifest = Self {
            storage,
            starts,
            sizes,
            unlisted,
            unversioned,
            versioned,
            buckets,
            claim: None,
        };
        Ok((manifest, evidence))
    }

    pub(crate) fn sizes(&self) -> &SizeBounds {
        &self.sizes
    }

    pub(crate) fn buckets(&self) -> &Buckets {
        &self.buckets
    }

    pub(crate) fn has_unlisted(&self, versions: bool) -> bool {
        self.unlisted || (versions && self.unversioned)
    }

    pub(crate) fn has_versions(&self) -> bool {
        self.versioned
    }

    pub(crate) fn record(&self, index: u64) -> Result<Record, String> {
        let mut found = None;
        self.visit(index..index.saturating_add(1), |record| {
            found = Some(record);
            Ok(())
        })?;
        found.ok_or_else(|| "integrity manifest index out of range".into())
    }

    /// Visit the records in `rows`, in this order.
    pub(crate) fn visit(
        &self,
        rows: Range<u64>,
        mut visit: impl FnMut(Record) -> Result<(), String>,
    ) -> Result<(), String> {
        if rows.end > self.sizes.items {
            return Err("integrity manifest index out of range".into());
        }
        if rows.is_empty() {
            return Ok(());
        }
        let (mut offset, skip) = self.starts.find(rows.start);
        let mut row = rows.start - skip;
        // Returns what precedes the first record that `bytes` has no end of,
        // and whether all are visited.
        let mut take = |bytes: &[u8]| {
            let mut start = 0;
            while row < rows.end
                && let Some(n) = record_length(&bytes[start..])
            {
                if row >= rows.start {
                    let record = Record::decode(&bytes[start..start + n], row + 2);
                    visit(record.map_err(|e| e.to_string())?)?;
                }
                row += 1;
                start += n;
            }
            Ok::<_, String>((start, row == rows.end))
        };
        let changed = || Err("the integrity manifest changed while it was read".to_owned());
        match &self.storage {
            Storage::Memory(bytes) => match take(&bytes[offset as usize..])? {
                (_, true) => Ok(()),
                _ => changed(),
            },
            Storage::Disk(file) => {
                let mut buf = [0; MAX_ROW];
                let mut used = 0;
                loop {
                    let n = read_at(file, &mut buf[used..], offset)
                        .map_err(|_| "cannot read the integrity manifest")?;
                    if n == 0 {
                        return changed();
                    }
                    offset += n as u64;
                    used += n;
                    let (start, done) = take(&buf[..used])?;
                    if done {
                        return Ok(());
                    }
                    buf.copy_within(start..used, 0);
                    used -= start;
                }
            }
        }
    }

    /// Commit a copy of the manifest at a free `path`, as its producer did.
    pub(crate) fn retain(&self, path: &Path) -> Result<Completion, String> {
        let claim = self.claim.as_ref().ok_or(
            "a copy of the integrity manifest needs the completion record of its producer",
        )?;
        let mut staged = Staged::new(path.parent().unwrap_or(Path::new(".")))
            .map_err(|e| format!("cannot keep the integrity manifest: {e}"))?;
        let out = staged.file();
        let written = match &self.storage {
            // Only the records are kept as they are.
            Storage::Memory(bytes) => out.write_all(MANIFEST_HEADER).and_then(|()| {
                out.write_all(bytes.get(MANIFEST_HEADER.len()..).unwrap_or_default())
            }),
            Storage::Disk(file) => (|| {
                let mut buf = vec![0; 64 << 10];
                let mut offset = 0;
                loop {
                    match read_at(file, &mut buf, offset)? {
                        0 => return Ok(()),
                        n => out.write_all(&buf[..n])?,
                    }
                    offset = out.stream_position()?;
                }
            })(),
        };
        written.map_err(|e| format!("cannot keep the integrity manifest ({})", e.kind()))?;
        staged
            .create(path)
            .and_then(|()| claim.retain(path))
            .map_err(|e| format!("cannot keep the integrity manifest: {e}"))
    }
}

fn uncommitted(error: Error) -> String {
    format!("integrity input is not committed by the expected producer: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_that_grows_while_it_is_read_is_refused() {
        let mut file = tempfile::tempfile().unwrap();
        let mut text = b"bucket,key,size,version_id\n".to_vec();
        let mut index = |rows: std::ops::Range<u32>, length: Option<u64>| {
            rows.for_each(|i| text.extend(format!("b,k{i:05},1,\n").bytes()));
            std::io::Write::write_all(&mut file, &text).unwrap();
            text.clear();
            let mut own = file.try_clone().unwrap();
            own.rewind().unwrap();
            let length = length.unwrap_or_else(|| own.metadata().unwrap().len());
            Canonical::index(own, length, &|| false).map(|(manifest, _)| manifest.sizes.items)
        };
        assert_eq!(index(0..10, None), Ok(10));
        let opened = 27 + 10 * 12;
        assert!(index(10..20, Some(opened)).unwrap_err().contains("changed"));
        assert_eq!(index(20..20, None), Ok(20));
        // It may never end, so nobody waits for that.
        assert!(
            index(20..400_000, Some(opened))
                .unwrap_err()
                .contains("changed")
        );
        assert!(file.stream_position().unwrap() < 1 << 20);
    }
}
