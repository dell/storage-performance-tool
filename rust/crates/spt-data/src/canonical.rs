//! Random access to an integrity manifest that was checked completely. What
//! was checked is private, since a later step may delete what it names.
use crate::SizeBounds;
use crate::manifest::{MAX_ROW, Starts, Storage, open_inventory, read_at, resident};
use spt_integrity::{
    Completion, Error, Evidence, Producer, Record, publish::unnamed, record_length, scan,
};
use std::{
    fs::File,
    io::{Read, Seek, copy},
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
/// committed.
pub fn visit_manifest(
    path: &Path,
    origin: Option<&Origin>,
    mut visit: impl FnMut(&Record, &[u8]) -> Result<(), String>,
) -> Result<(), String> {
    let (file, claim) = claimed(path, origin)?;
    let evidence = check(&file, |record, _, line| {
        visit(record, line).map_err(Error::Invalid)
    })?;
    if let Some(claim) = claim {
        claim.matches(&evidence).map_err(uncommitted)?;
    }
    Ok(())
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
        let (manifest, evidence) = Self::index(file, bytes, stop)?;
        if let Some(claim) = claim {
            claim.matches(&evidence).map_err(uncommitted)?;
        }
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
        // Offsets are relative to the file, so keep the header as well.
        let mut whole = true;
        let evidence = check(&file, |record, offset, line| {
            if sizes.items.is_multiple_of(4096) && stop() {
                return Err(Error::Cancelled);
            }
            starts.add(sizes.items, offset);
            sizes.record(record.size);
            if let Some(bytes) = &mut cached {
                if bytes.is_empty() {
                    bytes.resize(offset as usize, 0);
                }
                whole &= bytes.len() + line.len() <= length as usize;
                bytes.extend_from_slice(line);
            }
            Ok(())
        })?;
        if evidence.bytes != length || !whole {
            return Err("the integrity manifest changed while it was read".into());
        }
        let storage = cached.map_or(Storage::Disk(file), Storage::Memory);
        let manifest = Self {
            storage,
            starts,
            sizes,
        };
        Ok((manifest, evidence))
    }

    pub(crate) fn sizes(&self) -> &SizeBounds {
        &self.sizes
    }

    pub(crate) fn record(&self, index: u64) -> Result<Record, String> {
        if index >= self.sizes.items {
            return Err("integrity manifest index out of range".into());
        }
        let (mut offset, mut skip) = self.starts.find(index);
        let changed = || "the integrity manifest changed while it was read".to_owned();
        // Skip to the record in `bytes`, or return the length of what
        // precedes the first incomplete one.
        let mut find = |bytes: &[u8]| {
            let mut start = 0;
            while let Some(n) = record_length(&bytes[start..]) {
                if skip == 0 {
                    let record = Record::decode(&bytes[start..start + n], index + 2);
                    return Ok(record.map_err(|e| e.to_string()));
                }
                skip -= 1;
                start += n;
            }
            Err(start)
        };
        match &self.storage {
            Storage::Memory(bytes) => {
                find(&bytes[offset as usize..]).unwrap_or_else(|_| Err(changed()))
            }
            Storage::Disk(file) => {
                let mut buf = [0; MAX_ROW];
                let mut used = 0;
                loop {
                    let n = read_at(file, &mut buf[used..], offset)
                        .map_err(|_| "cannot read the integrity manifest")?;
                    if n == 0 {
                        return Err(changed());
                    }
                    offset += n as u64;
                    used += n;
                    match find(&buf[..used]) {
                        Ok(record) => return record,
                        Err(start) => {
                            buf.copy_within(start..used, 0);
                            used -= start;
                        }
                    }
                }
            }
        }
    }
}

fn uncommitted(error: Error) -> String {
    format!("integrity input is not committed by the expected producer: {error}")
}
