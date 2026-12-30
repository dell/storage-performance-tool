//! Random access to an integrity manifest that was checked completely. Keep
//! the file immutable until all shards have finished.
use crate::SizeBounds;
use crate::manifest::{MAX_ROW, Starts, Storage, open_inventory, read_at, resident};
use spt_integrity::{Completion, Error, Evidence, Producer, Record, record_length, scan};
use std::{fs::File, path::Path};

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

impl Canonical {
    /// The same pass checks the content against its completion record.
    pub(crate) fn open(
        path: &Path,
        origin: Option<&Origin>,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, String> {
        let claim = origin
            .map(|o| Completion::claim(path, o.run_id, o.kind, &o.producer))
            .transpose()
            .map_err(uncommitted)?;
        let file = open_inventory(path)
            .map_err(|e| format!("cannot open the integrity manifest ({})", e.kind()))?;
        let (manifest, evidence) = Self::index(file, stop)?;
        if let Some(claim) = claim {
            claim.matches(&evidence).map_err(uncommitted)?;
        }
        Ok(manifest)
    }

    pub(crate) fn index(file: File, stop: &dyn Fn() -> bool) -> Result<(Self, Evidence), String> {
        let meta = file
            .metadata()
            .map_err(|_| "cannot inspect the integrity manifest")?;
        if !meta.is_file() {
            return Err("the integrity manifest must be a regular file".into());
        }
        let mut cached = resident(meta.len());
        let mut starts = Starts::new();
        let mut sizes = SizeBounds::default();
        // Offsets are relative to the file, so keep the header as well.
        let mut whole = true;
        let evidence = scan(&file, |record, offset, line| {
            if sizes.items.is_multiple_of(4096) && stop() {
                return Err(Error::Cancelled);
            }
            if line.len() > MAX_ROW {
                return Err(Error::Invalid(format!(
                    "manifest record {} is longer than {MAX_ROW} bytes",
                    sizes.items + 2
                )));
            }
            starts.add(sizes.items, offset);
            sizes.record(record.size);
            if let Some(bytes) = &mut cached {
                if bytes.is_empty() {
                    bytes.resize(offset as usize, 0);
                }
                whole &= bytes.len() + line.len() <= meta.len() as usize;
                bytes.extend_from_slice(line);
            }
            Ok(())
        })
        .map_err(|e| e.to_string())?;
        if evidence.bytes != meta.len() || !whole {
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
