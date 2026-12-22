//! Terminal evidence can only be read from descriptors registered by the
//! driver. Neither direction accepts a caller-supplied filesystem name.
use super::super::{
    Artifact, Controller, Phase,
    wire::{Fetch, Part, step_request::Action},
};
use crate::inventory::CHUNK_BYTES;
use aws_lc_rs::digest::{Context, SHA256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Read, Seek, Write},
};

pub struct Finished {
    pub(super) success: bool,
    files: BTreeMap<Artifact, File>,
    current: Option<Stream>,
}

struct Stream {
    artifact: Artifact,
    offset: u64,
    size: u64,
    hash: Context,
}

impl Finished {
    pub fn new(success: bool) -> Self {
        Self {
            success,
            files: BTreeMap::new(),
            current: None,
        }
    }

    /// Supply a sealed regular file. Keep no writable handle to it.
    pub fn attach(&mut self, kind: Artifact, mut file: File) -> Result<(), &'static str> {
        if kind == Artifact::Unknown
            || self.files.contains_key(&kind)
            || !file.metadata().is_ok_and(|m| m.is_file())
            || file.rewind().is_err()
        {
            return Err("invalid terminal artifact");
        }
        self.files.insert(kind, file);
        Ok(())
    }

    pub(super) fn read(&mut self, fetch: Fetch) -> Option<Part> {
        let kind = fetch.artifact();
        if kind == Artifact::Unknown {
            return None;
        }
        let mut part = Part {
            artifact: fetch.artifact,
            offset: fetch.offset,
            ..Default::default()
        };
        if self.current.is_none() && fetch.offset == 0 {
            let Some(file) = self.files.get_mut(&kind) else {
                part.absent = true;
                return Some(part);
            };
            file.rewind().ok()?;
            self.current = Some(Stream {
                artifact: kind,
                offset: 0,
                size: file.metadata().ok()?.len(),
                hash: Context::new(&SHA256),
            });
        }
        let mut stream = self.current.take()?;
        if stream.artifact != kind || stream.offset != fetch.offset {
            return None;
        }
        let file = self.files.get_mut(&kind)?;
        part.size = stream.size;
        let n = (stream.size - stream.offset).min(CHUNK_BYTES as u64) as usize;
        part.data.resize(n, 0);
        file.read_exact(&mut part.data).ok()?;
        stream.hash.update(&part.data);
        stream.offset += n as u64;
        if stream.offset == stream.size {
            if file.metadata().ok()?.len() != stream.size {
                return None;
            }
            part.sha256 = stream.hash.finish().as_ref().to_vec();
        } else {
            self.current = Some(stream);
        }
        Some(part)
    }
}

const INVALID: &str = "invalid worker artifact";
struct Copy {
    file: File,
    hash: Context,
    size: u64,
    offset: u64,
}

impl Copy {
    fn append(copy: Option<Self>, part: Part) -> Result<Self, &'static str> {
        let mut copy = match copy {
            Some(copy) => copy,
            None => Self {
                file: tempfile::tempfile().map_err(|_| "cannot create artifact copy")?,
                hash: Context::new(&SHA256),
                size: part.size,
                offset: 0,
            },
        };
        if part.offset != copy.offset
            || part.size != copy.size
            || part.data.len() as u64 != (copy.size - copy.offset).min(CHUNK_BYTES as u64)
        {
            return Err(INVALID);
        }
        copy.hash.update(&part.data);
        copy.offset += part.data.len() as u64;
        if copy.offset == copy.size {
            if copy.hash.clone().finish().as_ref() != part.sha256 {
                return Err(INVALID);
            }
        } else if !part.sha256.is_empty() {
            return Err(INVALID);
        }
        copy.file
            .write_all(&part.data)
            .map_err(|_| "cannot write artifact copy")?;
        if copy.offset == copy.size {
            copy.file
                .rewind()
                .map_err(|_| "cannot rewind artifact copy")?;
        }
        Ok(copy)
    }
}

impl Controller {
    /// Return a private, verified file at offset zero. An absent optional
    /// artifact is distinct from an empty file or an incomplete transfer.
    pub async fn fetch(
        &mut self,
        step: u64,
        kind: Artifact,
        budget: u64,
    ) -> Result<Option<File>, &'static str> {
        if kind == Artifact::Unknown {
            return Err(INVALID);
        }
        let mut offset = 0;
        let mut copy = None;
        loop {
            let reply = self
                .exchange(
                    step,
                    Action::Fetch(Fetch {
                        artifact: kind.into(),
                        offset,
                    }),
                )
                .await?;
            if !matches!(reply.phase(), Phase::Succeeded | Phase::Failed) {
                return Err(INVALID);
            }
            let part = reply.part.ok_or(INVALID)?;
            if part.artifact() != kind || part.size > budget || part.offset != offset {
                return Err(INVALID);
            }
            if part.absent {
                if offset != 0 || part.size != 0 || !part.data.is_empty() || !part.sha256.is_empty()
                {
                    return Err(INVALID);
                }
                self.accept_part(reply.sequence);
                return Ok(None);
            }
            let next = tokio::task::spawn_blocking(move || Copy::append(copy, part))
                .await
                .map_err(|_| "artifact copy stopped")??;
            self.accept_part(reply.sequence);
            if next.offset == next.size {
                return Ok(Some(next.file));
            }
            offset = next.offset;
            copy = Some(next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_missing_or_changed_bytes_and_misordered_reads() {
        let mut result = Finished::new(false);
        let mut f = tempfile::tempfile().unwrap();
        f.write_all(&vec![1; CHUNK_BYTES + 1]).unwrap();
        result.attach(Artifact::Items, f).unwrap();
        let fetch = |offset| Fetch {
            artifact: Artifact::Items.into(),
            offset,
        };
        assert!(result.read(fetch(1)).is_none());
        let a = result.read(fetch(0)).unwrap();
        let b = result.read(fetch(CHUNK_BYTES as u64)).unwrap();
        assert!(Copy::append(None, b.clone()).is_err());
        let mut bad = a.clone();
        bad.data.pop();
        assert!(Copy::append(None, bad).is_err());
        let mut bad = a.clone();
        bad.data[0] = 0;
        let earlier = Copy::append(None, bad).unwrap();
        assert!(Copy::append(Some(earlier), b.clone()).is_err());
        let mut bad = b;
        bad.sha256.clear();
        assert!(Copy::append(Some(Copy::append(None, a).unwrap()), bad).is_err());
    }
}
