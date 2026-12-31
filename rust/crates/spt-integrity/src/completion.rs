//! A manifest counts only together with its completion record, which is
//! published second and repeats the length and digest of the manifest.
use crate::{
    Context, Error, Evidence,
    publish::{self, Staged},
    validate,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

/// Of the stager, and of the first engines. It has no count of delete markers.
const STAGED: u32 = 1;
const VERSION: u32 = 2;
const COMPLETE: &str = "complete";
const MAX_BYTES: u64 = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Producer {
    EngineStep,
    CliStager,
}

/// Records read, left after removing repeats, and kept in the manifest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub source: u64,
    pub unique: u64,
    pub selected: u64,
    /// S3 delete markers skipped by a listing.
    pub delete_markers: u64,
}

impl Counts {
    /// Nothing was repeated or left out.
    pub fn all(rows: u64) -> Self {
        Self {
            source: rows,
            unique: rows,
            selected: rows,
            delete_markers: 0,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    version: u32,
    status: String,
    run_id: i64,
    producer_kind: Producer,
    producer_id: String,
    artifact: String,
    source_record_count: u64,
    unique_record_count: u64,
    selected_record_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    excluded_delete_marker_count: Option<u64>,
    manifest_bytes: u64,
    manifest_sha256: String,
}

/// What this process has published during its current run, by the path of the
/// record. Another process can replace a manifest together with its record,
/// and the two would agree.
static PUBLISHED: Mutex<Option<HashMap<PathBuf, Completion>>> = Mutex::new(None);

/// The one name of a file, whichever links lead to its directory.
fn place(path: &Path) -> Option<PathBuf> {
    let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty());
    let dir = parent.unwrap_or(Path::new(".")).canonicalize().ok()?;
    Some(dir.join(path.file_name()?))
}

impl Completion {
    /// `verified.csv` belongs to `verified.complete.json`.
    pub fn path(manifest: &Path) -> PathBuf {
        let name = publish::name(manifest);
        let base = name.rfind(".csv").map_or(&*name, |end| &name[..end]);
        manifest.with_file_name(format!("{base}.complete.json"))
    }

    /// Describe a manifest by what was written. The file could have changed
    /// since then.
    pub fn new(
        manifest: &Path,
        evidence: &Evidence,
        run_id: i64,
        producer_kind: Producer,
        producer_id: &str,
        counts: Counts,
    ) -> Result<Self, Error> {
        let version = match producer_kind {
            Producer::EngineStep => VERSION,
            Producer::CliStager => STAGED,
        };
        let markers = counts.delete_markers;
        let record = Self {
            version,
            status: COMPLETE.into(),
            run_id,
            producer_kind,
            producer_id: producer_id.into(),
            artifact: publish::name(manifest),
            source_record_count: counts.source,
            unique_record_count: counts.unique,
            selected_record_count: counts.selected,
            excluded_delete_marker_count: (version == VERSION || markers > 0).then_some(markers),
            manifest_bytes: evidence.bytes,
            manifest_sha256: evidence.sha256.clone(),
        };
        record.check(run_id, producer_kind, producer_id, &record.artifact)?;
        record.matches(evidence)?;
        Ok(record)
    }

    /// Commit the manifest. A second commit is an error.
    pub fn publish(&self, manifest: &Path) -> Result<(), Error> {
        self.staged(manifest)?.create(&Self::path(manifest))?;
        self.remember(manifest);
        Ok(())
    }

    /// Like `publish`, but accept the same record from an interrupted run.
    pub fn publish_or_match(&self, manifest: &Path) -> Result<(), Error> {
        self.staged(manifest)?
            .create_or_match(&Self::path(manifest))?;
        self.remember(manifest);
        Ok(())
    }

    fn remember(&self, manifest: &Path) {
        if let Some(path) = place(&Self::path(manifest)) {
            let mut published = PUBLISHED.lock().unwrap();
            published.get_or_insert_default().insert(path, self.clone());
        }
    }

    /// Forget what was published, because a new run begins. It may find files
    /// that others have put in the place of old ones.
    pub fn forget() {
        *PUBLISHED.lock().unwrap() = None;
    }

    /// Whether this can be the record that this process has published there.
    /// A link can lead to that place, or have been put there.
    fn known(&self, manifest: &Path) -> bool {
        let path = Self::path(manifest);
        let places = [place(&path), path.canonicalize().ok()];
        let published = PUBLISHED.lock().unwrap();
        let Some(published) = published.as_ref() else {
            return true;
        };
        places
            .iter()
            .flatten()
            .filter_map(|path| published.get(path))
            .all(|record| record == self)
    }

    fn staged(&self, manifest: &Path) -> Result<Staged, Error> {
        let path = Self::path(manifest);
        let mut staged = Staged::new(path.parent().unwrap_or(Path::new(".")))?;
        let mut text = serde_json::to_vec_pretty(self).expect("plain fields");
        text.push(b'\n');
        staged
            .file()
            .write_all(&text)
            .context("write a completion record")?;
        Ok(staged)
    }

    pub fn read(path: &Path) -> Result<Self, Error> {
        let mut text = Vec::new();
        publish::open(path)
            .context("open a completion record")?
            .take(MAX_BYTES + 1)
            .read_to_end(&mut text)
            .context("read a completion record")?;
        if text.len() as u64 > MAX_BYTES {
            return Err(Error::invalid("completion record is too long"));
        }
        serde_json::from_slice(&text)
            .map_err(|e| Error::invalid(format!("invalid completion record: {e}")))
    }

    /// Read the record beside `manifest` and check every claim in it.
    pub fn verify(
        manifest: &Path,
        run_id: i64,
        producer_kind: Producer,
        producer_id: &str,
    ) -> Result<Self, Error> {
        let record = Self::claim(manifest, run_id, producer_kind, producer_id)?;
        record.matches(&evidence(manifest)?)?;
        Ok(record)
    }

    /// Like `verify`, without the content. The caller scans the manifest and
    /// passes the result to `matches`.
    pub fn claim(
        manifest: &Path,
        run_id: i64,
        producer_kind: Producer,
        producer_id: &str,
    ) -> Result<Self, Error> {
        let record = Self::read(&Self::path(manifest))?;
        record.check(run_id, producer_kind, producer_id, &publish::name(manifest))?;
        if !record.known(manifest) {
            return Err(Error::invalid(
                "completion record was replaced after this run published it",
            ));
        }
        Ok(record)
    }

    pub fn counts(&self) -> Counts {
        Counts {
            source: self.source_record_count,
            unique: self.unique_record_count,
            selected: self.selected_record_count,
            delete_markers: self.excluded_delete_marker_count.unwrap_or(0),
        }
    }

    fn check(&self, run_id: i64, kind: Producer, id: &str, artifact: &str) -> Result<(), Error> {
        let reason = if !matches!(self.version, STAGED | VERSION) || self.status != COMPLETE {
            "has an unsupported version or status"
        } else if run_id <= 0 || self.run_id != run_id {
            "belongs to another run"
        } else if id.trim().is_empty() || self.producer_kind != kind || self.producer_id != id {
            "belongs to another producer"
        } else if self.artifact != artifact {
            "belongs to another file"
        } else if self.source_record_count < self.unique_record_count
            || self.unique_record_count < self.selected_record_count
            || match self.excluded_delete_marker_count {
                Some(markers) => self.version == STAGED && markers != 0,
                None => self.version != STAGED,
            }
        {
            "has inconsistent counts"
        } else {
            return Ok(());
        };
        Err(Error::invalid(format!("completion record {reason}")))
    }

    pub fn matches(&self, found: &Evidence) -> Result<(), Error> {
        if self.manifest_bytes != found.bytes || self.manifest_sha256 != found.sha256 {
            return Err(Error::invalid(
                "completion record does not match the content of its manifest",
            ));
        }
        if self.selected_record_count != found.rows {
            return Err(Error::invalid(format!(
                "completion record selects {} records but the manifest has {}",
                self.selected_record_count, found.rows
            )));
        }
        Ok(())
    }
}

fn evidence(manifest: &Path) -> Result<Evidence, Error> {
    validate(publish::open(manifest).context("open a manifest")?)
}
