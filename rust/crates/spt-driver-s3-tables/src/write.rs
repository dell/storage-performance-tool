//! Appending files to a table. Writers work at the same time, and the service
//! accepts a commit only from one that has seen the last one.
use crate::{
    Error, Lane, Tables,
    catalog::Place,
    manifest::{self, About, DataFile, Entry, Manifest},
    rows,
    table::{Append, Merged, Next, Table},
};
use spt_driver_s3::{Object, service::Kept};
use std::{
    collections::HashSet,
    sync::{
        Arc, PoisonError,
        atomic::Ordering::{Acquire, Relaxed, Release},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use uuid::Uuid;

/// How often a writer starts again after a conflict.
const AGAIN: u32 = 64;
/// How long it waits before that, in milliseconds, so that not all of them
/// come back at once.
const AWAY: std::ops::Range<u64> = 5..50;
/// Of the files with the metadata of a table, which grow with its history.
const MOST: usize = 64 << 20;
/// When a process merges its manifests, as Iceberg for Java does. Otherwise
/// each commit would be larger than the one before.
const SMALL: usize = 100;
/// A merged manifest with as many files stays as it is.
const LARGE: usize = 10_000;

/// What the lanes of a step know about their table.
#[derive(Default)]
pub struct Known {
    /// What lanes have made of it or want to make of it.
    tables: Vec<Arc<Table>>,
    /// The last state that somebody else has made.
    read: Option<Arc<Table>>,
    /// Which table it is, once any of its metadata is known.
    uuid: Option<String>,
    /// The manifests that this process has added, with their files.
    own: Vec<(Manifest, Vec<Entry>)>,
    /// One lane merges them.
    merges: bool,
}

/// The right to merge the manifests.
struct Merging(Arc<Tables>);

impl Drop for Merging {
    fn drop(&mut self) {
        let known = self.0.known.lock();
        known.unwrap_or_else(PoisonError::into_inner).merges = false;
    }
}

/// A file of a table that no lane has sent yet.
pub struct Made {
    data: Vec<u8>,
    rows: u64,
    place: String,
}

pub fn now_ms() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_millis() as i64
}

/// The path of a request for the object with this URI.
fn object(uri: &str) -> Result<String, Error> {
    let path = uri.strip_prefix("s3://").map(|rest| format!("/{rest}"));
    path.ok_or_else(|| Error::new("the table has a file that is no object of S3"))
}

impl Lane {
    /// Make a file, for the time before the operation that appends it.
    pub async fn make_file(&mut self) -> Result<Made, Error> {
        let shared = self.shared.clone();
        // No file gets into a table that this step cannot write to.
        if shared.unfit.load(Acquire) {
            // A lane that finds one looks for all.
            let _one = shared.looks.lock().await;
            if shared.unfit.load(Acquire) {
                self.latest().await?;
            }
        }
        let Some(warehouse) = shared.warehouse.get() else {
            unreachable!("a lane has found the table");
        };
        let place = format!("{warehouse}/data/{}.parquet", Uuid::new_v4());
        let size = shared.settings.target;
        let made = tokio::task::spawn_blocking(move || {
            let first = shared.rows.fetch_add(rows::count(size), Relaxed);
            rows::file(size, first as i64, now_ms())
        });
        let made = made.await.map_err(|err| err.to_string());
        let made = made.and_then(|made| made.map_err(|err| err.to_string()));
        let (data, rows) =
            made.map_err(|err| Error::new(format!("a Parquet file was not made: {err}")))?;
        Ok(Made { data, rows, place })
    }

    async fn put(&mut self, uri: &str, data: &[u8]) -> Result<(), Error> {
        let path = object(uri)?;
        let put = self.files.request_typed("PUT", &path, data).await;
        self.took = (self.files.latency_us(), self.files.ttfb_us());
        put.map_err(|reason| Error::request("PUT of a file of the table", reason))?;
        Ok(())
    }

    async fn get(&mut self, uri: &str) -> Result<Vec<u8>, Error> {
        const NAME: &str = "GET of the metadata of the table";
        let path = object(uri)?;
        let mut kept = Kept::up_to(MOST);
        let object = Object::plain(&path);
        let got = self
            .files
            .request_object::<false>("GET", object, &[], &mut kept);
        let got = got.await;
        self.took = (self.files.latency_us(), self.files.ttfb_us());
        if kept.is_too_long() {
            return Err(Error::new(format!("{NAME}: it has more than {MOST} bytes")));
        }
        got.map_err(|reason| Error::request(NAME, reason))?;
        Ok(kept.body)
    }

    /// The table whose metadata is at a place, without its manifests.
    pub async fn read(&mut self, place: &Place) -> Result<Table, Error> {
        if place.metadata.is_empty() {
            return Ok(Table::empty(&place.warehouse));
        }
        // Programs differ in where they put it.
        if place.metadata.ends_with(".gz") || place.metadata.ends_with(".gz.metadata.json") {
            return Err(Error::new("the metadata of the table is compressed"));
        }
        let document = self.get(&place.metadata).await?;
        Table::parse(&place.metadata, &place.warehouse, &document).map_err(Error::new)
    }

    /// Read the manifests of the table too.
    pub async fn read_list(&mut self, table: &mut Table) -> Result<(), Error> {
        if let Some(list) = table.list().map_err(Error::new)? {
            let list = self.get(list).await?;
            let list = manifest::read_list(&list).map_err(Error::new)?;
            let (files, _) = table.totals().map_err(Error::new)?;
            if list.is_empty() && files != Some(0) {
                return Err(Error::new(
                    "the manifest list of the table is empty, but its snapshot does not say that it has no files",
                ));
            }
            table.manifests = list.into_iter().map(Arc::new).collect();
        }
        Ok(())
    }

    /// The table as it is now, and the token for the next commit.
    async fn latest(&mut self) -> Result<(Arc<Table>, String), Error> {
        let found = self.seek().await;
        self.shared.unfit.store(found.is_err(), Release);
        found
    }

    async fn seek(&mut self) -> Result<(Arc<Table>, String), Error> {
        // An answer can be older than what another lane knows by now, but not
        // the one to a question after that.
        for _ in 0..2 {
            let place = self.place().await?;
            if let Some(table) = self.state(&place).await? {
                return Ok((table, place.token));
            }
        }
        Err(Error::new("another table has taken the place of this one"))
    }

    /// The table at a place, unless that is not the one of this step.
    async fn state(&mut self, place: &Place) -> Result<Option<Arc<Table>>, Error> {
        let shared = self.shared.clone();
        let first = shared.warehouse.get_or_init(|| place.warehouse.clone());
        if *first != place.warehouse {
            return Ok(None);
        }
        if place.metadata.is_empty() {
            // Until a commit each lane has its own idea of the metadata.
            if shared.known(|known| known.uuid.is_some()) {
                return Ok(None);
            }
            let mut table = Table::empty(&place.warehouse);
            table.fit().map_err(Error::new)?;
            return Ok(Some(Arc::new(table)));
        }
        let found = shared.known(|known| {
            let mut tables = known.tables.iter().chain(&known.read);
            tables.find(|one| one.location == place.metadata).cloned()
        });
        let table = match found {
            Some(table) => table,
            // Somebody else has changed it.
            None => {
                let mut table = self.read(place).await?;
                let uuid = table.uuid().map_err(Error::new)?;
                if !shared.known(|known| known.is(uuid)) {
                    return Ok(None);
                }
                table.fit().map_err(Error::new)?;
                self.read_list(&mut table).await?;
                Arc::new(table)
            }
        };
        let uuid = table.uuid().map_err(Error::new)?;
        Ok(shared.known(|known| {
            if !known.is(uuid) {
                return None;
            }
            if !known.tables.iter().any(|one| Arc::ptr_eq(one, &table)) {
                known.outdate(table.sequence());
                known.read = Some(table.clone());
            }
            Some(table.clone())
        }))
    }

    /// Whether a commit without an answer has taken effect, so far as anybody
    /// can tell. Nothing else can once the table has another token.
    async fn has_committed(
        &mut self,
        snapshot: i64,
        token: &str,
        reason: Error,
    ) -> Result<bool, Error> {
        let mut trouble = None;
        for pause in [0, 50, 150, 450] {
            tokio::time::sleep(Duration::from_millis(pause)).await;
            trouble = match self.latest().await {
                Ok((table, _)) if table.has(snapshot) => return Ok(true),
                Ok((_, now)) if now != token => return Err(reason),
                Ok(_) => None,
                Err(other) => Some(other),
            };
        }
        self.shared.doubts.fetch_add(1, Relaxed);
        Err(match trouble {
            None => reason.with(", and the table did not have the file yet, but can still get it"),
            Some(other) => reason.with(&format!(
                ", and nobody knows whether the table has the file: {other}"
            )),
        })
    }

    /// Append a file to the table. The number is that of its bytes.
    pub async fn append(&mut self, made: Made) -> Result<u64, Error> {
        let bytes = made.data.len() as u64;
        self.put(&made.place, &made.data).await?;
        let file = Arc::new(DataFile {
            path: made.place,
            rows: made.rows as i64,
            size: bytes as i64,
        });
        drop(made.data);
        // All attempts have the same one, by which a late success is known.
        let snapshot = fastrand::i64(1..);
        let mut entry: Option<(About, Manifest)> = None;
        let mut merged: Option<(Merging, Merged, Vec<Entry>)> = None;
        for attempt in 0..=AGAIN {
            if attempt > 0 {
                self.shared.retries.fetch_add(1, Relaxed);
                tokio::time::sleep(Duration::from_millis(fastrand::u64(AWAY))).await;
            }
            let (table, token) = self.latest().await?;
            if table.has(snapshot) {
                return Ok(bytes);
            }
            let about = table.about().map_err(Error::new)?;
            if entry.as_ref().is_none_or(|(before, _)| *before != about) {
                let new = Entry {
                    snapshot,
                    sequence: None,
                    file: file.clone(),
                };
                let place = table.place(&format!("{}-m0.avro", Uuid::new_v4()));
                let new = self.put_manifest(place, &about, snapshot, &[new]).await?;
                merged = None;
                if let Some((right, of, files)) = self.shared.to_merge(&table) {
                    let place = table.place(&format!("{}-m1.avro", Uuid::new_v4()));
                    let manifest = self.put_manifest(place, &about, snapshot, &files).await?;
                    let of = Arc::new(of);
                    merged = Some((right, Merged { manifest, of }, files));
                }
                entry = Some((about, new));
            }
            let Some((_, manifest)) = &entry else {
                unreachable!("the first attempt makes it");
            };
            if let Some((_, merged_ones, _)) = &merged {
                let there = table.manifests.iter();
                let there = there.filter(|one| merged_ones.of.contains(&one.path));
                if there.count() < merged_ones.of.len() {
                    // Somebody has rewritten their files.
                    merged = None;
                }
            }
            let next = table.append(&Append {
                snapshot,
                file: file.clone(),
                manifest: manifest.clone(),
                merged: merged.as_ref().map(|(_, merged, _)| merged.clone()),
                now: now_ms(),
            });
            let Next {
                table: next,
                document,
                list,
            } = next.map_err(Error::new)?;
            self.put(&list.0, &list.1).await?;
            self.put(&next.location, &document).await?;
            let next = Arc::new(next);
            // Other lanes can see the commit before this one hears of it.
            self.shared.known(|known| known.remember(&next));
            let committed = match self.commit(&next.location, &token).await {
                Err(reason) if reason.leaves_doubt() => {
                    self.has_committed(snapshot, &token, reason).await
                }
                known => known,
            };
            if committed.is_err() {
                self.shared.known(|known| known.forget(&next));
            }
            let took = committed?;
            // Whoever drops the first part must not hold the lock.
            let (_merging, merged_files) = match merged.take_if(|_| took) {
                Some((merging, merged, files)) => (Some(merging), Some((merged, files))),
                None => (None, None),
            };
            self.shared.known(|known| {
                if took {
                    let new = Entry {
                        snapshot,
                        sequence: Some(next.sequence()),
                        file: file.clone(),
                    };
                    known.settle(&next, (manifest, new), merged_files);
                } else {
                    known.forget(&next);
                }
            });
            if took {
                return Ok(bytes);
            }
        }
        let text = format!("UpdateTableMetadataLocation: {AGAIN} repetitions after conflicts");
        Err(Error::new(text))
    }

    async fn put_manifest(
        &mut self,
        path: String,
        about: &About,
        snapshot: i64,
        files: &[Entry],
    ) -> Result<Manifest, Error> {
        let data = manifest::manifest(about, files).map_err(Error::new)?;
        self.put(&path, &data).await?;
        let (mut number, mut rows) = ([0; 3], [0; 3]);
        for entry in files {
            let kind = usize::from(entry.sequence.is_some());
            number[kind] += 1;
            rows[kind] += entry.file.rows;
        }
        Ok(Manifest {
            path,
            length: data.len() as i64,
            spec: about.spec,
            content: 0,
            // The commit decides about these.
            sequence: 0,
            oldest: files
                .iter()
                .filter_map(|one| one.sequence)
                .min()
                .unwrap_or(0),
            snapshot,
            files: number,
            rows,
            partitions: Some(Vec::new()),
            key: None,
        })
    }
}

impl Known {
    /// Whether the table of this step has this UUID. The first one is its.
    fn is(&mut self, uuid: &str) -> bool {
        let own = self.uuid.get_or_insert_with(|| uuid.to_owned());
        own.eq_ignore_ascii_case(uuid)
    }

    fn remember(&mut self, table: &Arc<Table>) {
        self.outdate(table.sequence());
        self.tables.push(table.clone());
    }

    fn forget(&mut self, table: &Arc<Table>) {
        self.tables.retain(|one| !Arc::ptr_eq(one, table));
    }

    /// Other lanes can still be at work with the table before this one.
    fn outdate(&mut self, sequence: i64) {
        self.tables.retain(|one| one.sequence() + 1 >= sequence);
    }

    /// The table has become `next`, with a new manifest, and perhaps with one
    /// that takes the place of others.
    fn settle(
        &mut self,
        next: &Table,
        (manifest, entry): (&Manifest, Entry),
        merged: Option<(Merged, Vec<Entry>)>,
    ) {
        let sequence = next.sequence();
        if let Ok(uuid) = next.uuid() {
            self.is(uuid);
        }
        if let Some((merged, files)) = merged {
            self.own.retain(|(one, _)| !merged.of.contains(&one.path));
            if files.len() < LARGE {
                self.own
                    .push((with_sequence(&merged.manifest, sequence), files));
            }
        }
        let manifest = with_sequence(manifest, sequence);
        self.own.push((manifest, vec![entry]));
    }
}

fn with_sequence(manifest: &Manifest, sequence: i64) -> Manifest {
    Manifest {
        sequence,
        ..manifest.clone()
    }
}

impl Tables {
    fn known<T>(&self, act: impl FnOnce(&mut Known) -> T) -> T {
        act(&mut self.known.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// The manifests of this process in `table` that one is to replace now,
    /// and their files.
    fn to_merge(self: &Arc<Self>, table: &Table) -> Option<(Merging, HashSet<String>, Vec<Entry>)> {
        self.known(|known| {
            if known.merges || known.own.len() < SMALL {
                return None;
            }
            let there: HashSet<_> = table.manifests.iter().map(|one| &*one.path).collect();
            // Others are newer than this table, or somebody has rewritten
            // their files.
            let gone =
                |one: &Manifest| one.sequence <= table.sequence() && !there.contains(&*one.path);
            known.own.retain(|(one, _)| !gone(one));
            let all = known
                .own
                .iter()
                .filter(|(one, _)| there.contains(&*one.path));
            if all.clone().count() < SMALL {
                return None;
            }
            let of = all.clone().map(|(one, _)| one.path.clone()).collect();
            let files = all.flat_map(|(_, files)| files.iter().cloned()).collect();
            known.merges = true;
            Some((Merging(self.clone()), of, files))
        })
    }
}
