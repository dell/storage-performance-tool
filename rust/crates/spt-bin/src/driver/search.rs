//! Finds the objects of a load before it starts, if its settings name a place
//! in the storage and no list of them. As in v5, whoever starts the step does
//! this once, and it has an item list from then on.
use super::{cells, listing::Part};
use crate::artifacts::Note;
use serde_json::Value;
use spt_core::{OpType, versions};
use spt_data::{Search, UNLISTED};
use spt_driver_s3::{
    Client, ClientConfig, RequestError,
    list::{MAX_KEYS, Page},
};
use std::{
    fs::{self, File},
    io::{self, BufWriter, Write},
    time::Duration,
};

/// How long the storage can take for a page, and how often it is asked.
const PAGE: Duration = Duration::from_secs(30);
const ATTEMPTS: u32 = 3;
const PAUSE: Duration = Duration::from_millis(200);

pub(crate) struct Searcher {
    place: Place,
    /// Nobody needs more objects than this.
    limit: Option<u64>,
    /// The load compares the data of its objects, so each name has to say what
    /// that is.
    strict: bool,
    versions: bool,
    warning: Option<String>,
}

enum Place {
    Bucket(Box<ClientConfig>, String),
    Directory(String),
}

/// What a search has found.
pub(crate) struct Found {
    pub list: File,
    pub notes: Vec<Note>,
}

impl Searcher {
    /// For a load with these settings, which copies what this finds to the path
    /// `into`, if there is one. `client` is for the requests of an S3 driver.
    pub fn new(
        v: &Value,
        op: OpType,
        search: &Search,
        into: Option<&str>,
        limit: Option<u64>,
        client: impl FnOnce() -> Result<ClientConfig, String>,
    ) -> Result<Self, String> {
        let path = search.path();
        let place = if spt_core::uses_s3(v) {
            let bucket = path.strip_prefix('/').unwrap_or(path);
            if bucket.is_empty() || bucket.starts_with('/') || bucket.ends_with('/') {
                return Err(format!(
                    "item.input.path {path:?} has no bucket to list, which is a name with at most one slash on each side"
                ));
            }
            if let Some((bucket, rest)) = bucket.split_once('/') {
                return Err(format!(
                    "item.input.path names a place in the bucket {bucket:?}, and only a whole bucket can be listed. Use item.naming.prefix for what the keys start with, such as \"{}/\"",
                    rest.trim_matches('/')
                ));
            }
            Place::Bucket(Box::new(client()?), bucket.to_owned())
        } else if super::files::are_used(v) {
            // As in v5, without empty segments.
            let parts = path.split('/').filter(|part| !part.is_empty());
            Place::Directory(parts.flat_map(|part| ["/", part]).collect())
        } else {
            let driver = v["storage"]["driver"]["type"].as_str().unwrap_or_default();
            let list = match spt_core::uses_tables(v) {
                true => "",
                false => ". Name the objects in item.input.file",
            };
            return Err(format!(
                "the {driver} storage driver has nothing that a listing of item.input.path could find{list}"
            ));
        };
        let warning = into.map(|into| apart(into, path, &place)).transpose()?;
        Ok(Self {
            place,
            limit,
            strict: op != OpType::Create && cells::compares(v),
            versions: versions::are_used(v),
            warning: warning.flatten(),
        })
    }

    /// Each of `n` workers gets every n-th object, and does as many operations
    /// as any other one.
    pub fn for_workers(mut self, limit: Option<u64>, n: usize) -> Self {
        self.limit = limit.map(|limit| limit.next_multiple_of(n as u64));
        self
    }

    /// Any object can be the next one of a mixed step.
    pub fn for_all(mut self) -> Self {
        self.limit = None;
        self
    }

    /// Write an item list of what is there, unless this has to `stop`.
    pub fn run(&self, search: &Search, stop: &dyn Fn() -> bool) -> Result<Found, String> {
        let file = tempfile::tempfile().map_err(|_| "cannot create a private item list")?;
        let prefix = search.prefix();
        let (place, prefix) = match &self.place {
            // As in v5.
            Place::Bucket(_, name) => (
                format!("bucket {name}"),
                prefix.strip_prefix('/').unwrap_or(prefix),
            ),
            Place::Directory(path) => {
                let path = if path.is_empty() { "/" } else { path };
                (format!("directory {path}"), prefix)
            }
        };
        let place = match prefix {
            "" => place,
            prefix => format!("{place}, prefix \"{prefix}\""),
        };
        let mut list = List {
            file: BufWriter::new(file),
            rows: 0,
            foreign: None,
            searcher: self,
            search,
            prefix,
        };
        let warning = self.warning.as_ref();
        let mut notes: Vec<_> = (warning.map(|text| ("WARN", text.clone())))
            .into_iter()
            .collect();
        let done = match &self.place {
            Place::Bucket(client, name) => list.add_keys(client, name, stop),
            Place::Directory(path) => list.add_files(path, stop, &mut notes),
        };
        done.map_err(|reason| match reason {
            Trouble::Stopped => "inventory preparation cancelled".into(),
            Trouble::Failed(reason) => format!("cannot list the {place}: {reason}"),
        })?;
        if list.rows == 0 {
            return Err(format!("the {place} has no objects for the step"));
        }
        if let Some((n, first)) = &list.foreign {
            // As in v5.
            let (key, them) = match n {
                1 => ("key is not an SPT-generated item id", "it"),
                _ => ("keys are not SPT-generated item ids", "them"),
            };
            let text = format!(
                "{place}: {n} listed {key} (first \"{first}\"); the path item input uses {them} with data offset 0"
            );
            notes.push(("WARN", text));
        }
        let list = list.file.into_inner().map_err(|_| WRITE)?;
        Ok(Found { list, notes })
    }
}

/// Refuse copies of what is at `place`, which the settings name `path`, over
/// their own sources. As in v5, warn if only some of them can be that.
fn apart(into: &str, path: &str, place: &Place) -> Result<Option<String>, String> {
    // Whether `path` has to be below `top`, or the same.
    let is_in = |path: &str, top: &str| {
        let rest = path.strip_prefix(top);
        rest.is_some_and(|rest| rest.is_empty() || top.ends_with('/') || rest.starts_with('/'))
    };
    let bucket = match place {
        Place::Directory(listed) => {
            if !is_in(&format!("{listed}/"), into) {
                return Ok(None);
            }
            return Err(format!(
                "The copy output path \"{into}\" is the item input path \"{path}\" or one of its parent directories: each copy would write over its own source file and empty it. Choose an output path outside the input path"
            ));
        }
        Place::Bucket(_, name) => name,
    };
    match into.trim_matches('/') {
        "" => Err("copies of the objects in item.input.path need a bucket in item.output.path".into()),
        other if other == bucket => Err(format!(
            "The copy output path \"{into}\" is the item input path \"{path}\": every object would be copied onto itself. Choose a different output path"
        )),
        other => Ok(is_in(other, bucket).then(|| format!(
            "the copy output path \"{into}\" lies under the item input path \"{path}\": the listing also returns keys already under the output path, such as an earlier run's copies, and those are copied onto themselves"
        ))),
    }
}

const WRITE: &str = "cannot write the list of its objects";

enum Trouble {
    Stopped,
    Failed(String),
}

impl From<String> for Trouble {
    fn from(reason: String) -> Self {
        Self::Failed(reason)
    }
}

impl From<&str> for Trouble {
    fn from(reason: &str) -> Self {
        Self::Failed(reason.into())
    }
}

/// The list that a search writes.
struct List<'a> {
    file: BufWriter<File>,
    rows: u64,
    /// How many names do not say what the data is, and the first of them.
    foreign: Option<(u64, String)>,
    searcher: &'a Searcher,
    search: &'a Search,
    prefix: &'a str,
}

impl List<'_> {
    fn left(&self) -> u64 {
        let limit = self.searcher.limit.unwrap_or(u64::MAX);
        limit.saturating_sub(self.rows)
    }

    /// The object with this `name`, which `path` leads to.
    fn add(&mut self, path: &str, name: &str, size: u64) -> Result<(), String> {
        if name.contains(UNLISTED) {
            return Err(format!(
                "{name:?} has a comma or a line break, which no item list can have in a name"
            ));
        }
        if self.searcher.versions && !versions::split(&format!("{path}/{name}")).1.is_empty() {
            return Err(format!(
                "an item list cannot tell the end of the key {name:?} from a version, as storage.object.versioning=true"
            ));
        }
        let offset = match self.search.offset(name, self.prefix) {
            Some(offset) => offset,
            None if self.searcher.strict => {
                return Err(format!(
                    "{name:?} is no name that SPT generated, which says what its data is. item.data.verify=true needs that"
                ));
            }
            None => {
                let (n, _) = self.foreign.get_or_insert_with(|| (0, name.to_owned()));
                *n += 1;
                0
            }
        };
        let row = writeln!(self.file, "{path}/{name},{offset:x},{size},0/0");
        row.map_err(|_| WRITE)?;
        self.rows += 1;
        Ok(())
    }

    fn add_keys(
        &mut self,
        config: &ClientConfig,
        bucket: &str,
        stop: &dyn Fn() -> bool,
    ) -> Result<(), Trouble> {
        config.ready()?;
        let path = self.search.path().to_owned();
        let bucket = format!("/{bucket}");
        let all = async {
            let mut client = config.client();
            let mut part = Part::new(self.prefix.to_owned());
            loop {
                let most = self.left().min(MAX_KEYS.into()) as u32;
                let page = page(config, &mut client, &bucket, &part, most).await?;
                // A server can send more than it was asked for.
                let wanted = usize::try_from(self.left()).unwrap_or(usize::MAX);
                for entry in page.entries.iter().take(wanted) {
                    self.add(&path, &entry.key, entry.size)?;
                }
                match page.next {
                    Some(next) if self.left() > 0 => part.advance(next),
                    _ => return Ok(()),
                }
            }
        };
        // Each page has its own time.
        match super::control(Duration::MAX, "", stop, all) {
            Ok(()) => Ok(()),
            Err(_) if stop() => Err(Trouble::Stopped),
            Err(reason) => Err(Trouble::Failed(reason)),
        }
    }

    fn add_files(
        &mut self,
        path: &str,
        stop: &dyn Fn() -> bool,
        notes: &mut Vec<Note>,
    ) -> Result<(), Trouble> {
        let shown = self.search.path().to_owned();
        let (mut skipped, mut unread) = (0, 0);
        let mut first = None;
        let open = fs::read_dir(format!("{path}/"));
        for entry in open.map_err(|reason| reason.to_string())? {
            if stop() {
                return Err(Trouble::Stopped);
            }
            if self.left() == 0 {
                break;
            }
            let entry = entry.map_err(|reason| reason.to_string())?;
            let name = entry.file_name();
            if !name.as_encoded_bytes().starts_with(self.prefix.as_bytes()) {
                continue;
            }
            let Some(name) = name.to_str() else {
                return Err(format!("{name:?} is a name that no item list can have").into());
            };
            // Of what a link leads to.
            match fs::metadata(entry.path()) {
                Ok(about) if about.is_file() => self.add(path, name, about.len())?,
                Ok(_) => skipped += 1,
                Err(reason) if reason.kind() == io::ErrorKind::NotFound => skipped += 1,
                Err(reason) => {
                    let link = entry.file_type().is_ok_and(|kind| kind.is_symlink());
                    if link && reason.kind() != io::ErrorKind::PermissionDenied {
                        // It leads to itself.
                        skipped += 1;
                    } else {
                        unread += 1;
                        first.get_or_insert_with(|| format!("{name}: {reason}"));
                    }
                }
            }
        }
        // As in v5.
        if let Some(first) = first {
            let text = format!(
                "Listing \"{shown}\" skipped entries whose attributes could not be read: {unread}. The first: {first}"
            );
            notes.push(("WARN", text));
        }
        if skipped > 0 {
            let text = format!(
                "Listing \"{shown}\" skipped entries that are not regular files, such as subdirectories: {skipped}. A listing covers the regular files of one directory level"
            );
            notes.push(("INFO", text));
        }
        Ok(())
    }
}

/// The next page of `part`. Another attempt has another client, which can lead
/// to another endpoint.
async fn page(
    config: &ClientConfig,
    client: &mut Client,
    bucket: &str,
    part: &Part,
    most: u32,
) -> Result<Page, String> {
    let mut n = 1;
    loop {
        let page = client.list::<false>(bucket, part.plain(most));
        let answer = tokio::time::timeout(PAGE, page).await;
        let reason = match answer {
            Ok(Ok(page)) => {
                part.check(&page).map_err(|reason| reason.to_string())?;
                return Ok(page);
            }
            Ok(Err(reason @ (RequestError::Transport | RequestError::Http(429 | 500..)))) => {
                reason.to_string()
            }
            Ok(Err(reason)) => return Err(reason.to_string()),
            Err(_) => format!("no answer within {} s", PAGE.as_secs()),
        };
        if n == ATTEMPTS {
            return Err(format!("{reason}, {ATTEMPTS} times"));
        }
        tokio::time::sleep(PAUSE * n).await;
        *client = config.client();
        n += 1;
    }
}
