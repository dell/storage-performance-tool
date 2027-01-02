use crate::bucket_set::BucketSet;
use crate::canonical::{Canonical, Origin, is_manifest};
use crate::evaluated::{self, Evaluated, Text};
use crate::manifest::{Manifest, Row, first_segment, has_path, open_existing};
use crate::names::{Sizes, States, Versions};
use crate::naming::{Names, Naming};
use crate::payload::{Content, DataInput, PreparedPayload};
use crate::search::Search;
use crate::{CHUNK_SIZE, DEFAULT_LAYER_SIZE, SeedRingBuffer, SizeBounds, State, fnv1a_64};
use serde_json::Value;
use spt_core::{
    OpType,
    buckets::{Buckets, MARKERS, can_change},
    versions,
};
use spt_integrity::{Completion, Record, publish::open};
use std::{
    hash::BuildHasher,
    io::{self, Write},
    sync::Arc,
};

/// An items file has no way to write a name with one of these.
pub const UNLISTED: [char; 3] = [',', '\r', '\n'];

/// A step's indexed DATA source. Share it across shards. Indices are zero-based
/// and refer to selection order, independent of dispatch and completion order.
pub struct Items {
    source: Source,
    size: usize,
    paths: Vec<String>,
    ring: Option<SeedRingBuffer>,
    /// Only for a copy: what comes before the names of its sources.
    from: Option<String>,
    /// This load gets each object only once, and nobody needs it after that.
    ends: bool,
}

/// What the loads of a step tell each other about the objects that they share,
/// or a load to itself about those that it repeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Told {
    /// The versions that they get.
    pub versions: bool,
    /// The sizes that files really have.
    pub sizes: bool,
    /// What updates have made of them, with their sizes.
    pub states: bool,
}

impl Told {
    pub const NOTHING: Self = Self {
        versions: false,
        sizes: false,
        states: false,
    };
    pub const VERSIONS: Self = Self {
        versions: true,
        ..Self::NOTHING
    };
    pub const SIZES: Self = Self {
        sizes: true,
        ..Self::NOTHING
    };
    pub const STATES: Self = Self {
        states: true,
        ..Self::NOTHING
    };
}

struct Notes {
    versions: Option<Versions>,
    sizes: Option<Sizes>,
    states: Option<States>,
}

impl Notes {
    fn new(told: Told) -> Self {
        Self {
            versions: told.versions.then(Versions::new),
            sizes: told.sizes.then(Sizes::new),
            states: told.states.then(States::new),
        }
    }

    /// For the load at this place.
    fn at(&self, place: usize) -> Self {
        Self {
            versions: self.versions.as_ref().map(|versions| versions.at(place)),
            sizes: self.sizes.as_ref().map(|sizes| sizes.at(place)),
            states: self.states.as_ref().map(|states| states.at(place)),
        }
    }

    /// What updates have made of the object at `row`, if there were any.
    fn state(&self, row: u64) -> Option<State> {
        let mut state = None;
        self.states.as_ref()?.find(row, false, |s| state = Some(*s));
        state
    }

    /// The size of the object at `row`, whose list says `listed`.
    fn size(&self, row: u64, listed: usize) -> usize {
        self.state(row).map_or(listed, |state| state.size as usize)
    }
}

enum Source {
    Generated(Naming),
    File(Manifest),
    /// The same with names that can end with a version.
    Versioned(Manifest),
    Canonical(Canonical),
    Listing(String),
    /// Those of another load of the same step, and what the loads tell each
    /// other about them.
    Shared(Arc<Items>, Notes),
    /// Like [Self::Generated], and each object has texts of its own before its name.
    Evaluated(Naming, Evaluated),
}

/// Keep bad settings distinct from a failing or malformed inventory.
#[derive(Debug, thiserror::Error)]
pub enum ItemError {
    #[error("{0}")]
    Configuration(String),
    #[error("{0}")]
    Inventory(String),
}

impl From<String> for ItemError {
    fn from(s: String) -> Self {
        Self::Configuration(s)
    }
}
impl From<&str> for ItemError {
    fn from(s: &str) -> Self {
        Self::Configuration(s.to_owned())
    }
}

impl Items {
    /// Takes the merged engine configuration after expression evaluation and
    /// file access checks. The caller owns count limits, recycling and output.
    pub fn from_config(config: &Value, op: &str) -> Result<Self, String> {
        Self::prepare(config, op).map_err(|e| e.to_string())
    }

    pub fn prepare(config: &Value, op: &str) -> Result<Self, ItemError> {
        ItemPlan::parse(config, op)?.open()
    }
}

enum Input {
    Generated(Naming),
    /// An item file or a manifest, whichever is there.
    File(String),
    Received(Manifest),
    Canonical(String, Option<Origin>),
    Indexed(Canonical),
    /// Like a [Self::File] of a mixed step.
    Existing(String),
    /// The prefix to list. `paths` has the bucket.
    Listing(String),
    /// Somebody has to look for them first, and to say what is [ItemPlan::found].
    Search(Search),
    /// [Items::share] has them.
    Handed,
}

/// Static settings for one phase. Its input may be produced by an earlier phase.
pub struct ItemPlan {
    source: Input,
    size: usize,
    paths: Vec<String>,
    ring: Option<DataInput>,
    /// Only for a copy: what comes before the names of its sources.
    from: Option<String>,
    versions: bool,
    /// Whether the step changes the objects, and if so, whether they are files.
    /// Then each has to have one row that fits it.
    changes: Option<bool>,
    /// The same for a step that copies them, where no copy can take the place
    /// of another object of the list.
    copies: Option<bool>,
    /// Somebody knows what the expressions before the names mean.
    evaluated: Option<Evaluated>,
}

/// Finds out whether a list leads to an object twice, which a step would
/// change or write. It keeps a number for each object, long enough that two
/// never share one.
pub struct Once {
    paths: Vec<String>,
    /// Like [ItemPlan::from], if the step copies the objects.
    from: Option<String>,
    /// The step changes them, or their copies.
    changes: bool,
    create: bool,
    versions: bool,
    /// A name can lead to another object elsewhere than as a file.
    files: bool,
    path: String,
    hashers: [std::hash::RandomState; 2],
    seen: Vec<u128>,
    /// Each copy, its source, and what else tells two sources with the same
    /// path apart.
    copies: Vec<(u128, u128, u64)>,
    /// There is no memory for more of them.
    full: bool,
}

impl Once {
    /// The next object has this name and size in an item list.
    pub fn name(&mut self, name: &str, size: u64) {
        self.path.clear();
        if self.files {
            local_path(&mut self.path, &self.paths, self.create, name);
        } else {
            // Another version is the same object.
            let name = match self.versions {
                true => split(&self.paths, name).0,
                false => name,
            };
            file_path(&mut self.path, &self.paths, self.create, name);
        }
        let object = self.number();
        let Some(from) = &self.from else {
            return self.add(object);
        };
        let (name, version) = match self.versions {
            true => split(std::slice::from_ref(from), name),
            false => (name, ""),
        };
        source_path_of(&mut self.path, from, self.files, name);
        self.copy(object, version, size);
    }

    /// The next object is in this row of an item list.
    pub fn row(&mut self, index: u64, bytes: &[u8]) -> Result<(), String> {
        let row = Row::parse(bytes, index)?;
        self.name(row.name, row.size as u64);
        Ok(())
    }

    /// The next object is in this record of a manifest.
    pub fn record(&mut self, record: &Record) {
        self.path.clear();
        if self.files && self.create {
            local_path(&mut self.path, &self.paths, true, &record.key);
        } else {
            record_path(&mut self.path, &self.paths, self.create, record);
        }
        let object = self.number();
        if self.from.is_none() {
            return self.add(object);
        }
        self.path.clear();
        record.path(&mut self.path);
        self.copy(object, &record.version, record.size);
    }

    fn add(&mut self, object: u128) {
        self.full = self.full || self.seen.try_reserve(1).is_err();
        if !self.full {
            self.seen.push(object);
        }
    }

    /// The source of this copy has `path`, this size, and this version or the
    /// latest one.
    fn copy(&mut self, object: u128, version: &str, size: u64) {
        let rest = self.hashers[0].hash_one((version, size));
        // A new object can take the place of these two.
        if !["", "null"].contains(&version) {
            self.path.push('\0');
            self.path.push_str(version);
        }
        let source = self.number();
        // That one never begins.
        if source == object && version.is_empty() {
            return;
        }
        self.full = self.full || self.copies.try_reserve(1).is_err();
        if !self.full {
            self.copies.push((object, source, rest));
        }
    }

    /// The one of the object with `path`.
    fn number(&self) -> u128 {
        let hash = |path: &std::ffi::OsStr| {
            let [high, low] = self.hashers.each_ref().map(|hasher| hasher.hash_one(path));
            u128::from(high) << 64 | u128::from(low)
        };
        // A file can have several paths, here without "." and empty segments.
        // This function keeps two slashes at the start.
        let path = self.path.trim_start_matches('/');
        let path = &self.path[(self.path.len() - path.len()).saturating_sub(1)..];
        let file = self.files.then(|| std::path::absolute(path).ok());
        match file.flatten() {
            Some(file) => hash(file.as_os_str()),
            None => hash(self.path.as_ref()),
        }
    }

    /// After all of them.
    pub fn check(mut self) -> Result<(), String> {
        if self.full {
            return Err("there is not enough memory to compare the objects of the item list, which needs at least 16 bytes for each, and 48 for a copy".into());
        }
        let copies = &mut self.copies;
        copies.sort_unstable();
        // Nobody knows here whether a bucket really keeps each version.
        if (copies.windows(2)).any(|pair| pair[0].0 == pair[1].0 && pair[0] != pair[1]) {
            return Err("the item list has different sources whose copies would have the same name, so only one of them would be left".into());
        }
        let replaces = |(own, source, _): &(u128, u128, u64)| {
            own != source && (copies.binary_search_by_key(source, |(object, ..)| *object)).is_ok()
        };
        if copies.iter().any(replaces) {
            return Err("the copy of an object in the item list would replace another one that the step copies too. Choose a different item.output.path".into());
        }
        let copied = self.changes && copies.windows(2).any(|pair| pair[0].0 == pair[1].0);
        self.seen.sort_unstable();
        if !copied && self.seen.windows(2).all(|pair| pair[0] != pair[1]) {
            return Ok(());
        }
        Err("the item list has an object in several rows, and the step changes the data of its objects, for which each needs one row".into())
    }
}

fn odd(row: u64) -> String {
    format!(
        "items file line {} names a part that its object does not have",
        row + 1
    )
}

impl ItemPlan {
    /// Validate explicit base sizes before a script can have side effects.
    pub fn validate_sizes(config: &Value) -> Result<(), String> {
        let data = &config["item"]["data"];
        fixed_size(&data["size"], 1024 * 1024).ok_or("invalid fixed item.data.size")?;
        let layer = fixed_size(&data["input"]["layer"]["size"], DEFAULT_LAYER_SIZE)
            .ok_or("invalid item.data.input.layer.size")?;
        SeedRingBuffer::validate(layer, 0.0)
            .map_err(|_| "invalid item.data.input.layer.size".into())
    }

    pub fn parse(config: &Value, op: &str) -> Result<Self, ItemError> {
        Self::parse_source(config, op, None)
    }

    /// Read `item.input.file` as a canonical integrity manifest, committed
    /// by `origin` when one is given. Its records name bucket, key and
    /// version, so no configured path applies.
    pub fn canonical(config: &Value, op: &str, origin: Option<Origin>) -> Result<Self, ItemError> {
        let file = setting(&config["item"]["input"]["file"], "")?;
        if file.is_empty() {
            return Err(format!("metadata-mode {op} requires a finite item input file").into());
        }
        let mut plan = Self::parse_source(config, op, None)?;
        if plan.ring.is_some() {
            return Err("an integrity manifest cannot supply a CREATE".into());
        }
        plan.source = Input::Canonical(file.to_owned(), origin);
        Ok(plan)
    }

    /// The new objects of a mixed step, which has an input file for its other
    /// operations. With `apart` they have names that no other step gives, even
    /// if its naming seed is the same.
    pub fn generated(config: &Value, apart: bool) -> Result<Self, ItemError> {
        let plan = Self::parse(&without_input(config), "CREATE")?;
        Ok(if apart { plan.apart() } else { plan })
    }

    /// Give new objects names that no other step or load gives.
    pub fn apart(mut self) -> Self {
        self.source = match self.source {
            Input::Generated(names) if self.ring.is_some() => Input::Generated(names.apart()),
            source => source,
        };
        self
    }

    /// The objects that the load before this one in a pipeline finishes. What
    /// the settings say about an input is for the first load.
    pub fn handed(config: &Value, op: &str) -> Result<Self, ItemError> {
        let mut plan = Self::parse(&without_input(config), op)?;
        if plan.ring.is_some() {
            return Err("only the first load of a pipeline can create objects".into());
        }
        plan.source = Input::Handed;
        Ok(plan)
    }

    /// The existing objects of a mixed step in `file`, which is an item file
    /// or an integrity manifest. It is not opened before the step starts.
    pub fn existing(config: &Value, file: &str) -> Result<Self, ItemError> {
        let mut config = config.clone();
        config["item"]["input"]["file"] = file.into();
        let mut plan = Self::parse_source(&config, "READ", None)?;
        plan.source = Input::Existing(file.to_owned());
        Ok(plan)
    }

    /// Bind a private copy of an item file or of a manifest, or of every n-th
    /// of its objects.
    pub fn from_either(
        config: &Value,
        op: &str,
        file: std::fs::File,
        expected_rows: u64,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, ItemError> {
        if is_manifest(&file) {
            Self::from_manifest(config, op, file, expected_rows, stop)
        } else {
            Self::from_inventory(config, op, file, expected_rows, stop)
        }
    }

    /// The objects in the bucket `item.input.path` whose names start with
    /// `item.naming.prefix`. A LIST step finds them while it runs.
    pub fn listing(config: &Value) -> Result<Self, ItemError> {
        let item = &config["item"];
        if !setting(&item["type"], "data")?.eq_ignore_ascii_case("path") {
            return Err("a LIST step requires item.type=path".into());
        }
        if !setting(&item["input"]["file"], "")?.is_empty() {
            return Err("a LIST step cannot have an item.input.file".into());
        }
        let bucket = setting(&item["input"]["path"], "")?.trim_matches('/');
        if bucket.is_empty() || bucket.contains('/') {
            return Err("a LIST step requires a bucket in item.input.path".into());
        }
        // As in v5, a prefix with a leading slash can name the bucket, too. A
        // single slash is its root.
        let prefix = setting(&item["naming"]["prefix"], "")?;
        if can_change(prefix) {
            return Err(
                "a LIST step cannot have an expression that changes in item.naming.prefix".into(),
            );
        }
        let prefix = match prefix.strip_prefix('/') {
            Some(path) if path == bucket => "",
            Some(path) => match path.strip_prefix(bucket) {
                Some(rest) => rest.strip_prefix('/').unwrap_or(path),
                None => path,
            },
            None => prefix,
        };
        Ok(Self {
            source: Input::Listing(prefix.to_owned()),
            size: 0,
            paths: vec![format!("/{bucket}")],
            ring: None,
            from: None,
            versions: false,
            changes: None,
            copies: None,
            evaluated: None,
        })
    }

    /// Bind a completed inventory directly. A peer cannot supply a file path
    /// or turn a missing upload into a generated item source.
    pub fn from_inventory(
        config: &Value,
        op: &str,
        mut file: std::fs::File,
        expected_rows: u64,
        cancelled: impl FnMut() -> bool,
    ) -> Result<Self, ItemError> {
        use std::io::Seek;
        file.rewind()
            .map_err(|_| ItemError::Inventory("cannot rewind received inventory".into()))?;
        let inventory = Manifest::from_file(file, cancelled).map_err(ItemError::Inventory)?;
        if inventory.len() != expected_rows {
            return Err(ItemError::Inventory(
                "received inventory row count mismatch".into(),
            ));
        }
        Self::parse_source(config, op, Some(inventory))
    }

    /// Like `from_inventory` for a private copy of a canonical manifest, or
    /// of every n-th record of one. Whoever made the copy checked its origin.
    /// As in `canonical`, no configured path applies.
    pub fn from_manifest(
        config: &Value,
        op: &str,
        mut file: std::fs::File,
        expected_rows: u64,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, ItemError> {
        use std::io::Seek;
        file.rewind()
            .map_err(|_| ItemError::Inventory("cannot rewind received inventory".into()))?;
        let manifest = crate::canonical::length(&file)
            .and_then(|length| Canonical::index(file, length, stop))
            .map_err(ItemError::Inventory)?;
        if manifest.0.sizes().items != expected_rows {
            return Err(ItemError::Inventory(
                "received inventory row count mismatch".into(),
            ));
        }
        if !setting(&config["item"]["input"]["file"], "")?.is_empty() {
            return Err("received inventory cannot specify an input file".into());
        }
        let mut plan = Self::parse_source(&without_input(config), op, None)?;
        if plan.ring.is_some() {
            constant(&plan.paths[0])?;
        }
        plan.from = source_path(config, op)?;
        plan.source = Input::Indexed(manifest.0);
        Ok(plan)
    }

    fn parse_source(
        config: &Value,
        op: &str,
        received: Option<Manifest>,
    ) -> Result<Self, ItemError> {
        if !matches!(
            op,
            "CREATE" | "READ" | "DELETE" | "NOOP" | "STAT" | "UPDATE"
        ) {
            return Err("unsupported data operation".into());
        }
        // serde_json indexing through a scalar returns Null. Reject malformed
        // sections before they could turn a requested file into generated data.
        if !config.is_object() {
            return Err("expected an engine configuration object".into());
        }
        for section in [
            "/item",
            "/item/input",
            "/item/output",
            "/item/naming",
            "/item/data",
            "/item/data/input",
            "/item/data/input/layer",
            "/storage",
            "/storage/targetBucket",
        ] {
            if config
                .pointer(section)
                .is_some_and(|value| !value.is_object())
            {
                return Err(format!("expected object at {section}").into());
            }
        }
        let item = &config["item"];
        if !setting(&item["type"], "data")?.eq_ignore_ascii_case("data") {
            return Err("only item.type=data is supported".into());
        }
        let create = op == "CREATE";
        let size = &item["data"]["size"];
        let size = fixed_size(size, 1024 * 1024).ok_or("invalid fixed item.data.size")?;
        let input = &item["input"];
        let file = setting(&input["file"], "")?;
        let path = setting(&input["path"], "")?;
        if received.is_some() && !file.is_empty() {
            return Err("received inventory cannot specify an input file".into());
        }
        // The output destination only applies to CREATE. On later steps the
        // source path is already in the item, even if sharedConfig sets output.
        let paths = if create {
            BucketSet::parse(config)?.paths(setting(&item["output"]["path"], "")?)?
        } else {
            vec![path.to_owned()]
        };
        let source = match received {
            Some(handle) => Input::Received(handle),
            None if !file.is_empty() => Input::File(file.to_owned()),
            None if !path.is_empty() => Input::Search(Search::parse(item, path)?),
            None => Input::Generated(Naming::new(&item["naming"])?),
        };
        if paths.len() > 1 && !matches!(source, Input::Generated(_)) {
            return Err("multiple target buckets require generated items".into());
        }
        match &source {
            Input::Search(search) if can_change(search.prefix()) => {
                return Err("item.naming.prefix cannot have an expression that changes if it chooses the objects in item.input.path".into());
            }
            Input::Generated(names)
                if create && evaluated::is_needed(&paths[0], names.prefix()) =>
            {
                if paths.len() > 1 {
                    return Err("expressions such as ${...} or #{...} in the names of new objects need a single target bucket".into());
                }
                if spt_core::uses_s3(config) {
                    evaluated::check(&paths[0], names.prefix())?;
                }
            }
            Input::Generated(_) => {}
            _ if create => constant(&paths[0])?,
            _ => {}
        }
        let ring = if create {
            Some(DataInput::parse(config)?)
        } else {
            None
        };
        Ok(Self {
            source,
            size,
            paths,
            ring,
            from: source_path(config, op)?,
            versions: versions::are_used(config),
            changes: None,
            copies: None,
            evaluated: None,
        })
    }

    /// Whether each new object needs a text of its own before its name.
    pub fn is_evaluated(&self) -> bool {
        let create = self.ring.is_some();
        matches!(&self.source, Input::Generated(names) if create && evaluated::is_needed(&self.paths[0], names.prefix()))
    }

    /// Have `read` say what the expressions in these texts mean, if there are any.
    /// It refuses one that has no value now.
    pub fn evaluate(&mut self, read: impl Fn(&str) -> Result<Text, String>) -> Result<(), String> {
        if let Input::Generated(names) = &self.source
            && self.is_evaluated()
        {
            self.evaluated = Some(Evaluated::new(&self.paths[0], names.prefix(), read)?);
        }
        Ok(())
    }

    /// An item list will have the objects. So a name that none can have is an
    /// error from then on.
    pub fn will_be_listed(&mut self) {
        if let Some(evaluated) = &mut self.evaluated {
            evaluated.list();
        }
    }

    /// The directory of all new files, as far as no expression leads to it.
    pub fn base_directory(&self) -> Option<String> {
        self.ring.as_ref()?;
        let prefix = match &self.source {
            Input::Generated(names) => names.prefix(),
            _ => "",
        };
        // The rest of a name decides whether it has the whole path.
        let mut path = String::new();
        local_path(&mut path, &self.paths, true, &format!("{prefix}0"));
        let marks = MARKERS.iter().filter_map(|marker| path.find(*marker));
        path.truncate(marks.min().unwrap_or(path.len()));
        path.truncate(path.rfind('/')? + 1);
        Some(path)
    }

    /// What the names of the new objects begin with, if the storage makes them
    /// as copies of others.
    pub fn copies_to(&self) -> Option<&str> {
        self.from.as_ref().map(|_| &*self.paths[0])
    }

    /// Where somebody has to look for the objects before the step starts.
    pub fn search(&self) -> Option<&Search> {
        match &self.source {
            Input::Search(search) => Some(search),
            _ => None,
        }
    }

    /// That gave this `list`.
    pub fn found(
        &mut self,
        mut list: std::fs::File,
        stop: &dyn Fn() -> bool,
    ) -> Result<(), ItemError> {
        use std::io::Seek;
        let once = self.once();
        let read = move || {
            list.rewind().map_err(|_| "cannot rewind items file")?;
            let Some(mut once) = once else {
                return Manifest::from_file(list, stop);
            };
            let list = Manifest::visited(list, stop, |name, size| once.name(name, size))?;
            once.check().map(|()| list)
        };
        self.source = Input::Received(read().map_err(ItemError::Inventory)?);
        Ok(())
    }

    /// The step changes the data of the objects, which are `files` or elsewhere.
    /// Then a list cannot have any of them twice, as nobody could say what it
    /// has in the end.
    pub fn changed_once(&mut self, files: bool) {
        self.changes = Some(files);
    }

    /// Whether [Self::changed_once] has said so.
    pub fn is_changed(&self) -> bool {
        self.changes.is_some()
    }

    /// The step copies the objects, if it has sources at all. These and the
    /// copies are `files` or elsewhere.
    pub fn copied(&mut self, files: bool) {
        self.copies = self.from.is_some().then_some(files);
    }

    /// Judges the objects of the list, if the step changes or copies them.
    pub fn once(&self) -> Option<Once> {
        self.changes.or(self.copies).map(|files| Once {
            files,
            paths: self.paths.clone(),
            from: self.copies.and(self.from.clone()),
            changes: self.is_changed(),
            create: self.ring.is_some(),
            versions: self.versions,
            path: String::new(),
            hashers: Default::default(),
            seen: Vec::new(),
            copies: Vec::new(),
            full: false,
        })
    }

    /// Resolve a path during preflight without opening a payload ring or
    /// consulting a host file. For generated names include only the fixed
    /// prefix so a shard directory cannot masquerade as a bucket.
    pub fn preview_path(&self, row: Option<(u64, &[u8])>, buf: &mut String) -> Result<(), String> {
        buf.clear();
        match (&self.source, row) {
            (Input::Generated(names), None) => {
                join(buf, &self.paths[0], names.prefix());
                if self.is_evaluated() {
                    // Nobody knows more than the bucket.
                    buf.truncate(1 + first_segment(buf).len());
                    buf.push('/');
                }
            }
            (Input::File(_) | Input::Existing(_) | Input::Search(_), Some((index, bytes))) => {
                let row = Row::parse(bytes, index)?;
                if self.is_changed() && row.is_odd() {
                    return Err(odd(index));
                }
                file_path(buf, &self.paths, self.ring.is_some(), row.name);
            }
            _ => return Err("unexpected item source for preflight".into()),
        }
        Ok(())
    }

    /// The same for a record of a manifest.
    pub fn record_path(&self, record: &Record, buf: &mut String) {
        buf.clear();
        record_path(buf, &self.paths, self.ring.is_some(), record);
    }

    /// For generated names: a path as long as any that `count` of them have.
    pub fn longest_path(&self, count: Option<u64>) -> Option<String> {
        let Input::Generated(names) = &self.source else {
            return None;
        };
        if self.is_evaluated() {
            return None;
        }
        let mut path = String::new();
        names.longest(&self.paths, count, &mut path);
        Some(path)
    }

    /// For new objects with the names of an item list: what comes before each.
    pub fn base_path(&self) -> Option<String> {
        if self.ring.is_none() || !self.has_inventory() {
            return None;
        }
        let mut path = String::new();
        join(&mut path, &self.paths[0], "");
        Some(path)
    }

    pub fn has_inventory(&self) -> bool {
        !matches!(self.source, Input::Generated(_))
    }

    /// Those that the load generates.
    pub fn names(&self) -> Option<Names> {
        match &self.source {
            Input::Generated(names) => Some(names.names(self.is_evaluated())),
            _ => None,
        }
    }

    /// Every bucket that a generated name can lead to. None for a list, which
    /// has to be read first.
    pub fn buckets(&self) -> Buckets {
        match &self.source {
            Input::Generated(names) => places(&self.paths, names),
            _ => Buckets::default(),
        }
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn open(self) -> Result<Items, ItemError> {
        self.open_until(&|| false)
    }

    pub fn open_until(mut self, stop: &dyn Fn() -> bool) -> Result<Items, ItemError> {
        let changed = self.is_changed();
        let mut once = self.once();
        if let Some(once) = &mut once
            && let Input::File(path) = &self.source
            && let Some(list) = names(path, once, stop).map_err(ItemError::Inventory)?
        {
            self.source = Input::Received(list);
        }
        if self.is_evaluated() && self.evaluated.is_none() {
            return Err("nobody can evaluate the expressions in the names of new objects".into());
        }
        let source = match self.source {
            Input::Generated(names) => match self.evaluated {
                Some(evaluated) => Source::Evaluated(names, evaluated),
                None => Source::Generated(names),
            },
            Input::Received(inventory) => Source::File(inventory),
            Input::File(path) => {
                let file = open(path.as_ref());
                file.map_err(|e| format!("cannot open items file ({})", e.kind()))
                    .and_then(|file| either(file, &path, stop))
                    .map_err(ItemError::Inventory)?
            }
            Input::Indexed(manifest) => Source::Canonical(manifest),
            Input::Existing(path) => open_existing(path.as_ref())
                .and_then(|file| {
                    either(file, &path, stop).map_err(|e| format!("could not be read: {e}"))
                })
                .map_err(ItemError::Inventory)?,
            Input::Listing(prefix) => Source::Listing(prefix),
            Input::Search(_) => return Err("nobody has listed item.input.path".into()),
            Input::Handed => return Err("a load of a pipeline needs the one before it".into()),
            Input::Canonical(file, origin) => Source::Canonical(
                Canonical::open(file.as_ref(), origin.as_ref(), stop)
                    .map_err(ItemError::Inventory)?,
            ),
        };
        let source = match source {
            Source::File(file) if self.versions => Source::Versioned(file),
            source => source,
        };
        if let Source::File(file) | Source::Versioned(file) = &source
            && let Some(row) = file.odd().filter(|_| changed)
        {
            return Err(ItemError::Inventory(odd(row)));
        }
        if let Some(mut once) = once {
            if let Source::Canonical(list) = &source {
                let records = list.visit(0..list.sizes().items, |record| {
                    if stop() {
                        return Err("inventory preparation cancelled".into());
                    }
                    once.record(&record);
                    Ok(())
                });
                records.map_err(ItemError::Inventory)?;
            }
            once.check().map_err(ItemError::Inventory)?;
        }
        let ring = self.ring.as_ref().map(DataInput::ring).transpose()?;
        Ok(Items {
            source,
            size: self.size,
            paths: self.paths,
            ring,
            from: self.from,
            ends: false,
        })
    }
}

/// Open the item file at `file`, and show `once` the names in it. None for a
/// manifest.
fn names(file: &str, once: &mut Once, stop: &dyn Fn() -> bool) -> Result<Option<Manifest>, String> {
    let open = open(file.as_ref());
    let open = open.map_err(|e| format!("cannot open items file ({})", e.kind()))?;
    if is_manifest(&open) {
        return Ok(None);
    }
    Manifest::visited(open, stop, |name, size| once.name(name, size)).map(Some)
}

/// Refuse a path that is another one for each object.
fn constant(path: &str) -> Result<(), ItemError> {
    if can_change(path) {
        return Err("item.output.path can only have expressions such as ${...} or #{...} for objects with new names, which those of item.input.file and item.input.path do not get".into());
    }
    Ok(())
}

/// What comes before the names of the objects that a load copies. None if it
/// does something else. As in v5, a path next to a list makes the difference
/// between copies and new objects with the same names.
fn source_path(config: &Value, op: &str) -> Result<Option<String>, String> {
    let path = setting(&config["item"]["input"]["path"], "")?;
    Ok((op == "CREATE" && !path.is_empty()).then(|| path.to_owned()))
}

/// The objects in the open `file` at `path`. As in v5, its header tells a
/// manifest from an item file.
fn either(file: std::fs::File, path: &str, stop: &dyn Fn() -> bool) -> Result<Source, String> {
    if is_manifest(&file) {
        Canonical::open(path.as_ref(), None, stop).map(Source::Canonical)
    } else {
        Manifest::from_file(file, stop).map(Source::File)
    }
}

fn without_input(config: &Value) -> Value {
    let mut config = config.clone();
    for existing in ["/item/input/file", "/item/input/path"] {
        if let Some(setting) = config.pointer_mut(existing) {
            setting.take();
        }
    }
    config
}

impl Items {
    /// These items and another view of them, which has the same indices, for
    /// each of `n` further loads.
    pub fn share(mut self, n: usize, told: Told) -> Vec<Self> {
        if let Source::Evaluated(_, evaluated) = &mut self.source
            && n > 0
        {
            evaluated.keep();
        }
        let items = Arc::new(self);
        let notes = Notes::new(told);
        let view = |place| Self {
            size: items.size,
            paths: Vec::new(),
            ring: None,
            from: None,
            source: Source::Shared(items.clone(), notes.at(place)),
            ends: false,
        };
        (0..=n).map(view).collect()
    }

    fn notes(&self) -> Option<&Notes> {
        match &self.source {
            Source::Shared(_, notes) => Some(notes),
            _ => None,
        }
    }

    /// This load gets each object only once, and nobody needs it after that. With
    /// `again`, its operations can ask for theirs several times.
    pub fn end(&mut self, again: bool) {
        self.ends = true;
        if let Source::Shared(_, notes) = &mut self.source
            && !again
        {
            notes
                .versions
                .iter_mut()
                .for_each(|versions| versions.end());
            notes.sizes.iter_mut().for_each(|sizes| sizes.end());
        }
    }

    /// Whether [Self::end] has said so.
    pub fn ends(&self) -> bool {
        self.ends
    }

    /// The operation with this `index` has given this version to the object at
    /// `row`. It is empty for a new object that did not get any.
    pub fn set_version(&self, index: u64, row: u64, version: &str) {
        if let Some(versions) = self.notes().and_then(|notes| notes.versions.as_ref()) {
            versions.set(index, row, version);
        }
    }

    /// The operation with this `index` has found out the size of the file at
    /// `row`, whatever its list says.
    pub fn set_size(&self, index: u64, row: u64, size: usize) {
        let Some(notes) = self.notes() else { return };
        if let Some(sizes) = &notes.sizes {
            sizes.set(index, row, size);
        }
        if let Some(states) = &notes.states
            && let Ok((listed, _)) = self.state(row, "", false)
            && listed.size != size as u64
        {
            states.change(row, listed, |state| state.resized(size as u64));
        }
    }

    /// What the object at `row` has. With `stamped`, also what its stamps begin
    /// with, for which this needs its `path`.
    pub fn state(
        &self,
        row: u64,
        path: &str,
        stamped: bool,
    ) -> Result<(State, Option<u64>), String> {
        // A copy has all that its source has.
        let create = self.ring.is_some() && self.from.is_none();
        match &self.source {
            Source::Generated(names) => {
                let id = names.id(row);
                let stamp = stamped.then(|| names.object_id(id, path)).transpose()?;
                Ok((State::new(id, self.size as u64, 0), stamp))
            }
            Source::Evaluated(names, _) => {
                let state = State::new(names.id(row), self.size as u64, 0);
                Ok((state, stamped.then(|| fnv1a_64(path.as_bytes()))))
            }
            Source::File(file) | Source::Versioned(file) => file.with_row(row, |listed| {
                let stamp = stamped.then(|| fnv1a_64(listed.name.as_bytes()));
                let state = if create {
                    State::new(listed.offset, listed.size as u64, listed.layer)
                } else {
                    State::listed(&listed).ok_or_else(|| odd(row))?
                };
                Ok((state, stamp))
            })?,
            // It does not say what the objects have.
            Source::Canonical(manifest) => {
                let record = manifest.record(row)?;
                let stamp = stamped.then(|| fnv1a_64(record.key.as_bytes()));
                Ok((State::new(0, record.size, 0), stamp))
            }
            Source::Listing(_) => Err("a listing does not say what objects have".into()),
            Source::Shared(items, notes) => {
                let (listed, stamp) = items.state(row, path, stamped)?;
                let state = notes.state(row).unwrap_or_else(|| {
                    let mut state = listed;
                    if let Some(sizes) = &notes.sizes {
                        sizes.find(row, false, |size| state = listed.resized(*size as u64));
                    }
                    state
                });
                Ok((state, stamp))
            }
        }
    }

    /// An operation has changed the object at `row`, whose list and the
    /// operations before it have said what it was. Returns what it is now.
    pub fn change(&self, row: u64, before: State, change: impl FnOnce(State) -> State) -> State {
        match self.notes().and_then(|notes| notes.states.as_ref()) {
            Some(states) => states.change(row, before, change),
            None => change(before),
        }
    }

    /// The object at `row` gets other content, which begins so many bytes later
    /// in the data. Only for a load that can [Self::share] states with itself.
    /// Returns what it was before.
    pub fn renew(&self, row: u64, by: u64) -> Option<State> {
        let states = self.notes()?.states.as_ref()?;
        let (before, _) = self.state(row, "", false).ok()?;
        states.change(row, before, |mut state| {
            // As in v5. An item list has no others.
            state.offset = state.offset.wrapping_add(by) & i64::MAX as u64;
            state
        });
        Some(before)
    }

    /// Nobody has written the new content, so the object still is what it was.
    pub fn restore(&self, row: u64, before: State) {
        if let Some(states) = self.notes().and_then(|notes| notes.states.as_ref()) {
            states.change(row, before, |_| before);
        }
    }

    /// Whether a manifest lists the objects, which does not say what they have.
    pub fn is_manifest(&self) -> bool {
        match &self.source {
            Source::Canonical(_) => true,
            Source::Shared(items, _) => items.is_manifest(),
            _ => false,
        }
    }

    /// The size of the file at `row`, which is the one of its list unless
    /// somebody knows better.
    pub fn found_size(&self, row: u64, listed: usize) -> usize {
        let mut size = listed;
        if let Some(sizes) = self.notes().and_then(|notes| notes.sizes.as_ref()) {
            sizes.find(row, false, |found| size = *found);
        }
        size
    }

    /// No later load gets the object at `row`.
    pub fn forget(&self, row: u64) {
        let Some(notes) = self.notes() else { return };
        notes.versions.iter().for_each(|known| known.forget(row));
        notes.sizes.iter().for_each(|known| known.forget(row));
        notes.states.iter().for_each(|known| known.forget(row));
    }

    /// Operations of this load, which shares the objects with no other one, can ask
    /// for theirs several times until somebody calls [Self::release].
    pub fn hold(&mut self) {
        if let Source::Evaluated(_, evaluated) = &mut self.source {
            evaluated.keep();
        }
    }

    /// The operation on the object at `row` is over.
    pub fn release(&self, row: u64) {
        if let Source::Evaluated(_, evaluated) = &self.source {
            evaluated.forget(row);
        }
    }

    /// No load asks for the name of the object at `row` any more.
    pub fn forget_name(&self, row: u64) {
        if let Source::Shared(items, _) = &self.source
            && let Source::Evaluated(_, evaluated) = &items.source
        {
            evaluated.forget(row);
        }
    }

    /// Like [Self::versioned_path], and nobody asks for this object again.
    pub fn last_path(
        &self,
        index: u64,
        path: &mut String,
        version: &mut String,
    ) -> Result<usize, String> {
        let size = self.versioned_path(index, path, version)?;
        if let Some(versions) = self.notes().and_then(|notes| notes.versions.as_ref()) {
            versions.find(index, true, |known| version.clone_from(known));
        }
        Ok(size)
    }

    /// A finite source returns its row count, even for an empty file.
    pub fn len(&self) -> Option<u64> {
        match &self.source {
            Source::Generated(_) | Source::Evaluated(..) | Source::Listing(_) => None,
            Source::File(file) | Source::Versioned(file) => Some(file.len()),
            Source::Canonical(manifest) => Some(manifest.sizes().items),
            Source::Shared(items, _) => items.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == Some(0)
    }

    /// Of a copy, the buckets of its sources.
    pub fn source_buckets(&self) -> Option<Buckets> {
        if let Source::Shared(items, _) = &self.source {
            return items.source_buckets();
        }
        let from = self.from.as_ref()?;
        Some(match &self.source {
            Source::Canonical(manifest) => manifest.buckets().clone(),
            Source::File(file) | Source::Versioned(file) if matches!(&**from, "/") => {
                file.buckets().clone()
            }
            _ => {
                let mut buckets = Buckets::default();
                buckets.add(first_segment(from));
                buckets
            }
        })
    }

    /// The buckets of all objects, in the order of the first one in each. New
    /// objects can be in every bucket of the set. A name is empty if an object
    /// has none.
    pub fn buckets(&self) -> Buckets {
        let base = || first_segment(&self.paths[0]);
        let mut buckets = Buckets::default();
        match &self.source {
            Source::Generated(names) | Source::Evaluated(names, _) => {
                return places(&self.paths, names);
            }
            Source::Shared(items, _) => return items.buckets(),
            Source::Listing(_) => buckets.add(base()),
            Source::Canonical(manifest) if self.ring.is_none() => {
                return manifest.buckets().clone();
            }
            Source::Canonical(_) => buckets.add(base()),
            _ if self.ring.is_some() && !self.keep_places() => buckets.add(base()),
            Source::File(file) | Source::Versioned(file) => {
                buckets = file.buckets().clone();
                if file.has_bare() {
                    buckets.add(base());
                }
            }
        }
        buckets
    }

    /// Whether new objects go where their names say, which a list or the prefix
    /// has, as there is no path for them. As in v5, the step does not create
    /// those buckets.
    pub fn keep_places(&self) -> bool {
        match &self.source {
            Source::Generated(_) | Source::Evaluated(..) => self.has_no_path(),
            Source::File(_) | Source::Versioned(_) => self.ring.is_some() && self.has_no_path(),
            Source::Shared(items, _) => items.keep_places(),
            _ => false,
        }
    }

    fn has_no_path(&self) -> bool {
        matches!(&*self.paths[0], "" | "/")
    }

    /// Whether the step gives its objects new names.
    pub fn is_generated(&self) -> bool {
        match &self.source {
            Source::Generated(_) | Source::Evaluated(..) => true,
            Source::Shared(items, _) => items.is_generated(),
            _ => false,
        }
    }

    /// What comes before the names of existing objects, if any of them needs
    /// it.
    pub fn base_path(&self) -> Option<String> {
        match &self.source {
            Source::File(file) | Source::Versioned(file)
                if self.ring.is_none() && file.has_bare() =>
            {
                let mut path = String::new();
                join(&mut path, &self.paths[0], "");
                Some(path)
            }
            Source::Shared(items, _) => items.base_path(),
            _ => None,
        }
    }

    /// Whether a manifest has an object with a name that no item list can
    /// have, or a version if the list needs those. An item file has none.
    pub fn has_unlisted(&self, versions: bool) -> bool {
        match &self.source {
            // New objects get versions of their own.
            Source::Canonical(manifest) => manifest.has_unlisted(versions && self.ring.is_none()),
            Source::Shared(items, _) => items.has_unlisted(versions),
            _ => false,
        }
    }

    /// Whether a manifest names a version of any object that is there, among them
    /// the `sources` of copies. These get versions of their own, like all new objects.
    pub fn has_versions(&self, sources: bool) -> bool {
        match &self.source {
            Source::Canonical(manifest) => {
                let there = self.ring.is_none() || (sources && self.from.is_some());
                there && manifest.has_versions()
            }
            Source::Shared(items, _) => items.has_versions(sources),
            _ => false,
        }
    }

    /// Configured size for generated items. File items carry their own sizes.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Every size this step can transfer, known before its first operation.
    pub fn sizes(&self) -> SizeBounds {
        match &self.source {
            Source::Generated(_) | Source::Evaluated(..) => SizeBounds {
                items: 1,
                ranges: vec![[self.size as u64; 2]],
            },
            Source::File(file) | Source::Versioned(file) => file.sizes().clone(),
            Source::Canonical(manifest) => manifest.sizes().clone(),
            Source::Listing(_) => SizeBounds::default(),
            Source::Shared(items, _) => items.sizes(),
        }
    }

    /// The bucket as a request path, and the prefix to list in it.
    pub fn listed(&self) -> Option<(&str, &str)> {
        match &self.source {
            Source::Listing(prefix) => Some((&self.paths[0], prefix)),
            _ => None,
        }
    }

    /// The object and version of a canonical item.
    pub fn record(&self, index: u64) -> Result<Record, String> {
        self.manifest()?.record(index)
    }

    fn manifest(&self) -> Result<&Canonical, String> {
        match &self.source {
            Source::Canonical(manifest) => Ok(manifest),
            Source::Shared(items, _) => items.manifest(),
            _ => Err("only an integrity manifest names object versions".into()),
        }
    }

    /// Visit the objects in `rows` of a canonical item list, in this order.
    pub fn visit(
        &self,
        rows: std::ops::Range<u64>,
        visit: impl FnMut(Record) -> Result<(), String>,
    ) -> Result<(), String> {
        self.manifest()?.visit(rows, visit)
    }

    /// Commit a copy of the canonical item list at a free `path`.
    pub fn retain(&self, path: &std::path::Path) -> Result<Completion, String> {
        self.manifest()?.retain(path)
    }

    /// Replace the caller's buffer with the rooted request path.
    pub fn path(&self, index: u64, buf: &mut String) -> Result<usize, String> {
        buf.clear();
        match &self.source {
            Source::Generated(names) => {
                names.path(index, &self.paths, buf);
                Ok(self.size)
            }
            Source::File(file) => file.with_row(index, |row| {
                file_path(buf, &self.paths, self.ring.is_some(), row.name);
                row.size
            }),
            Source::Canonical(manifest) => {
                let record = manifest.record(index)?;
                record_path(buf, &self.paths, self.ring.is_some(), &record);
                usize::try_from(record.size).map_err(|_| "unsupported object size".into())
            }
            Source::Listing(prefix) => {
                buf.push_str(&self.paths[0]);
                buf.push('/');
                buf.push_str(prefix);
                Ok(0)
            }
            Source::Versioned(file) => file.with_row(index, |row| {
                let (name, _) = split(&self.paths, row.name);
                file_path(buf, &self.paths, self.ring.is_some(), name);
                row.size
            }),
            Source::Shared(items, notes) => {
                let listed = items.path(index, buf)?;
                Ok(notes.size(index, listed))
            }
            Source::Evaluated(names, evaluated) => {
                evaluated.path(names, index, &self.paths[0], join, buf)?;
                Ok(self.size)
            }
        }
    }

    /// The same for an object that is a file, whose path can be relative. A
    /// name that begins with the path of the step is the whole path.
    pub fn local_path(&self, index: u64, buf: &mut String) -> Result<usize, String> {
        buf.clear();
        let create = self.ring.is_some();
        match &self.source {
            Source::Generated(names) => {
                let start = local_base(buf, &self.paths[0]);
                names.name(index, buf);
                local_join(buf, start);
                Ok(self.size)
            }
            Source::File(file) | Source::Versioned(file) => file.with_row(index, |row| {
                local_path(buf, &self.paths, create, row.name);
                row.size
            }),
            Source::Canonical(manifest) => {
                let record = manifest.record(index)?;
                if create {
                    local_path(buf, &self.paths, true, &record.key);
                } else {
                    record.path(buf);
                }
                usize::try_from(record.size).map_err(|_| "unsupported object size".into())
            }
            Source::Listing(_) => Err("files cannot be listed".into()),
            Source::Shared(items, notes) => {
                let listed = items.local_path(index, buf)?;
                Ok(notes.size(index, listed))
            }
            Source::Evaluated(names, evaluated) => {
                let join = |buf: &mut String, path: &str, name: &str| {
                    let start = local_base(buf, path);
                    buf.push_str(name);
                    local_join(buf, start);
                };
                evaluated.path(names, index, &self.paths[0], join, buf)?;
                Ok(self.size)
            }
        }
    }

    /// The object that the one at `index` becomes a copy of, which can be a
    /// local file: replace `path` and `version`, which is empty for the latest
    /// one.
    pub fn source(
        &self,
        index: u64,
        local: bool,
        path: &mut String,
        version: &mut String,
    ) -> Result<(), String> {
        if let Source::Shared(items, _) = &self.source {
            return items.source(index, local, path, version);
        }
        let from = self.from.as_ref().ok_or("only a copy has a source")?;
        path.clear();
        version.clear();
        let mut place = |name: &str| source_path_of(path, from, local, name);
        match &self.source {
            Source::File(file) => file.with_row(index, |row| place(row.name)),
            Source::Versioned(file) => file.with_row(index, |row| {
                let (name, listed) = split(std::slice::from_ref(from), row.name);
                place(name);
                version.push_str(listed);
            }),
            Source::Canonical(manifest) => {
                let record = manifest.record(index)?;
                record.path(path);
                // Its size is that of this version.
                *version = record.version;
                Ok(())
            }
            _ => Err("only an item list has the sources of copies".into()),
        }
    }

    /// Like [Self::path], and replace `version` with that of the object. It is
    /// empty for the latest one. A list only has the versions of existing
    /// objects, and never that of a new one with the same name.
    pub fn versioned_path(
        &self,
        index: u64,
        path: &mut String,
        version: &mut String,
    ) -> Result<usize, String> {
        version.clear();
        match &self.source {
            _ if self.ring.is_some() => self.path(index, path),
            Source::Versioned(file) => file.with_row(index, |row| {
                let (name, listed) = split(&self.paths, row.name);
                version.push_str(listed);
                path.clear();
                file_path(path, &self.paths, false, name);
                row.size
            }),
            Source::Canonical(manifest) => {
                let record = manifest.record(index)?;
                path.clear();
                record_path(path, &self.paths, false, &record);
                *version = record.version;
                usize::try_from(record.size).map_err(|_| "unsupported object size".into())
            }
            Source::Shared(items, notes) => {
                let listed = items.versioned_path(index, path, version)?;
                if let Some(versions) = &notes.versions {
                    versions.find(index, false, |known| version.clone_from(known));
                }
                Ok(notes.size(index, listed))
            }
            _ => self.path(index, path),
        }
    }

    /// The same for an operation. A new object has no version yet.
    pub fn locate(
        &self,
        op: OpType,
        index: u64,
        path: &mut String,
        version: &mut String,
    ) -> Result<usize, String> {
        if op == OpType::Create {
            version.clear();
            return self.path(index, path);
        }
        self.versioned_path(index, path, version)
    }

    /// Returns a slice of the shared ring when possible. Wrapped or stamped
    /// bodies use the caller's reusable operation buffer. Pass the unescaped
    /// path returned by `path`, before HTTP encoding.
    #[inline]
    pub fn payload<'a>(
        &'a self,
        index: u64,
        path: &str,
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        Ok(self.build_payload(index, path, scratch)?.0)
    }

    /// `size` bytes of an object from its byte `from` on. As in v5, the stamps
    /// of each part begin at its own start.
    pub fn part<'a>(
        &'a self,
        index: u64,
        path: &str,
        from: u64,
        size: usize,
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        let (ring, mut content) = self.content(index, path)?;
        content.offset = content.offset.wrapping_add(from);
        content.size = size;
        Ok(content.fill(ring, scratch)?.0)
    }

    /// The bytes of a new object from `from` on, or the first ones of them, for
    /// a target that takes an object of any size bit by bit. Together they are
    /// the same as [Self::payload].
    pub fn piece<'a>(
        &'a self,
        index: u64,
        path: &str,
        from: u64,
        scratch: &'a mut Vec<u8>,
    ) -> Result<&'a [u8], String> {
        let (ring, mut content) = self.content(index, path)?;
        let left = content.size.saturating_sub(from as usize);
        if left == 0 {
            return Ok(&[]);
        }
        content.offset = content.offset.wrapping_add(from);
        content.size = if content.layer == 0 && content.stamp.is_none() {
            // What the ring has without a break.
            ring.len() - (content.offset % ring.len() as u64) as usize
        } else {
            // Each stamp is at the start of a chunk of the object.
            (ring.len() / CHUNK_SIZE).max(1) * CHUNK_SIZE
        }
        .min(left);
        Ok(content.fill(ring, scratch)?.0)
    }

    #[inline]
    pub fn payload_bytes<'a>(&'a self, body: PreparedPayload, scratch: &'a [u8]) -> &'a [u8] {
        match body.0 {
            Some((start, size)) => match &self.ring {
                Some(ring) => ring.slice_at(start, size),
                None => self.shared().payload_bytes(body, scratch),
            },
            None => scratch,
        }
    }

    #[cold]
    fn shared(&self) -> &Self {
        match &self.source {
            Source::Shared(items, _) => items,
            _ => panic!("payload requires CREATE"),
        }
    }

    pub fn prepare_payload(
        &self,
        index: u64,
        path: &str,
        scratch: &mut Vec<u8>,
    ) -> Result<PreparedPayload, String> {
        Ok(self.build_payload(index, path, scratch)?.1)
    }

    // Return both the immediately usable slice and its deferred
    // descriptor. Each caller keeps only the representation it needs.
    #[inline]
    fn build_payload<'a>(
        &'a self,
        index: u64,
        path: &str,
        scratch: &'a mut Vec<u8>,
    ) -> Result<(&'a [u8], PreparedPayload), String> {
        let (ring, content) = self.content(index, path)?;
        content.fill(ring, scratch)
    }

    #[inline]
    fn content(&self, index: u64, path: &str) -> Result<(&SeedRingBuffer, Content), String> {
        let Some(ring) = &self.ring else {
            return match &self.source {
                Source::Shared(items, notes) => {
                    let (ring, mut content) = items.content(index, path)?;
                    if let Some(state) = notes.state(index) {
                        content.offset = state.offset;
                    }
                    Ok((ring, content))
                }
                _ => Err("payload requires CREATE".into()),
            };
        };
        let (offset, size, layer, stamp) = match &self.source {
            Source::Generated(names) => {
                let id = names.id(index);
                let stamp = if ring.is_dedupable() {
                    None
                } else {
                    Some(names.object_id(id, path)?)
                };
                (id, self.size, 0, stamp)
            }
            Source::Evaluated(names, _) => {
                let stamp = (!ring.is_dedupable()).then(|| fnv1a_64(path.as_bytes()));
                (names.id(index), self.size, 0, stamp)
            }
            Source::File(file) | Source::Versioned(file) => file.with_row(index, |row| {
                let stamp = (!ring.is_dedupable()).then(|| fnv1a_64(row.name.as_bytes()));
                (row.offset, row.size, row.layer, stamp)
            })?,
            Source::Canonical(manifest) => {
                let record = manifest.record(index)?;
                let size = usize::try_from(record.size).map_err(|_| "unsupported object size")?;
                let stamp = (!ring.is_dedupable()).then(|| fnv1a_64(record.key.as_bytes()));
                (0, size, 0, stamp)
            }
            Source::Listing(_) | Source::Shared(..) => {
                return Err("payload requires generated items".into());
            }
        };
        let content = Content {
            offset,
            size,
            layer,
            stamp,
        };
        Ok((ring, content))
    }

    /// Write one successful operation in the legacy, headerless Java DATA
    /// format. The caller owns buffering and flush/close error handling.
    pub fn write_row(
        &self,
        writer: &mut impl Write,
        index: u64,
        path: &str,
        size: usize,
    ) -> io::Result<()> {
        if let Source::Shared(items, notes) = &self.source {
            return match notes.state(index) {
                Some(state) => items.write_state(writer, index, path, &state),
                None => items.write_row(writer, index, path, size),
            };
        }
        self.write(writer, index, path, |writer, path, row| match row {
            Some(row) => row.write(writer, path, size),
            None => {
                let offset = match &self.source {
                    Source::Generated(names) | Source::Evaluated(names, _) => names.id(index),
                    // Such a row has no place for a version.
                    _ => 0,
                };
                writeln!(writer, "{path},{offset:x},{size},0/0")
            }
        })
    }

    /// The same for an object that has this `state` now.
    pub fn write_state(
        &self,
        writer: &mut impl Write,
        index: u64,
        path: &str,
        state: &State,
    ) -> io::Result<()> {
        if let Source::Shared(items, _) = &self.source {
            return items.write_state(writer, index, path, state);
        }
        self.write(writer, index, path, |writer, path, _| {
            writeln!(writer, "{path},{state}")
        })
    }

    /// Have somebody `write` the row of the object at `index` under the name that
    /// it has in a list. They also get its row in the list of this step.
    fn write<W: Write>(
        &self,
        writer: &mut W,
        index: u64,
        path: &str,
        write: impl FnOnce(&mut W, &str, Option<Row<'_>>) -> io::Result<()>,
    ) -> io::Result<()> {
        if path.is_empty() || path.contains(UNLISTED) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unrepresentable items.csv name",
            ));
        }
        let plain = path.strip_prefix('/').unwrap_or(path);
        // A relative CREATE destination stays relative in DataItemImpl.toString().
        let create = self.ring.is_some();
        // What an expression gives is only the start of files, and these have
        // the right path.
        let whole = ["/", "${", "#{"]
            .iter()
            .any(|start| self.paths[0].starts_with(start));
        let relative = create && !self.paths[0].is_empty() && !whole;
        let path = if relative { plain } else { path };
        match &self.source {
            Source::File(file) | Source::Versioned(file) => file
                .with_row(index, |row| {
                    // OperationImpl splits a relative source at the last slash.
                    // Its result joins it back in the same form as the input,
                    // which has no first slash.
                    let relative = !create && !row.name.starts_with('/') && row.name.contains('/');
                    let path = if relative { plain } else { path };
                    let new = create && self.from.is_none();
                    write(writer, path, Some(if new { row.whole() } else { row }))
                })
                .map_err(io::Error::other)?,
            Source::Generated(_) | Source::Evaluated(..) | Source::Canonical(_) => {
                write(writer, path, None)
            }
            Source::Listing(_) | Source::Shared(..) => {
                Err(io::Error::other("items need the canonical format"))
            }
        }
    }
}

/// The buckets of generated names. The prefix can have them, if no path does.
fn places(paths: &[String], names: &Naming) -> Buckets {
    let mut buckets = Buckets::default();
    let mut path = String::new();
    for base in paths {
        path.clear();
        join(&mut path, base, names.prefix());
        buckets.add(first_segment(&path));
    }
    buckets
}

/// Replace the buffer with the request path of an object.
#[inline]
fn file_path(buf: &mut String, paths: &[String], create: bool, name: &str) {
    let base = if !create && has_path(name) {
        ""
    } else {
        &paths[0]
    };
    join(buf, base, name);
}

/// The same for a file.
fn local_path(buf: &mut String, paths: &[String], create: bool, name: &str) {
    if create {
        let start = local_base(buf, &paths[0]);
        buf.push_str(name);
        local_join(buf, start);
    } else if has_path(name) || paths[0].is_empty() {
        buf.push_str(name);
    } else {
        file_path(buf, paths, false, name);
    }
}

/// Replace the buffer with the path of an object to copy, which can be a local
/// file.
fn source_path_of(buf: &mut String, from: &str, local: bool, name: &str) {
    buf.clear();
    if !local {
        return join(buf, from, name);
    }
    let start = local_base(buf, from);
    buf.push_str(name);
    local_join(buf, start);
}

/// Put a path before the name of a file that comes next, and say where that
/// starts.
fn local_base(buf: &mut String, path: &str) -> usize {
    buf.push_str(path);
    if !path.is_empty() && !path.ends_with('/') {
        buf.push('/');
    }
    buf.len()
}

/// As in v5, the path goes if the name has it. Unlike in a request, both have to
/// be absolute or relative.
fn local_join(buf: &mut String, start: usize) {
    let (base, name) = buf.split_at(start);
    if is_in(name, base) && !is_in(base, name) {
        buf.drain(..start);
    } else if !base.is_empty() && name.starts_with('/') {
        buf.remove(start);
    }
}

/// Whether the name of a file is this path or begins with it, however many
/// slashes each of them has. Whole paths can also have the directory ".".
pub fn is_in(name: &str, path: &str) -> bool {
    let whole = name.starts_with('/');
    let counts = move |part: &&str| !(part.is_empty() || whole && *part == ".");
    let parts = |text| str::split(text, '/').filter(counts);
    let mut name_parts = parts(name);
    whole == path.starts_with('/') && parts(path).all(|part| name_parts.next() == Some(part))
}

/// A listed name without its version, and that. It does not have a path of the
/// step yet, as what is a key of its own in the list is no version. A slash
/// before such a key does not make it a bucket if a path comes before it.
fn split<'a>(paths: &[String], name: &'a str) -> (&'a str, &'a str) {
    let key = name.strip_prefix('/');
    let key = key.filter(|_| !has_path(name) && !paths[0].is_empty());
    versions::split(key.unwrap_or(name))
}

/// The same for a record of a manifest, which has the bucket of an existing
/// object. A new one gets only its key.
fn record_path(buf: &mut String, paths: &[String], create: bool, record: &Record) {
    if create {
        join(buf, &paths[0], &record.key);
    } else {
        record.path(buf);
    }
}

// ItemNamePaths.holdsPath and join. Keep empty interior segments and the
// distinction between key "bucket/k" under "/bucket" and full path "/bucket/k".
pub(crate) fn join(buf: &mut String, base: &str, name: &str) {
    let candidate = if base.starts_with('/') {
        name
    } else {
        name.strip_prefix('/').unwrap_or(name)
    };
    let holds = !base.is_empty()
        && candidate
            .strip_prefix(base)
            .is_some_and(|rest| base.ends_with('/') || rest.starts_with('/'));
    if !holds && !base.is_empty() {
        if !base.starts_with('/') {
            buf.push('/');
        }
        buf.push_str(base);
        if !base.ends_with('/') {
            buf.push('/');
        }
        buf.push_str(name.strip_prefix('/').unwrap_or(name));
    } else {
        if !name.starts_with('/') {
            buf.push('/');
        }
        buf.push_str(name);
    }
}

pub(crate) fn setting<'a>(v: &'a Value, default: &'a str) -> Result<&'a str, String> {
    if v.is_null() {
        Ok(default)
    } else {
        v.as_str().ok_or_else(|| "expected string setting".into())
    }
}

pub(crate) fn integer(v: &Value, default: i64) -> Result<i64, String> {
    match v {
        Value::Null => Ok(default),
        Value::String(s) => s.parse().map_err(|_| "expected integer setting".into()),
        _ => v.as_i64().ok_or_else(|| "expected integer setting".into()),
    }
}

// BinarySizeFormat accepts IEC labels and the original 1024-based aliases.
pub(crate) fn fixed_size(v: &Value, default: usize) -> Option<usize> {
    match v {
        Value::Null => Some(default),
        Value::String(s) => usize::try_from(spt_core::size::parse_engine(s)?).ok(),
        _ => usize::try_from(v.as_i64()?).ok(),
    }
}
