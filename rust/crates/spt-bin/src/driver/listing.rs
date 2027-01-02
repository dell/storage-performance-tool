//! Finds the objects of a LIST step. The requested names are divided into
//! parts before the step starts, and one lane follows a part page by page.
//! What the parts name together is either everything or not a result. A step
//! that only measures the pages has [shards] instead.
pub(crate) mod lanes;
pub(crate) mod shards;

use crate::artifacts::Note;
use serde_json::{Value, json};
use spt_core::StepKind;
use spt_driver_s3::{
    ClientConfig, RequestError,
    list::{MAX_KEYS, Page, Position, Request},
};
use std::{
    collections::{BTreeSet, HashSet, VecDeque},
    hash::BuildHasher,
    ops::Bound::{Included, Unbounded},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

/// Dividing a listing is optional, so do not wait long for it.
const PROBES: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq)]
enum Division {
    /// Only for concurrent lanes.
    Auto,
    Always,
    Never,
}

/// The settings under `load.op.list`.
pub(crate) struct Settings {
    delimiter: String,
    versions: bool,
    max_keys: u32,
    division: Division,
    /// Each character may separate the names into groups.
    separators: String,
    /// The names of a step that only measures can start with each of them.
    starts: Vec<char>,
    summary: bool,
    /// Whether the step has a size limit.
    pub sized: bool,
}

/// As in Java, where a space that forbids a line break is none.
fn is_space(c: char) -> bool {
    match c {
        '\u{1c}'..='\u{1f}' => true,
        '\u{85}' | '\u{a0}' | '\u{2007}' | '\u{202f}' => false,
        _ => c.is_whitespace(),
    }
}

/// The characters that v5 expects names to start with.
const STARTS: &str = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

impl Settings {
    pub fn parse(v: &Value) -> Result<Self, String> {
        let list = &v["load"]["op"]["list"];
        let sharding = &list["sharding"];
        let text = |value: &Value, name: &str| match value {
            Value::Null => Ok(String::new()),
            Value::String(text) => Ok(text.clone()),
            _ => Err(format!("invalid load.op.list.{name}")),
        };
        let number = |value: &Value, name: &str| match value {
            Value::Null => Ok(0),
            value => value
                .as_i64()
                .or_else(|| value.as_str()?.parse().ok())
                .ok_or_else(|| format!("invalid load.op.list.{name}")),
        };
        let max_keys = number(&list["max_keys"], "max_keys")?;
        let mode = text(&sharding["mode"], "sharding.mode")?;
        let division = match mode.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Division::Auto,
            "static" => Division::Always,
            "none" => Division::Never,
            _ => return Err("load.op.list.sharding.mode must be auto, static or none".into()),
        };
        let mut separators = text(&sharding["delimiters"], "sharding.delimiters")?;
        if separators.chars().all(is_space) {
            separators = "/-_.".into();
        }
        let mut starts = Vec::new();
        let charset = text(&sharding["charset"], "sharding.charset")?;
        let all = if charset.is_empty() { STARTS } else { &charset };
        for start in all.chars() {
            if !starts.contains(&start) {
                starts.push(start);
            }
        }
        let radix = number(&sharding["radix"], "sharding.radix")?;
        if radix > starts.len() as i64 {
            return Err(format!(
                "load.op.list.sharding.radix is {radix}, and the charset has only {} characters",
                starts.len()
            ));
        }
        if radix > 0 {
            starts.truncate(radix as usize);
        }
        Ok(Self {
            delimiter: text(&list["delimiter"], "delimiter")?,
            versions: list["include_versions"] == true,
            max_keys: match max_keys {
                ..=0 => MAX_KEYS,
                n => n.min(MAX_KEYS.into()) as u32,
            },
            division,
            separators,
            starts,
            summary: sharding["summary"] == true,
            sized: false,
        })
    }
}

/// Whether a step without metadata mode can list.
pub(crate) fn validate(v: &Value, kind: StepKind) -> Result<(), String> {
    if kind.several() || kind == StepKind::Mixed {
        return Err(
            "only a step of its own can be a LIST without storage.integrity.mode=metadata".into(),
        );
    }
    if !spt_core::uses_s3(v) {
        return Err("a LIST step requires the s3, s3-rdma or s3-aws storage driver".into());
    }
    if v["item"]["output"]["file"]
        .as_str()
        .is_some_and(|file| !file.is_empty())
    {
        return Err(
            "a LIST step has an item.output.file only with storage.integrity.mode=metadata".into(),
        );
    }
    Ok(())
}

/// What a listing has named.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Found {
    pub objects: u64,
    pub delete_markers: u64,
    /// A name that it owes is missing. Other reasons can make the step fail too,
    /// so its custody has to say this.
    pub gap: bool,
}

impl Found {
    /// The operations that this counts as.
    pub fn entries(self) -> Option<u64> {
        self.objects.checked_add(self.delete_markers)
    }

    /// Add these counts to the custody of a step.
    pub fn describe(self, custody: &mut Value) {
        custody["listed_objects"] = json!(self.objects);
        custody["listed_delete_markers"] = json!(self.delete_markers);
        if self.gap {
            custody["listing_gap"] = json!(true);
        }
    }

    pub fn read(custody: &Value) -> Option<Self> {
        Some(Self {
            objects: custody["listed_objects"].as_u64()?,
            delete_markers: custody["listed_delete_markers"].as_u64()?,
            gap: custody["listing_gap"] == true,
        })
    }
}

/// All names with this prefix, from `position` on.
#[derive(Debug, PartialEq)]
pub(crate) struct Part {
    prefix: String,
    position: Position,
    /// The hashes of all positions so far, as pages must not go around in a
    /// circle and name the same objects again.
    passed: HashSet<u64>,
}

impl Part {
    pub fn new(prefix: String) -> Self {
        Self {
            prefix,
            position: Position::Start,
            passed: HashSet::new(),
        }
    }

    pub fn request<'a>(&'a self, settings: &'a Settings) -> Request<'a> {
        Request {
            delimiter: &settings.delimiter,
            versions: settings.versions,
            ..self.plain(settings.max_keys)
        }
    }

    /// For the current objects themselves.
    pub fn plain(&self, max_keys: u32) -> Request<'_> {
        Request {
            prefix: &self.prefix,
            delimiter: "",
            versions: false,
            max_keys,
            position: &self.position,
        }
    }

    /// Whether a page leads on.
    pub fn check(&self, page: &Page) -> Result<(), RequestError> {
        if let Some(next) = &page.next
            && self.passed.contains(&self.hash(next))
        {
            return Err(RequestError::Listing("its next page was there before"));
        }
        Ok(())
    }

    fn hash(&self, position: &Position) -> u64 {
        self.passed.hasher().hash_one(position)
    }

    /// Go on from `next`, which the last page named.
    pub fn advance(&mut self, next: Position) {
        self.passed.insert(self.hash(&next));
        self.position = next;
    }
}

pub(crate) struct Listing {
    settings: Settings,
    pub bucket: String,
    prefix: String,
    waiting: Mutex<VecDeque<Part>>,
    owed: Mutex<Owed>,
    /// Parts that have not been listed to their end.
    open: AtomicUsize,
    failed: AtomicBool,
    objects: AtomicU64,
    delete_markers: AtomicU64,
}

/// Names that were seen before the listing and that no page has shown again.
/// One name can be both, an object and the prefix of others.
#[derive(Default)]
struct Owed {
    keys: HashSet<String>,
    prefixes: HashSet<String>,
}

/// Why a listing that a worker calls finished is not whole.
pub(crate) const UNREAD: &str = "the listing ended before all of its pages were read";
pub(crate) const LEFT_OUT: &str =
    "the listing left out names that the storage had shown just before";

impl Listing {
    pub fn new(settings: Settings, (bucket, prefix): (&str, &str)) -> Self {
        let listing = Self {
            settings,
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
            waiting: Mutex::default(),
            owed: Mutex::default(),
            open: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            objects: AtomicU64::new(0),
            delete_markers: AtomicU64::new(0),
        };
        listing.divide([prefix.to_owned()].into());
        listing
    }

    fn divide(&self, prefixes: BTreeSet<String>) {
        let parts: VecDeque<_> = prefixes.into_iter().map(Part::new).collect();
        self.open.store(parts.len(), Relaxed);
        *self.waiting.lock().unwrap() = parts;
    }

    /// Try to divide the names for `lanes` before any lane starts. This only
    /// saves time, so a failed request leaves a note and one part.
    pub fn seed(
        &self,
        config: &ClientConfig,
        lanes: usize,
        cancel: &AtomicBool,
    ) -> Result<Vec<Note>, String> {
        let settings = &self.settings;
        let wanted = match settings.division {
            Division::Auto => lanes > 1,
            Division::Always => true,
            Division::Never => false,
        };
        let mut notes = Vec::new();
        // As in v5, a listing of versions stays whole. A configured delimiter
        // asks for one level of names, which the groups would be below.
        if !wanted || settings.versions || !settings.delimiter.is_empty() {
            return Ok(notes);
        }
        let mut names = Owed::default();
        let work = async {
            let mut client = config.client();
            let mut best = BTreeSet::new();
            for separator in settings.separators.chars() {
                let mut text = [0; 4];
                let request = Request {
                    prefix: &self.prefix,
                    delimiter: separator.encode_utf8(&mut text),
                    versions: false,
                    max_keys: MAX_KEYS,
                    position: &Position::Start,
                };
                match client.list::<false>(&self.bucket, request).await {
                    Ok(page) => {
                        let keys = page.entries.iter().map(|entry| entry.key.clone());
                        names.keys.extend(keys);
                        names.prefixes.extend(page.common_prefixes.iter().cloned());
                        let groups = groups(page, &self.prefix, separator)?;
                        if groups.len() > best.len() {
                            best = groups;
                        }
                    }
                    Err(reason) => {
                        let text = format!("cannot divide the listing by {separator:?}: {reason}");
                        notes.push(("WARN", text));
                    }
                }
            }
            // A service that contradicts itself gets no other question.
            if !names.keys.iter().all(|name| finds(&best, name))
                || !names.prefixes.iter().all(|name| reaches(&best, name))
            {
                best.clear();
            }
            Ok(best)
        };
        let late = "dividing the listing timed out";
        match super::control(PROBES, late, || cancel.load(Relaxed), work) {
            Ok(groups) => {
                if !groups.is_empty() && groups.len() >= lanes {
                    notes.push(("INFO", format!("listing {} prefixes", groups.len())));
                    self.divide(groups);
                }
            }
            Err(reason) if reason == late => notes.push(("WARN", reason)),
            Err(reason) => return Err(reason),
        }
        // Even if there was no time for all of them, the listing has to show
        // these names again.
        *self.owed.lock().unwrap() = names;
        Ok(notes)
    }

    /// Work for a lane that has none. A lane keeps its part to the end, so
    /// nothing is left to do once the queue is empty.
    pub fn take(&self) -> Option<Part> {
        self.waiting.lock().unwrap().pop_front()
    }

    /// A listing with a gap is useless, so no lane goes on after a failure.
    pub fn failed(&self) -> bool {
        self.failed.load(Relaxed)
    }

    pub fn fail(&self) {
        self.failed.store(true, Relaxed);
    }

    pub fn request<'a>(&'a self, part: &'a Part) -> Request<'a> {
        part.request(&self.settings)
    }

    /// Count a page, and return what is left of its part.
    pub fn advance(&self, mut part: Part, page: Page) -> (Found, Option<Part>) {
        let found = Found {
            objects: page.entries.len() as u64,
            delete_markers: page.delete_markers,
            gap: false,
        };
        self.settle(&page);
        self.objects.fetch_add(found.objects, Relaxed);
        self.delete_markers.fetch_add(found.delete_markers, Relaxed);
        let rest = match page.next {
            Some(position) => {
                part.advance(position);
                Some(part)
            }
            None => {
                self.open.fetch_sub(1, Relaxed);
                None
            }
        };
        (found, rest)
    }

    pub fn found(&self) -> Found {
        Found {
            objects: self.objects.load(Relaxed),
            delete_markers: self.delete_markers.load(Relaxed),
            gap: false,
        }
    }

    /// Strike off what this page shows of the names that are owed.
    fn settle(&self, page: &Page) {
        let mut owed = self.owed.lock().unwrap();
        if owed.keys.is_empty() && owed.prefixes.is_empty() {
            return;
        }
        for key in page.entries.iter().map(|entry| entry.key.as_str()) {
            owed.keys.remove(key);
            if owed.prefixes.is_empty() {
                continue;
            }
            let below = key.get(self.prefix.len()..).unwrap_or_default();
            for separator in self.settings.separators.chars() {
                if let Some(at) = below.find(separator) {
                    let end = self.prefix.len() + at + separator.len_utf8();
                    owed.prefixes.remove(&key[..end]);
                }
            }
        }
    }

    /// Why this is not the whole listing, once its lanes have ended.
    pub fn gap(&self) -> Option<&'static str> {
        if self.open.load(Relaxed) > 0 {
            return Some(UNREAD);
        }
        let owed = self.owed.lock().unwrap();
        let whole = owed.keys.is_empty() && owed.prefixes.is_empty();
        (!whole).then_some(LEFT_OUT)
    }
}

/// The prefixes that stand for every name under `root`, or none if the page
/// has names of its own or does not show all of them. Each prefix has to end
/// with its only `separator` below `root`, so that no name has two of them.
fn groups(page: Page, root: &str, separator: char) -> Result<BTreeSet<String>, String> {
    if page
        .common_prefixes
        .iter()
        .any(|prefix| !prefix.starts_with(root))
    {
        return Err("the storage returned a common prefix outside the requested one".into());
    }
    let single = |prefix: &String| {
        let name = prefix[root.len()..].strip_suffix(separator);
        name.is_some_and(|name| !name.contains(separator))
    };
    if !page.entries.is_empty() || page.next.is_some() || !page.common_prefixes.iter().all(single) {
        return Ok(BTreeSet::new());
    }
    Ok(page.common_prefixes.into_iter().collect())
}

/// Whether listing each of `groups` finds `key`. No group is the start of
/// another one.
fn finds(groups: &BTreeSet<String>, key: &str) -> bool {
    let mut before = groups.range::<str, _>((Unbounded, Included(key)));
    before
        .next_back()
        .is_some_and(|group| key.starts_with(group.as_str()))
}

/// Whether listing each of `groups` finds a key that starts with `prefix`.
fn reaches(groups: &BTreeSet<String>, prefix: &str) -> bool {
    let mut after = groups.range::<str, _>((Included(prefix), Unbounded));
    finds(groups, prefix) || after.next().is_some_and(|group| group.starts_with(prefix))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use spt_driver_s3::list::Entry;

    pub fn settings(list: Value) -> Result<Settings, String> {
        Settings::parse(&json!({"load":{"op":{"list":list}}}))
    }

    pub fn page(keys: &[&str], prefixes: &[&str], next: Option<&str>) -> Page {
        Page {
            entries: keys
                .iter()
                .map(|key| Entry {
                    key: (*key).into(),
                    size: 1,
                    version: String::new(),
                })
                .collect(),
            delete_markers: 0,
            common_prefixes: prefixes.iter().map(|p| (*p).into()).collect(),
            next: next.map(|token| Position::Token(token.into())),
        }
    }

    #[test]
    fn settings_have_the_defaults_of_v5() {
        let of = |list| {
            let s = settings(list).ok()?;
            Some((s.max_keys, s.division == Division::Auto, s.separators))
        };
        let default = Some((1000, true, "/-_.".to_owned()));
        assert_eq!(of(Value::Null), default);
        assert_eq!(of(json!({"max_keys":0,"delimiter":null})), default);
        assert_eq!(of(json!({"max_keys":5000})), default);
        assert_eq!(
            of(json!({"max_keys":-1, "sharding":{"delimiters":" "}})),
            default
        );
        // No blank in Java.
        let separators = |s: &str| of(json!({"sharding":{"delimiters":s}})).unwrap().2;
        assert_eq!(separators("\u{a0}"), "\u{a0}");
        assert_eq!(separators("\u{1c}\u{2003}"), "/-_.");
        assert_eq!(
            of(json!({"max_keys":"7","sharding":{"mode":"STATIC","delimiters":"+"}})),
            Some((7, false, "+".into()))
        );
        for bad in [
            json!({"max_keys":1.5}),
            json!({"max_keys":"many"}),
            json!({"delimiter":1}),
            json!({"sharding":{"mode":"some"}}),
            json!({"sharding":{"delimiters":["/"]}}),
            json!({"sharding":{"radix":63}}),
            json!({"sharding":{"radix":"some"}}),
            json!({"sharding":{"charset":"aba", "radix":3}}),
        ] {
            assert!(settings(bad.clone()).is_err(), "{bad}");
        }
        let starts = |sharding| {
            let settings = settings(json!({"sharding":sharding})).unwrap();
            settings.starts.into_iter().collect::<String>()
        };
        assert_eq!(starts(Value::Null), STARTS);
        assert_eq!(starts(json!({"charset":"", "radix":11})), "0123456789a");
        assert_eq!(starts(json!({"charset":"caéca", "radix":-1})), "caé");
        assert_eq!(starts(json!({"charset":"caéca", "radix":"2"})), "ca");
    }

    #[test]
    fn only_groups_that_stand_for_every_name_divide_a_listing() {
        let count = |page| groups(page, "a/", '/').map(|groups| groups.len());
        assert_eq!(count(page(&[], &["a/x/", "a/y/", "a/x/"], None)), Ok(2));
        assert_eq!(count(page(&["a/z"], &["a/x/"], None)), Ok(0));
        assert_eq!(count(page(&[], &["a/x/"], Some("t"))), Ok(0));
        assert!(count(page(&[], &["a/x/", "b/"], None)).is_err());
        for odd in ["a/", "a/x", "a/x/y/"] {
            assert_eq!(count(page(&[], &["a/x/", "a/z/", odd], None)), Ok(0));
        }
        assert_eq!(count(page(&[], &["a/x/", "a//"], None)), Ok(2));
    }

    #[test]
    fn a_division_has_a_place_for_every_name_that_was_seen() {
        let groups = ["a/", "b-1/", "b-2/", "d/"].map(str::to_owned).into();
        for name in ["a/", "a/1", "b-1/x/y", "d/~"] {
            assert!(finds(&groups, name) && reaches(&groups, name), "{name}");
        }
        for name in ["a", "b", "b-"] {
            assert!(!finds(&groups, name) && reaches(&groups, name), "{name}");
        }
        for name in ["c/1", "b-3/1", "b-3", "a-", "0", "e"] {
            assert!(!finds(&groups, name) && !reaches(&groups, name), "{name}");
        }
        assert!(!reaches(&BTreeSet::new(), "a"));
    }

    #[test]
    fn a_listing_is_complete_once_every_part_has_ended() {
        let listing = Listing::new(settings(Value::Null).unwrap(), ("/bucket", "a/"));
        listing.divide(["a/x".to_owned(), "a/y".to_owned()].into());
        let (first, second) = (listing.take().unwrap(), listing.take().unwrap());
        assert_eq!(listing.take(), None);
        let (_, rest) = listing.advance(second, page(&["a/y1", "a/y2"], &[], None));
        assert!(rest.is_none() && listing.gap().is_some());
        let (_, rest) = listing.advance(first, page(&["a/x1"], &[], Some("t")));
        let rest = rest.unwrap();
        let check = |page| rest.check(&page).is_ok();
        assert!(check(page(&["a/x2"], &[], Some("u"))));
        assert!(!check(page(&["a/x2"], &[], Some("t"))));
        assert!(listing.gap().is_some());
        assert!(listing.advance(rest, page(&[], &[], None)).1.is_none());
        assert!(listing.gap().is_none());
        assert_eq!(listing.found().entries(), Some(3));
    }

    #[test]
    fn a_division_has_to_show_again_what_led_to_it() {
        let list = |shown: &[&str], prefixes: &[&str], keys: &[&str]| {
            let listing = Listing::new(settings(Value::Null).unwrap(), ("/bucket", "a-/"));
            let set = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
            *listing.owed.lock().unwrap() = Owed {
                keys: set(shown),
                prefixes: set(prefixes),
            };
            let part = listing.take().unwrap();
            assert!(listing.advance(part, page(keys, &[], None)).1.is_none());
            listing.gap()
        };
        let keys = ["a-/x/1", "a-/x/2-3.4", "a-/y_"];
        let prefixes = ["a-/x/", "a-/x/2-", "a-/x/2-3.", "a-/y_"];
        assert_eq!(list(&keys, &prefixes, &keys), None);
        assert_eq!(list(&[], &[], &keys), None);
        for name in ["a-/x/2", "a-/x/3", "a-/z/", "a-/y"] {
            assert!(list(&[name], &prefixes, &keys).is_some(), "{name}");
            assert!(list(&keys, &["a-/x/", name], &keys).is_some(), "{name}");
        }
        // Objects below a prefix do not stand for one with its name.
        assert_eq!(list(&["a-/x/"], &["a-/x/"], &keys), Some(LEFT_OUT));
    }

    #[test]
    fn pages_that_go_around_are_noticed() {
        // Seven pages lead to a circle of five.
        let next = |n: u32| if n < 12 { n + 1 } else { 8 };
        let listing = Listing::new(settings(Value::Null).unwrap(), ("/bucket", ""));
        let mut part = listing.take().unwrap();
        let mut n = 0;
        for pages in 0.. {
            n = next(n);
            let page = page(&["a"], &[], Some(&n.to_string()));
            if part.check(&page).is_err() {
                // No page is counted twice.
                assert_eq!(pages, 12);
                break;
            }
            part = listing.advance(part, page).1.unwrap();
        }
    }
}
