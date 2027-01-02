//! The pages of a LIST step that measures them. As in v5, several shards of
//! the names are listed at once, each page by page, and nobody checks that
//! they have every name of the bucket.
use super::{Division, Found, MAX_KEYS, PROBES, Part, Settings};
use crate::{artifacts::Note, driver::pace::Pace};
use serde_json::{Value, json};
use spt_driver_s3::{
    ClientConfig,
    list::{Page, Position, Request},
};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Notify;

/// A shard without a page for so long has stalled, which is said as often.
const STALL: Duration = Duration::from_secs(30);

/// The next page of a shard.
pub(crate) struct Turn {
    place: usize,
    pub part: Part,
}

/// What became of a shard. Times are milliseconds since 1970.
#[derive(Default)]
struct Shard {
    prefix: String,
    pages: u64,
    objects: u64,
    time: Duration,
    active: bool,
    /// When a lane first had it. Nobody hears of it before that, as in v5.
    first: u64,
    last: u64,
    warned: u64,
    warnings: u64,
    /// Full pages in a row, and the time of the last one.
    full: u64,
    filled: u64,
    size: u64,
}

#[derive(Default)]
struct State {
    waiting: VecDeque<Turn>,
    /// Shards that have not been listed to their end.
    open: usize,
    pages: u64,
    failed: u64,
    found: Found,
    time: Duration,
    /// Nothing else is listed.
    over: bool,
    /// Without any, the names were not divided.
    shards: Vec<Shard>,
}

pub(crate) struct Shards {
    settings: Settings,
    pub bucket: String,
    prefix: String,
    /// As in v5, a count limit is about pages and about what they name.
    limit: Option<u64>,
    pace: Pace,
    state: Mutex<State>,
    /// A shard waits, or there will never be another one.
    changed: Notify,
    /// The limit is reached.
    full: Notify,
    looked: AtomicU64,
}

fn now() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_millis() as u64
}

fn millis(time: Duration, pages: u64) -> f64 {
    time.as_secs_f64() * 1e3 / pages.max(1) as f64
}

impl Shards {
    pub fn new(
        settings: Settings,
        (bucket, prefix): (&str, &str),
        limit: Option<u64>,
        pace: Pace,
    ) -> Self {
        let shards = Self {
            settings,
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
            limit,
            pace,
            state: Mutex::default(),
            changed: Notify::new(),
            full: Notify::new(),
            looked: AtomicU64::new(0),
        };
        shards.wait_for([prefix.to_owned()]);
        shards
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    fn wait_for(&self, prefixes: impl IntoIterator<Item = String>) {
        let turn = |(place, prefix)| {
            let part = Part::new(prefix);
            Turn { place, part }
        };
        let mut state = self.state();
        state.waiting = prefixes.into_iter().enumerate().map(turn).collect();
        state.open = state.waiting.len();
    }

    fn divide(&self, prefixes: Vec<String>) {
        let shard = |prefix: &String| Shard {
            prefix: prefix.clone(),
            ..Shard::default()
        };
        self.state().shards = prefixes.iter().map(shard).collect();
        self.wait_for(prefixes);
    }

    /// Divide the names for `lanes` before any lane starts. As in v5, the
    /// delimiter with the most groups does that, even if there are names
    /// outside of them, or else the first character of the names.
    pub fn seed(
        &self,
        config: &ClientConfig,
        lanes: usize,
        cancel: &AtomicBool,
    ) -> Result<Vec<Note>, String> {
        let settings = &self.settings;
        let mut notes = Vec::new();
        if settings.sized {
            let text =
                "load.step.limit.size has no effect on a LIST step, whose pages have no size";
            notes.push(("WARN", text.to_owned()));
        }
        let divides = match settings.division {
            Division::Auto => lanes > 1,
            Division::Always => true,
            Division::Never => false,
        };
        if !divides {
            if settings.division == Division::Never && lanes > 1 {
                let text = format!(
                    "LIST sharding mode=none with concurrency={lanes} will duplicate results; using a single seed to preserve correctness. Consider enabling static sharding."
                );
                notes.push(("WARN", text));
            }
            return Ok(notes);
        }
        let mut best = (' ', Vec::new());
        let work = async {
            let mut client = config.client();
            for delimiter in settings.separators.chars() {
                let mut text = [0; 4];
                let request = Request {
                    prefix: &self.prefix,
                    delimiter: delimiter.encode_utf8(&mut text),
                    versions: false,
                    max_keys: MAX_KEYS,
                    position: &Position::Start,
                };
                let page = client.list::<false>(&self.bucket, request).await;
                match page.map_err(|reason| reason.to_string()).and_then(|page| {
                    let prefixes: BTreeSet<_> = page.common_prefixes.into_iter().collect();
                    let inside = prefixes
                        .iter()
                        .all(|prefix| prefix.starts_with(&self.prefix));
                    let outside = "a common prefix is outside the requested one";
                    inside.then_some(prefixes).ok_or(outside.to_owned())
                }) {
                    Ok(found) if found.len() > best.1.len() => {
                        best = (delimiter, found.into_iter().collect());
                    }
                    Ok(_) => {}
                    Err(reason) => {
                        let text = format!("Delimiter probe failure for \"{delimiter}\": {reason}");
                        notes.push(("WARN", text));
                    }
                }
            }
            Ok(())
        };
        let late = "dividing the listing timed out";
        match crate::driver::control(PROBES, late, || cancel.load(Relaxed), work) {
            Ok(()) => {}
            Err(reason) if reason == late => notes.push(("WARN", reason)),
            Err(reason) => return Err(reason),
        }
        let (delimiter, found) = best;
        let (text, prefixes) = if !found.is_empty() && found.len() >= lanes {
            let text = format!(
                "LIST seeding via delimiter '{delimiter}' produced {} prefixes (target concurrency={lanes})",
                found.len()
            );
            (text, found)
        } else {
            let n = settings.starts.len();
            let text = format!("LIST seeding via Base62 fallback produced {n} shards (radix={n})");
            let below = |start: &char| format!("{}{start}", self.prefix);
            (text, settings.starts.iter().map(below).collect())
        };
        notes.push(("INFO", text));
        self.divide(prefixes);
        Ok(notes)
    }

    pub fn request<'a>(&'a self, part: &'a Part) -> Request<'a> {
        part.request(&self.settings)
    }

    /// Whether no other page is listed.
    pub fn is_over(&self) -> bool {
        let state = self.state();
        state.over || state.open == 0
    }

    /// The next page, if there is one right now. None if there will never be
    /// another one.
    pub fn take(&self) -> Option<Option<Turn>> {
        let mut state = self.state();
        if state.over || state.open == 0 {
            return None;
        }
        Some(state.waiting.pop_front())
    }

    /// The page goes out now.
    pub fn start(&self, turn: &Turn) {
        if let Some(shard) = self.state().shards.get_mut(turn.place) {
            shard.last = now();
            if shard.first == 0 {
                (shard.first, shard.active) = (shard.last, true);
            }
        }
    }

    /// The lane that took the page has no way to ask for it. Another one may.
    pub fn give_back(&self, turn: Turn) {
        self.state().waiting.push_front(turn);
        self.changed.notify_one();
    }

    /// Wait for the next page.
    pub async fn next(&self) -> Option<Turn> {
        loop {
            let mut changed = std::pin::pin!(self.changed.notified());
            // From now on it misses nothing.
            changed.as_mut().enable();
            if let Some(turn) = self.take()? {
                return Some(turn);
            }
            changed.await;
        }
    }

    pub fn has_rate(&self) -> bool {
        self.pace.is_limited()
    }

    /// Wait until a page may be sent at the rate of the step. `false` if the
    /// others reach the limit before that.
    pub async fn pace(&self) -> bool {
        let mut full = std::pin::pin!(self.full.notified());
        full.as_mut().enable();
        if self.is_over() {
            return false;
        }
        tokio::select! {
            biased;
            () = full => false,
            () = self.pace.turn() => true,
        }
    }

    /// Count a page, after which its shard waits for the next one.
    pub fn advance(&self, mut turn: Turn, page: Page, time: Duration) -> Found {
        let found = Found {
            objects: page.entries.len() as u64,
            delete_markers: page.delete_markers,
            gap: false,
        };
        let names = found.objects + found.delete_markers;
        let mut state = self.state();
        state.pages += 1;
        state.time += time;
        state.found.objects += found.objects;
        state.found.delete_markers += found.delete_markers;
        let now = now();
        if let Some(shard) = state.shards.get_mut(turn.place) {
            shard.pages += 1;
            shard.objects += names;
            shard.time += time;
            shard.last = now;
            shard.size = names;
            if names >= self.settings.max_keys.into() {
                shard.full += 1;
                shard.filled = now;
            } else {
                shard.full = 0;
            }
        }
        if let Some(position) = page.next {
            turn.part.advance(position);
            state.waiting.push_back(turn);
            self.changed.notify_one();
        } else {
            self.close(&mut state, turn.place);
        }
        self.judge(&mut state);
        found
    }

    /// A page is missing, and nobody can tell where its shard goes on.
    pub fn fail(&self, turn: &Turn) {
        let mut state = self.state();
        state.failed += 1;
        self.close(&mut state, turn.place);
        self.judge(&mut state);
    }

    fn close(&self, state: &mut State, place: usize) {
        if let Some(shard) = state.shards.get_mut(place) {
            shard.active = false;
            shard.last = now();
        }
        state.open -= 1;
        if state.open == 0 {
            self.changed.notify_waiters();
        }
    }

    fn judge(&self, state: &mut State) {
        let names = state.found.entries().unwrap_or(u64::MAX);
        let done = state.pages.max(names).saturating_add(state.failed);
        if !state.over && self.limit.is_some_and(|limit| done >= limit) {
            state.over = true;
            self.changed.notify_waiters();
            self.full.notify_waiters();
        }
    }

    pub fn found(&self) -> Found {
        self.state().found
    }

    /// The shards that have stalled and were not named for a while.
    pub fn stalled(&self, since: Instant) -> Vec<Note> {
        // Every tick of the step asks.
        let second = since.elapsed().as_secs();
        if self.looked.swap(second, Relaxed) == second {
            return Vec::new();
        }
        self.stalled_at(now())
    }

    fn stalled_at(&self, now: u64) -> Vec<Note> {
        let limit = STALL.as_millis() as u64;
        let mut state = self.state();
        let late = state.shards.iter_mut().filter(|shard| {
            let quiet = |since| now.saturating_sub(since) >= limit;
            shard.active && quiet(shard.last) && quiet(shard.warned)
        });
        late.map(|shard| {
            shard.warned = now;
            shard.warnings += 1;
            let text = format!(
                "LIST shard stalled prefix={} lastUpdateMsAgo={} warnings={}",
                shard.prefix,
                now - shard.last,
                shard.warnings
            );
            ("WARN", text)
        })
        .collect()
    }

    /// What the step says about its shards at its end.
    pub fn summary(&self) -> Option<Note> {
        let listed = |shard: &&Shard| shard.first > 0;
        let shards = self.state().shards.iter().filter(listed).count();
        (self.settings.summary && shards > 0).then(|| {
            let text =
                format!("LIST sharding summary: no adaptive splits ({shards} shards observed)");
            ("INFO", text)
        })
    }

    /// Add the shards to the metrics of the step. v5 can divide a shard while
    /// it is listed, which never happens there and is not available here.
    pub fn describe(&self, row: &mut Value) {
        let state = self.state();
        if state.shards.is_empty() {
            return;
        }
        let listed = state.shards.iter().filter(|shard| shard.first > 0);
        let listed = listed.map(|shard| {
            json!({
                "prefix": shard.prefix,
                "pages": shard.pages,
                "objects": shard.objects,
                "avg_page_millis": millis(shard.time, shard.pages),
                "first_update_millis": shard.first,
                "last_update_millis": shard.last,
                "active": shard.active,
                "stall_warnings": shard.warnings,
                "consecutive_full_pages": shard.full,
                "last_page_objects": shard.size,
                "last_page_max_keys": if shard.pages > 0 { self.settings.max_keys } else { 0 },
                "last_full_page_millis": shard.filled,
                "split_count": 0,
                "max_depth": 0,
                "last_split_millis": 0,
                "last_split_reason": "NONE",
                "last_split_children": 0,
            })
        });
        row["list_shards"] = json!({
            "total_pages": state.pages,
            "total_objects": state.found.entries(),
            "avg_page_millis": millis(state.time, state.pages),
            "captured_at_millis": now(),
            "total_splits": 0,
            "max_depth": 0,
            "split_reasons": {},
            "shards": listed.collect::<Vec<_>>(),
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::listing::tests::{page, settings};

    fn shards(list: Value, limit: Option<u64>) -> Shards {
        let settings = settings(list).unwrap();
        Shards::new(settings, ("/bucket", "a/"), limit, Pace::new(0.))
    }

    fn now_or_never(shards: &Shards) -> Option<Option<Turn>> {
        use std::{future::Future, pin::pin, task::*};
        let next = pin!(shards.next());
        match next.poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(turn) => Some(turn),
            Poll::Pending => None,
        }
    }

    #[test]
    fn a_shard_waits_for_its_page_before_the_next_one() {
        let shards = shards(Value::Null, None);
        shards.divide(vec!["a/x".into(), "a/y".into()]);
        let mut turns = [(); 2].map(|()| shards.take().unwrap().unwrap());
        assert!(now_or_never(&shards).is_none());
        turns.reverse();
        let [second, first] = turns;
        shards.advance(second, page(&["a/y"], &[], Some("t")), Duration::ZERO);
        let second = now_or_never(&shards).unwrap().unwrap();
        assert_eq!(second.part.prefix, "a/y");
        assert_eq!(second.part.position, Position::Token("t".into()));
        shards.advance(second, page(&["a/yy"], &[], None), Duration::ZERO);
        assert!(now_or_never(&shards).is_none());
        // Without the other page, the shard has no end.
        shards.fail(&first);
        assert!(now_or_never(&shards).unwrap().is_none());
        assert_eq!(shards.found().entries(), Some(2));
    }

    #[test]
    fn a_count_limits_the_pages_and_what_they_name() {
        for (limit, pages) in [(2, 1), (3, 2), (5, 3)] {
            let shards = shards(Value::Null, Some(limit));
            for n in 1.. {
                let turn = shards.take().unwrap().unwrap();
                let names = &["a/1", "a/2"][..];
                shards.advance(turn, page(names, &[], Some(&n.to_string())), Duration::ZERO);
                assert_eq!(shards.is_over(), n == pages, "{limit} {n}");
                if shards.is_over() {
                    assert!(shards.take().is_none());
                    break;
                }
            }
        }
        // So do empty pages and failures.
        let shards = shards(Value::Null, Some(3));
        shards.divide(vec!["a/x".into(), "a/y".into(), "a/z".into()]);
        let turn = || shards.take().unwrap().unwrap();
        shards.advance(turn(), page(&[], &[], Some("t")), Duration::ZERO);
        shards.fail(&turn());
        assert!(!shards.is_over());
        shards.advance(turn(), page(&[], &[], Some("t")), Duration::ZERO);
        assert!(shards.is_over());
    }

    #[test]
    fn shards_are_described_as_v5_does() {
        let shards = shards(json!({"max_keys": 2, "sharding": {"summary": true}}), None);
        let mut row = json!({});
        shards.describe(&mut row);
        assert_eq!((row, shards.summary()), (json!({}), None));
        // No lane ever asks for a page of the last one.
        shards.divide(["a/x", "a/y", "a/z"].map(str::to_owned).into());
        let first = shards.take().unwrap().unwrap();
        // Another lane gets the page that this one cannot ask for.
        shards.give_back(first);
        let first = now_or_never(&shards).unwrap().unwrap();
        assert_eq!(first.part.prefix, "a/x");
        shards.start(&first);
        let time = Duration::from_millis(3);
        shards.advance(first, page(&["a/x1", "a/x2"], &[], Some("t")), time);
        let second = shards.take().unwrap().unwrap();
        shards.start(&second);
        shards.advance(second, page(&["a/y1"], &[], None), time * 2);
        let third = shards.take().unwrap().unwrap();
        shards.give_back(third);
        let mut row = json!({});
        shards.describe(&mut row);
        let all = &row["list_shards"];
        assert_eq!([&all["total_pages"], &all["total_objects"]], [2, 3]);
        assert_eq!(all["avg_page_millis"], 4.5);
        let of = |i: usize| {
            let keys = [
                "prefix",
                "active",
                "pages",
                "objects",
                "consecutive_full_pages",
            ];
            keys.map(|key| all["shards"][i][key].clone())
        };
        let expected = [json!("a/x"), json!(true), json!(1), json!(2), json!(1)];
        assert_eq!(of(0), expected);
        let expected = [json!("a/y"), json!(false), json!(1), json!(1), json!(0)];
        assert_eq!(of(1), expected);
        assert_eq!(all["shards"].as_array().unwrap().len(), 2);
        assert!(shards.summary().unwrap().1.ends_with("(2 shards observed)"));
        // The second one has ended.
        let late = now() + 30_000;
        assert_eq!(shards.stalled_at(late - 1_000).len(), 0);
        assert_eq!(shards.stalled_at(late).len(), 1);
        assert_eq!(shards.stalled_at(late + 29_999).len(), 0);
        let (_, text) = &shards.stalled_at(late + 30_000)[0];
        assert!(
            text.contains("prefix=a/x ") && text.ends_with("warnings=2"),
            "{text}"
        );
    }
}
