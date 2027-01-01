//! Where each request goes, if it does not simply stay on its client's
//! connection. These modes place load, they do not measure it, so they may
//! cost what the default mode must not.

use spt_http::dns::{Resolver, Unresolved};
use spt_http::{After, Idle};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::time::{Duration, Instant};

pub(crate) const ROUND_ROBIN: &str = "round-robin";
pub(crate) const PER_REQUEST_DNS: &str = "per-request-dns";

/// Destinations that have a count of their own.
const TRACKED: usize = 256;
const OTHER: &str = "other";

pub(crate) enum Mode {
    /// Of these addresses, one after the other.
    RoundRobin(Vec<SocketAddrV4>, Arc<Idle>),
    /// What the DNS says at that moment, and the port.
    Dns(Resolver, u16),
}

/// A line for the log of the step, with its level.
pub type Note = (&'static str, String);

pub(crate) struct Selection {
    mode: Arc<Mode>,
    /// What to say before the first request.
    pub about: Arc<Vec<Note>>,
    /// Only for the few requests beside the operations.
    aside: bool,
    next: AtomicUsize,
    counts: Mutex<Counts>,
}

#[derive(Default)]
struct Counts {
    selections: BTreeMap<String, u64>,
    /// New, reused, failed and cancelled connections.
    connections: [u64; 4],
    lookups: u64,
    unresolved: BTreeMap<&'static str, u64>,
    /// Of all lookups, and the shortest and the longest of them.
    waited: [Duration; 3],
}

#[derive(Clone, Copy)]
enum End {
    New,
    Reused,
    Failed,
    Cancelled,
}

/// A selection whose connection is not there yet.
pub(crate) struct Attempt<'a>(&'a Selection, End);

impl Attempt<'_> {
    /// Whether there is a `new` connection, or none.
    pub fn end(mut self, new: Option<bool>) {
        self.1 = match new {
            Some(true) => End::New,
            Some(false) => End::Reused,
            None => End::Failed,
        };
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.0.counts.lock().unwrap().connections[self.1 as usize] += 1;
    }
}

/// A lookup without an answer, which ends with the step at the latest.
struct Lookup<'a>(&'a Selection, Instant, Option<&'static str>);

impl Drop for Lookup<'_> {
    fn drop(&mut self) {
        let took = self.1.elapsed();
        let counts = &mut *self.0.counts.lock().unwrap();
        counts.lookups += 1;
        if let Some(reason) = self.2 {
            *counts.unresolved.entry(reason).or_default() += 1;
        }
        let [all, shortest, longest] = &mut counts.waited;
        *shortest = if counts.lookups == 1 {
            took
        } else {
            took.min(*shortest)
        };
        *longest = took.max(*longest);
        *all += took;
    }
}

impl Selection {
    pub fn new(mode: Mode, about: Vec<Note>) -> Self {
        Self::with(Arc::new(mode), Arc::new(about), false)
    }

    fn with(mode: Arc<Mode>, about: Arc<Vec<Note>>, aside: bool) -> Self {
        Self {
            mode,
            about,
            aside,
            next: AtomicUsize::new(0),
            counts: Mutex::default(),
        }
    }

    /// The same from its start, for the few requests beside the operations.
    pub fn aside(&self) -> Self {
        Self::with(self.mode.clone(), self.about.clone(), true)
    }

    /// Another client can have a connection of its own.
    pub fn join(&self) {
        if let Mode::RoundRobin(_, idle) = &*self.mode
            && !self.aside
        {
            idle.extend();
        }
    }

    /// What a client does with its connections to the endpoint at `place`.
    pub fn after(&self, place: usize) -> After {
        match &*self.mode {
            Mode::Dns(..) => After::Leave,
            Mode::RoundRobin(..) if self.aside => After::Close,
            Mode::RoundRobin(_, idle) => After::Share(idle.clone(), place),
        }
    }

    /// Select for one request. Returns the place of the endpoint, and the
    /// address of its host unless the endpoint has it.
    pub async fn next(&self) -> Result<(usize, Option<Ipv4Addr>, Attempt<'_>), Unresolved> {
        let (place, address, destination) = match &*self.mode {
            Mode::RoundRobin(all, _) => {
                let place = self.next.fetch_add(1, Relaxed) % all.len();
                (place, None, all[place])
            }
            Mode::Dns(resolver, port) => {
                let mut lookup = Lookup(self, Instant::now(), Some("CANCELLED"));
                let answer = resolver.lookup().await;
                lookup.2 = answer.err().map(Unresolved::name);
                drop(lookup);
                let address = answer?;
                (0, Some(address), SocketAddrV4::new(address, *port))
            }
        };
        let mut counts = self.counts.lock().unwrap();
        let mut name = destination.to_string();
        if counts.selections.len() >= TRACKED && !counts.selections.contains_key(&name) {
            name = OTHER.into();
        }
        *counts.selections.entry(name).or_default() += 1;
        drop(counts);
        Ok((place, address, Attempt(self, End::Cancelled)))
    }

    /// What to say after the last request, as in v5.
    pub fn summary(&self) -> String {
        let counts = self.counts.lock().unwrap();
        let [new, reused, failed, cancelled] = counts.connections;
        let name = match &*self.mode {
            Mode::RoundRobin(..) => ROUND_ROBIN,
            Mode::Dns(..) => PER_REQUEST_DNS,
        };
        // Each connection ends with the step.
        let mut text = format!(
            "endpoint selection {name} summary: selections {}; connections new={new} reused={reused} failed={failed} cancelled={cancelled} closed={new}",
            map(&counts.selections)
        );
        if counts.lookups > 0 {
            let [all, shortest, longest] = counts.waited.map(|time| time.as_secs_f64() * 1e3);
            write!(
                text,
                "; DNS lookups={} failures={} latency ms min/mean/max={shortest:.2}/{:.2}/{longest:.2}",
                counts.lookups,
                map(&counts.unresolved),
                all / counts.lookups as f64
            )
            .unwrap();
        }
        text
    }
}

fn map<K: std::fmt::Display>(counts: &BTreeMap<K, u64>) -> String {
    let all: Vec<_> = counts.iter().map(|(k, n)| format!("{k}={n}")).collect();
    format!("{{{}}}", all.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    fn wait<T>(work: impl Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(work)
    }

    #[test]
    fn each_request_goes_to_the_next_address() {
        let all: Vec<SocketAddrV4> = ["192.0.2.2:9000", "192.0.2.1:9000", "192.0.2.3:9001"]
            .map(|address| address.parse().unwrap())
            .to_vec();
        let mode = Mode::RoundRobin(all, Arc::new(Idle::new(3)));
        let selection = Selection::new(mode, Vec::new());
        wait(async {
            let ends = [Some(true), Some(false), None, Some(true)];
            for (i, end) in ends.into_iter().enumerate() {
                let (place, address, attempt) = selection.next().await.unwrap();
                assert_eq!((place, address), (i % 3, None));
                attempt.end(end);
            }
            // One that the end of the step interrupts.
            drop(selection.next().await.unwrap());
        });
        assert_eq!(
            selection.summary(),
            "endpoint selection round-robin summary: selections {192.0.2.1:9000=2, 192.0.2.2:9000=2, 192.0.2.3:9001=1}; \
             connections new=2 reused=1 failed=1 cancelled=1 closed=2"
        );
        let none = "selections {}; connections new=0 reused=0 failed=0 cancelled=0 closed=0";
        assert!(selection.aside().summary().ends_with(none));
    }

    #[test]
    fn only_so_many_addresses_have_counts() {
        let all = (0..TRACKED + 9).map(|i| SocketAddrV4::new(Ipv4Addr::LOCALHOST, i as u16 + 1));
        let mode = Mode::RoundRobin(all.collect(), Arc::new(Idle::new(0)));
        let selection = Selection::new(mode, Vec::new());
        wait(async {
            for _ in 0..2 * (TRACKED + 9) {
                selection.next().await.unwrap().2.end(None);
            }
        });
        let counts = selection.counts.lock().unwrap();
        assert_eq!(counts.selections.len(), TRACKED + 1);
        assert_eq!(counts.selections[OTHER], 18);
    }

    #[test]
    fn a_lookup_is_counted_however_it_ends() {
        // A server that never answers.
        let socket = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let server = SocketAddrV4::new(Ipv4Addr::LOCALHOST, socket.local_addr().unwrap().port());
        let name = |name| {
            let resolver = Resolver::new(name, vec![server], Duration::from_millis(50));
            Selection::new(Mode::Dns(resolver, 9000), Vec::new())
        };
        let local = name("a.localhost");
        wait(async {
            let (place, address, attempt) = local.next().await.unwrap();
            assert_eq!((place, address), (0, Some(Ipv4Addr::LOCALHOST)));
            attempt.end(Some(true));
        });
        let text = local.summary();
        assert!(text.contains("{127.0.0.1:9000=1}"), "{text}");
        assert!(text.contains("DNS lookups=1 failures={} latency"), "{text}");
        let silent = name("store.example");
        wait(async {
            let mut given_up = Box::pin(silent.next());
            let begun = std::future::poll_fn(|cx| Poll::Ready(given_up.as_mut().poll(cx)));
            assert!(begun.await.is_pending());
            drop(given_up);
            assert!(silent.next().await.is_err());
        });
        let text = silent.summary();
        assert!(
            text.contains("DNS lookups=2 failures={CANCELLED=1, TIMEOUT=1}"),
            "{text}"
        );
        assert!(
            text.contains("new=0 reused=0 failed=0 cancelled=0"),
            "{text}"
        );
    }
}
