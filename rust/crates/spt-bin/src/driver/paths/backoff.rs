//! Per-path connect back-off. Reuse of an open socket bypasses this gate.
use std::{
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
pub(super) struct Backoff {
    epoch: u64,
    delay: Duration,
    until: Option<Instant>,
    trial: bool,
}

impl Backoff {
    fn begin(&mut self, now: Instant) -> Option<u64> {
        if self.trial || self.until.is_some_and(|end| now < end) {
            return None;
        }
        self.trial = self.until.is_some();
        Some(self.epoch)
    }

    fn finish(&mut self, epoch: u64, connected: bool, now: Instant) {
        if connected {
            if self.until.is_none() {
                return;
            }
            self.delay = Duration::ZERO;
            self.until = None;
        } else if self.epoch == epoch && self.until.is_none_or(|end| now >= end) {
            self.delay = (self.delay * 2).clamp(Duration::from_millis(100), Duration::from_secs(5));
            self.until = Some(now + self.delay);
        } else {
            return;
        }
        self.trial = false;
        self.epoch += 1;
    }

    // Only throttle failed paths while at least one other path is
    // healthy. In a complete outage D87 requires real attempts to keep
    // advancing the failure budget.
    pub(super) fn reserve(&mut self, failing: &AtomicUsize, routes: usize) -> Option<u64> {
        self.begin(Instant::now())
            .or_else(|| (failing.load(Relaxed) == routes).then_some(self.epoch))
    }

    /// The reserved attempt ended before it tried to connect. Another lane
    /// may take the trial at once.
    pub(super) fn abandon(&mut self, epoch: u64) {
        if self.epoch == epoch {
            self.trial = false;
        }
    }

    pub(super) fn epoch(&self) -> u64 {
        self.epoch
    }

    fn complete(&mut self, epoch: u64, connected: bool, failing: &AtomicUsize) {
        let was = self.until.is_some();
        self.finish(epoch, connected, Instant::now());
        // Each gate owns exactly one vote. Only transitions write a
        // shared cache line. Healthy reuse never takes the gate.
        match (was, self.until.is_some()) {
            (false, true) => {
                failing.fetch_add(1, Relaxed);
            }
            (true, false) => {
                failing.fetch_sub(1, Relaxed);
            }
            _ => {}
        }
    }
}

pub(super) async fn connect(
    client: &mut spt_driver_s3::Client,
    gate: &Mutex<Backoff>,
    failing: &AtomicUsize,
    epoch: u64,
) -> bool {
    struct Attempt<'a>(&'a Mutex<Backoff>, u64);
    impl Drop for Attempt<'_> {
        fn drop(&mut self) {
            self.0.lock().unwrap().abandon(self.1);
        }
    }
    // If this is dropped with its load, others can still use the path.
    let attempt = Attempt(gate, epoch);
    let connected = client.connect().await.is_ok();
    std::mem::forget(attempt);
    gate.lock().unwrap().complete(epoch, connected, failing);
    connected
}

#[test]
fn one_trial_and_stale_failures_do_not_extend_the_deadline() {
    let mut gate = Backoff::default();
    let mut now = Instant::now();
    let old = gate.begin(now).unwrap();
    for ms in [100, 200, 400, 800, 1600, 3200, 5000, 5000] {
        let epoch = gate.begin(now).unwrap();
        gate.finish(epoch, false, now);
        gate.finish(old, false, now);
        // A real attempt during a total outage cannot extend a running interval.
        gate.finish(gate.epoch(), false, now + Duration::from_millis(50));
        now += Duration::from_millis(ms);
        assert!(gate.begin(now - Duration::from_nanos(1)).is_none());
        assert_eq!(gate.until, Some(now));
    }
    let trial = gate.begin(now).unwrap();
    gate.abandon(old);
    assert!(gate.begin(now).is_none());
    gate.abandon(trial);
    let trial = gate.begin(now).unwrap();
    assert!(gate.begin(now).is_none());
    gate.finish(trial, true, now);
    gate.finish(old, false, now);
    assert!(gate.begin(now).is_some());
    assert!(gate.begin(now).is_some());
}

#[test]
fn only_an_entire_outage_opens_the_gate_until_recovery() {
    let failing = AtomicUsize::new(0);
    let mut a = Backoff::default();
    let mut b = Backoff::default();
    a.complete(0, false, &failing);
    a.complete(0, false, &failing);
    assert_eq!(failing.load(Relaxed), 1);
    assert!(a.reserve(&failing, 2).is_none());
    b.complete(0, false, &failing);
    let epoch = a.reserve(&failing, 2).unwrap();
    assert!(b.reserve(&failing, 2).is_some());
    a.complete(epoch, true, &failing);
    assert_eq!(failing.load(Relaxed), 1);
    assert!(b.reserve(&failing, 2).is_none());
    assert!(a.reserve(&failing, 2).is_some());
}
