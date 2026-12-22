//! Per-path connect back-off. Reuse of an open socket bypasses this gate.
use std::{
    sync::Mutex,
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
        } else if self.epoch == epoch {
            self.delay = (self.delay * 2).clamp(Duration::from_millis(100), Duration::from_secs(5));
            self.until = Some(now + self.delay);
        } else {
            return;
        }
        self.trial = false;
        self.epoch += 1;
    }
}

pub(super) async fn acquire(client: &mut spt_driver_s3::Client, gate: &Mutex<Backoff>) -> bool {
    if client.try_reuse() {
        return true;
    }
    let Some(epoch) = gate.lock().unwrap().begin(Instant::now()) else {
        return false;
    };
    // Cancellation only drops this future when the entire step stops.
    let connected = client.connect().await.is_ok();
    gate.lock()
        .unwrap()
        .finish(epoch, connected, Instant::now());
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
        now += Duration::from_millis(ms);
        assert!(gate.begin(now - Duration::from_nanos(1)).is_none());
        assert_eq!(gate.until, Some(now));
    }
    let trial = gate.begin(now).unwrap();
    assert!(gate.begin(now).is_none());
    gate.finish(trial, true, now);
    gate.finish(old, false, now);
    assert!(gate.begin(now).is_some());
    assert!(gate.begin(now).is_some());
}
