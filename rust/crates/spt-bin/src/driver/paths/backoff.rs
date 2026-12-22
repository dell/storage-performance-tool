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
    waiting: Option<tokio::sync::watch::Sender<()>>,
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
        if let Some(signal) = self.waiting.take() {
            signal.send_replace(());
        }
    }
}

pub(super) enum Wait {
    Deadline(Instant),
    Trial(tokio::sync::watch::Receiver<()>),
}

impl Wait {
    pub(super) async fn ready(self) {
        match self {
            Self::Deadline(at) => tokio::time::sleep_until(at.into()).await,
            Self::Trial(mut signal) => {
                let _ = signal.changed().await;
            }
        }
    }
}

impl Backoff {
    pub(super) fn reserve(&mut self) -> Result<u64, Wait> {
        if let Some(epoch) = self.begin(Instant::now()) {
            return Ok(epoch);
        }
        if self.trial {
            // Subscribe while the gate is held, so even an immediate
            // completion of the trial cannot strand a waiting lane.
            let signal = self
                .waiting
                .get_or_insert_with(|| tokio::sync::watch::channel(()).0);
            Err(Wait::Trial(signal.subscribe()))
        } else {
            Err(Wait::Deadline(self.until.expect("active back-off")))
        }
    }
}

pub(super) async fn connect(
    client: &mut spt_driver_s3::Client,
    gate: &Mutex<Backoff>,
    epoch: u64,
) -> bool {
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
