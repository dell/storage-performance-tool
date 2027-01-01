//! Spaces the requests of a load whose lanes wait for their turn themselves.
use spt_engine::Limits;
use std::{
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tokio::time::sleep_until;

pub(crate) struct Pace {
    rate: f64,
    since: OnceLock<Instant>,
    turns: AtomicU64,
}

impl Pace {
    /// This takes over the rate limit.
    pub fn take(limits: &mut Limits) -> Self {
        Self::new(std::mem::take(&mut limits.rate))
    }

    pub fn new(rate: f64) -> Self {
        Self {
            rate,
            since: OnceLock::new(),
            turns: AtomicU64::new(0),
        }
    }

    pub fn is_limited(&self) -> bool {
        self.rate > 0.
    }

    pub async fn turn(&self) {
        if self.is_limited() {
            let since = *self.since.get_or_init(Instant::now);
            let turn = self.turns.fetch_add(1, Relaxed) as f64;
            // A wait that is longer than any step does not have to be exact.
            let wait = Duration::from_secs_f64((turn / self.rate).min(1e9));
            sleep_until((since + wait).into()).await;
        }
    }
}
