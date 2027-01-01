//! A worker has a clock of its own. Each of its answers tells it, so its
//! controller knows early and well how it goes with the one of this process.
use std::{
    sync::OnceLock,
    time::{Duration, Instant},
};

/// What the clock of this process shows `at` a time. It tells this worker's
/// times to its controller.
pub fn clock(at: Instant) -> Duration {
    static ZERO: OnceLock<Instant> = OnceLock::new();
    at.saturating_duration_since(*ZERO.get_or_init(Instant::now))
}

/// When the clock of a worker was at zero, as an answer of it tells.
#[derive(Clone, Copy, Debug)]
pub(super) struct Zero {
    pub at: Instant,
    /// How long the answer took. It can be half of that earlier or later.
    took: Duration,
    /// When the answer came.
    heard: Instant,
}

impl Zero {
    /// The worker said after it was `asked`, and before this was `heard`, that
    /// its clock showed so many microseconds.
    pub fn of(micros: u64, asked: Instant, heard: Instant) -> Option<Self> {
        let took = heard.saturating_duration_since(asked);
        let at = (asked + took / 2).checked_sub(Duration::from_micros(micros))?;
        Some(Self { at, took, heard })
    }

    /// The better one of this and a `later` one. That is the one of the fastest
    /// answer, unless it is so old that the clocks can differ by more.
    pub fn or(self, later: Self) -> Self {
        /// Two clocks can differ by this part of the time in between.
        const DRIFT: u32 = 10_000;
        let age = later.heard.saturating_duration_since(self.heard);
        if later.took <= self.took + age / DRIFT {
            later
        } else {
            self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_fastest_answer_tells_the_clock_of_a_worker() {
        let ms = Duration::from_millis;
        let start = Instant::now() + Duration::from_secs(60);
        // The worker's clock was at zero 40 ms after `start`, and an answer
        // needs some time from the worker and to it.
        let said = |when: u64, [to, from]: [u64; 2]| {
            let now = start + ms(40 + when);
            Zero::of(when * 1000, now - ms(to), now + ms(from)).unwrap()
        };
        let after = |zero: Zero| zero.at - start;
        assert_eq!(after(said(0, [1, 1])), ms(40));
        // A late answer does not tell when that was, and the next one does.
        let late = said(10, [1, 4001]);
        assert_eq!(after(late), ms(2040));
        let known = late.or(said(4100, [2, 2]));
        assert_eq!(after(known), ms(40));
        // Another late one cannot change it.
        assert_eq!(after(known.or(said(5000, [0, 2000]))), ms(40));
        // After an hour the clocks can differ by more than an answer takes.
        let hour = said(3_600_000, [30, 10]);
        assert_eq!(after(known.or(hour)), ms(30));
        assert_eq!(after(known.or(said(3_600_000, [800, 0]))), ms(40));
    }

    #[test]
    fn the_clock_of_this_process_goes_on() {
        // The first call of all sets the clock to zero.
        clock(Instant::now());
        let now = Instant::now();
        let first = clock(now);
        assert_eq!(
            clock(now + Duration::from_secs(3)) - first,
            Duration::from_secs(3)
        );
    }
}
