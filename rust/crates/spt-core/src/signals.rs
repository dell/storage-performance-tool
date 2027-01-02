use std::sync::atomic::{
    AtomicU8,
    Ordering::{Acquire, Release},
};

/// What the scenario and a step that it does not wait for tell each other.
/// The end of the whole run is no signal but its cancellation.
#[derive(Debug, Default)]
pub struct Signals(AtomicU8);

/// Why a step ends before its own limits, with the results that it has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Leave {
    /// The scenario has stopped it, or has waited for it long enough.
    Stopped = 2,
    /// The scenario is over.
    Forgotten = 4,
}

const BEGUN: u8 = 1;

impl Signals {
    /// The step sends its first requests now.
    pub fn begin(&self) {
        self.0.fetch_or(BEGUN, Release);
    }

    pub fn has_begun(&self) -> bool {
        self.0.load(Acquire) & BEGUN != 0
    }

    /// Have the step end like at its own time limit.
    pub fn end(&self, why: Leave) {
        self.0.fetch_or(why as u8, Release);
    }

    /// The first reason wins if there are two.
    pub fn leave(&self) -> Option<Leave> {
        let all = self.0.load(Acquire);
        [Leave::Stopped, Leave::Forgotten]
            .into_iter()
            .find(|why| all & *why as u8 != 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_can_begin_after_its_end_was_told() {
        let signals = Signals::default();
        assert!(!signals.has_begun() && signals.leave().is_none());
        signals.end(Leave::Forgotten);
        assert!(!signals.has_begun());
        signals.begin();
        assert!(signals.has_begun());
        assert_eq!(signals.leave(), Some(Leave::Forgotten));
        signals.end(Leave::Stopped);
        assert_eq!(signals.leave(), Some(Leave::Stopped));
    }
}
