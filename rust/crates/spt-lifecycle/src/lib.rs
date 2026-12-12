//! Zero-allocation per-shard slab Operation Custody tracker (ADR 0002 & ADR 0004).
//!
//! Enforces exact terminal-only reconciliation:
//!   `selected == accepted + failed + unattempted + unresolved`
//!   `attempted == accepted + failed + unresolved`
//!   `active_in_custody == 0` at terminal stop.

use spt_core::{AccountedState, CustodyStage};

/// Compact handle identifying one operation circulation in a shard's slab.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpHandle {
    pub slot: u32,
    pub generation: u32,
}

#[derive(Debug, Clone, Copy)]
struct OpSlot {
    stage: CustodyStage,
    generation: u32,
    next_free: u32,
}

/// Terminal reconciliation snapshot for one shard (or summed across all shards).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CustodyTotals {
    pub selected: u64,
    pub accepted: u64,
    pub failed: u64,
    pub unattempted: u64,
    pub unresolved: u64,
    pub in_custody: u64,
}

impl CustodyTotals {
    pub fn add_assign(&mut self, other: Self) {
        self.selected += other.selected;
        self.accepted += other.accepted;
        self.failed += other.failed;
        self.unattempted += other.unattempted;
        self.unresolved += other.unresolved;
        self.in_custody += other.in_custody;
    }

    /// Verifies ADR 0004 lossless terminal accounting with zero unresolved operations.
    pub fn is_terminally_reconciled(&self) -> bool {
        self.in_custody == 0
            && self.unresolved == 0
            && self.selected == self.accepted + self.failed + self.unattempted
    }

    /// Verifies lossless accounting equation even when post-drain-bound unresolved ops exist.
    pub fn is_losslessly_accounted(&self) -> bool {
        self.in_custody == 0
            && self.selected == self.accepted + self.failed + self.unattempted + self.unresolved
    }

    pub fn attempted(&self) -> u64 {
        self.accepted + self.failed + self.unresolved
    }
}

const FREE_LIST_END: u32 = u32::MAX;

/// Pre-allocated per-shard Operation Custody slab (single-threaded / lock-free on the hot path).
pub struct ShardCustodySlab {
    slots: Vec<OpSlot>,
    free_head: u32,
    totals: CustodyTotals,
}

impl ShardCustodySlab {
    pub fn with_capacity(capacity: usize) -> Self {
        let cap = capacity.max(1);
        let mut slots = Vec::with_capacity(cap);
        for i in 0..cap {
            let next_free = if i + 1 < cap {
                (i + 1) as u32
            } else {
                FREE_LIST_END
            };
            slots.push(OpSlot {
                stage: CustodyStage::Free,
                generation: 1,
                next_free,
            });
        }
        Self {
            slots,
            free_head: 0,
            totals: CustodyTotals::default(),
        }
    }

    /// Admits a newly generated operation into `Generator` custody.
    #[inline]
    pub fn admit_generated(&mut self) -> Option<OpHandle> {
        let idx = self.free_head;
        if idx == FREE_LIST_END {
            return None;
        }
        let slot = &mut self.slots[idx as usize];
        self.free_head = slot.next_free;
        slot.stage = CustodyStage::Generator;
        slot.next_free = FREE_LIST_END;
        self.totals.selected += 1;
        self.totals.in_custody += 1;
        Some(OpHandle {
            slot: idx,
            generation: slot.generation,
        })
    }

    /// Transfers custody from `Generator` to `DriverQueue`.
    #[inline]
    pub fn mark_driver_queued(&mut self, handle: OpHandle) -> bool {
        let Some(slot) = self.slots.get_mut(handle.slot as usize) else {
            return false;
        };
        if slot.generation != handle.generation || slot.stage != CustodyStage::Generator {
            return false;
        }
        slot.stage = CustodyStage::DriverQueue;
        true
    }

    /// Transfers custody from `Generator` or `DriverQueue` to `DispatchedTransport`.
    #[inline]
    pub fn mark_dispatched(&mut self, handle: OpHandle) -> bool {
        let Some(slot) = self.slots.get_mut(handle.slot as usize) else {
            return false;
        };
        if slot.generation != handle.generation
            || !matches!(
                slot.stage,
                CustodyStage::Generator | CustodyStage::DriverQueue
            )
        {
            return false;
        }
        slot.stage = CustodyStage::DispatchedTransport;
        true
    }

    /// Completes an operation into `Accepted` or `Failed` and returns its slot to the free list.
    #[inline]
    pub fn complete(&mut self, handle: OpHandle, state: AccountedState) -> bool {
        let Some(slot) = self.slots.get_mut(handle.slot as usize) else {
            return false;
        };
        if slot.generation != handle.generation || slot.stage == CustodyStage::Free {
            return false;
        }
        match state {
            AccountedState::Accepted => self.totals.accepted += 1,
            AccountedState::Failed => self.totals.failed += 1,
            AccountedState::Unattempted => self.totals.unattempted += 1,
            AccountedState::Unresolved => self.totals.unresolved += 1,
        }
        self.totals.in_custody -= 1;
        slot.stage = CustodyStage::Free;
        slot.generation = slot.generation.wrapping_add(1).max(1);
        slot.next_free = self.free_head;
        self.free_head = handle.slot;
        true
    }

    /// Recovers all remaining non-dispatched operations as `Unattempted` (pre-drain recovery)
    /// and any remaining dispatched operations as `Unresolved` (post-drain-bound finalization).
    pub fn finalize_stop(&mut self) -> CustodyTotals {
        for idx in 0..self.slots.len() {
            let stage = self.slots[idx].stage;
            match stage {
                CustodyStage::Free | CustodyStage::TerminalRecord => continue,
                CustodyStage::Generator | CustodyStage::DriverQueue => {
                    self.totals.unattempted += 1;
                }
                CustodyStage::DispatchedTransport => {
                    self.totals.unresolved += 1;
                }
            }
            self.totals.in_custody -= 1;
            self.slots[idx].stage = CustodyStage::Free;
            self.slots[idx].generation = self.slots[idx].generation.wrapping_add(1).max(1);
            self.slots[idx].next_free = self.free_head;
            self.free_head = idx as u32;
        }
        self.totals
    }

    #[inline]
    pub fn totals(&self) -> CustodyTotals {
        self.totals
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconciles_all_accounted_states_losslessly() {
        let mut slab = ShardCustodySlab::with_capacity(8);

        let h1 = slab.admit_generated().unwrap();
        assert!(slab.mark_driver_queued(h1));
        assert!(slab.mark_dispatched(h1));
        assert!(slab.complete(h1, AccountedState::Accepted));

        let h2 = slab.admit_generated().unwrap();
        assert!(slab.mark_dispatched(h2));
        assert!(slab.complete(h2, AccountedState::Failed));

        // Leave one queued (becomes Unattempted) and one dispatched (becomes Unresolved).
        let h3 = slab.admit_generated().unwrap();
        assert!(slab.mark_driver_queued(h3));

        let h4 = slab.admit_generated().unwrap();
        assert!(slab.mark_dispatched(h4));

        // Stale handle cannot double-complete.
        assert!(!slab.complete(h1, AccountedState::Accepted));

        let totals = slab.finalize_stop();
        assert!(totals.is_losslessly_accounted());
        assert!(!totals.is_terminally_reconciled()); // h4 was unresolved
        assert_eq!(totals.selected, 4);
        assert_eq!(totals.accepted, 1);
        assert_eq!(totals.failed, 1);
        assert_eq!(totals.unattempted, 1);
        assert_eq!(totals.unresolved, 1);
        assert_eq!(totals.attempted(), 3);
    }
}
