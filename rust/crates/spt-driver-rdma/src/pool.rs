//! One NIC's registered buffers for one driver of a step.
use crate::{QUARANTINED, RdmaLease, Registrar, Result, healthy, memory::Pool};
use spt_nic::pool::registration_size;
use std::sync::Arc;

/// The NIC Pool columns of the step's path evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolCounts {
    /// Buffers registered, including Pool Pre-warm.
    pub created: u64,
    /// Requests served by an idle buffer.
    pub hits: u64,
    /// Requests that had to wait for another transfer to end.
    pub exhausted: u64,
    pub prewarmed: u64,
    /// Idle buffers given up to make room for a larger one.
    pub evicted: u64,
}

pub struct NicPool {
    pub nic: String,
    owner: Arc<dyn Registrar>,
    pub(crate) pool: Pool,
    idle: Vec<RdmaLease>,
    pub(crate) counts: PoolCounts,
}

impl NicPool {
    pub(crate) fn new(nic: String, owner: Arc<dyn Registrar>, pool: Pool) -> Self {
        Self {
            nic,
            owner,
            pool,
            idle: Vec::new(),
            counts: PoolCounts::default(),
        }
    }

    pub(crate) fn prewarm(
        &mut self,
        count: u64,
        class: u64,
        stop: &impl Fn() -> bool,
    ) -> Result<()> {
        for _ in 0..count {
            if stop() {
                return Err("RDMA preparation cancelled");
            }
            let lease = self.register(class)?;
            self.idle.push(lease);
            self.counts.prewarmed += 1;
        }
        Ok(())
    }

    fn register(&mut self, class: u64) -> Result<RdmaLease> {
        let lease = RdmaLease::register(&self.pool, self.owner.clone(), class)?;
        self.counts.created += 1;
        Ok(lease)
    }

    /// The registration for this payload, if an empty pool could hold it.
    pub(crate) fn class(&self, bytes: u64) -> Result<u64> {
        self.pool.check()?;
        let class = registration_size(bytes)?;
        if !self.pool.fits(class)? {
            return Err("RDMA mapped-byte ceiling exceeded");
        }
        Ok(class)
    }

    /// `None` means that the buffer fits this pool, but not until a live
    /// transfer returns or retires its own. An error is final.
    pub fn take(&mut self, bytes: u64) -> Result<Option<RdmaLease>> {
        let class = self.class(bytes)?;
        // Leave a larger buffer for the request that needs it.
        let size = |lease: &RdmaLease| lease.capacity() as u64;
        let exact = self.idle.iter().position(|lease| size(lease) == class);
        let fitting = exact.or_else(|| {
            let larger = self.idle.iter().enumerate();
            let larger = larger.filter(|(_, lease)| size(lease) > class);
            larger.min_by_key(|(_, lease)| size(lease)).map(|(i, _)| i)
        });
        if let Some(i) = fitting {
            self.counts.hits += 1;
            return Ok(Some(self.idle.swap_remove(i)));
        }
        // Plan eviction using actual page charges. If even all idle regions
        // cannot cover the deficit, keep them registered for smaller calls.
        let mut deficit = self.pool.deficit(class)?;
        let mut keep = self.idle.len();
        while deficit > 0 {
            let Some(next) = keep.checked_sub(1) else {
                return Ok(None);
            };
            keep = next;
            deficit = deficit.saturating_sub(self.idle[keep].charged());
        }
        while self.idle.len() > keep {
            self.idle.pop().unwrap().close()?;
            self.counts.evicted += 1;
        }
        self.register(class).map(Some)
    }

    pub fn recycle(&mut self, lease: RdmaLease) -> Result<()> {
        healthy()?;
        if !lease.belongs(&self.owner, &self.pool) {
            lease.close()?;
            return Err("foreign RDMA lease");
        }
        self.idle.push(lease);
        self.pool.wake();
        Ok(())
    }

    pub fn counts(&self) -> PoolCounts {
        self.counts
    }

    pub fn close(self) -> Result<()> {
        // The pool may hold the final domain reference. All drop failures
        // quarantine the worker, including failed deregistration of idle MRs.
        drop(self);
        healthy().map_err(|_| QUARANTINED)
    }
}
