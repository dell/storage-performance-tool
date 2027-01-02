//! One account shared by all NICs until the last mapping has been unmapped.
use spt_nic::pool::{Budget, Group, mapping_bytes};
use std::{
    ptr::NonNull,
    sync::{
        Arc, Mutex, Weak,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};
use tokio::sync::Notify;

type Result<T> = std::result::Result<T, &'static str>;

#[derive(Clone, Copy, Debug)]
pub enum Pages {
    Transparent,
    Huge2MiB,
    Huge1GiB,
}

impl Pages {
    pub fn size(self) -> u64 {
        match self {
            Self::Transparent => rustix::param::page_size() as u64,
            Self::Huge2MiB => 2 << 20,
            Self::Huge1GiB => 1 << 30,
        }
    }
}

struct Counter {
    limit: u64,
    used: AtomicU64,
}

impl Counter {
    fn new(limit: u64) -> Self {
        Self {
            limit,
            used: AtomicU64::new(0),
        }
    }
    fn charge(&self, bytes: u64) -> Result<()> {
        self.used
            .try_update(Acquire, Acquire, |used| {
                used.checked_add(bytes).filter(|n| *n <= self.limit)
            })
            .map(|_| ())
            .map_err(|_| "RDMA mapped-byte ceiling exceeded")
    }
    fn refund(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Release);
    }
    fn free(&self) -> u64 {
        self.limit - self.used.load(Acquire)
    }
}

struct Account {
    total: Counter,
    /// The sum of its pools, which is complete once it has a plan.
    pools: AtomicU64,
    planned: AtomicBool,
    budget: Budget,
    memlock: u64,
    pages: Pages,
    group: Group,
    // Signalled when a mapping ends, whichever pool it belonged to.
    refunded: Arc<Notify>,
}

impl Account {
    /// What it may still map in all its time.
    fn promised(&self) -> u64 {
        let limit = self.total.limit;
        match self.planned.load(Acquire) {
            true => self.pools.load(Relaxed).min(limit),
            false => limit,
        }
    }
}

/// What is left for each driver of a group after the promises to other steps.
fn beside(
    taken: u64,
    mut budget: Budget,
    memlock: Option<u64>,
    group: &Group,
) -> Result<(Budget, u64)> {
    let free = (budget.bytes - budget.reserve_bytes).saturating_sub(taken);
    budget.budget_bytes = group.part(budget.budget_bytes.min(free));
    let memlock = memlock.map_or(u64::MAX, |n| group.part(n.saturating_sub(taken)));
    if taken > 0 && budget.budget_bytes.min(memlock) == 0 {
        return Err("other steps have all memory for RDMA buffers");
    }
    Ok((budget, memlock))
}

/// Address space kept for unconfirmed tokens by every step of this process.
static RESERVED: AtomicU64 = AtomicU64::new(0);

pub struct Engine(Arc<Account>);
static ACTIVE: Mutex<Vec<Weak<Account>>> = Mutex::new(Vec::new());

impl Engine {
    /// Recheck capacity in the final worker scope. Steps that run at the same
    /// time each have a budget, and the later one gets no memory that others
    /// were promised.
    pub fn open(requested: Option<u64>, pages: Pages) -> Result<Self> {
        Self::open_in(&Group::new(1), requested, pages)
    }

    /// The same for one driver of a group. Each gets a part of its own, so
    /// that none waits for memory that an idle one keeps.
    pub fn open_in(group: &Group, requested: Option<u64>, pages: Pages) -> Result<Self> {
        super::healthy()?;
        let mut active = ACTIVE
            .lock()
            .map_err(|_| "RDMA process budget unavailable")?;
        active.retain(|account| account.strong_count() > 0);
        let others = active.iter().filter_map(Weak::upgrade);
        let others = others.filter(|other| !other.group.is(group));
        let taken = others.map(|other| other.promised()).sum::<u64>();
        let budget = spt_nic::linux::capacity()?.budget(requested)?;
        let memlock = rustix::process::getrlimit(rustix::process::Resource::Memlock).current;
        let (budget, memlock) = beside(taken, budget, memlock, group)?;
        let engine = Self::new_in(group, budget, memlock, pages);
        active.push(Arc::downgrade(&engine.0));
        Ok(engine)
    }

    #[cfg(test)]
    pub(crate) fn new(budget: Budget, memlock: u64, pages: Pages) -> Self {
        Self::new_in(&Group::new(1), budget, memlock, pages)
    }

    fn new_in(group: &Group, budget: Budget, memlock: u64, pages: Pages) -> Self {
        Self(Arc::new(Account {
            total: Counter::new(memlock.min(budget.budget_bytes)),
            pools: AtomicU64::new(0),
            planned: AtomicBool::new(false),
            budget,
            memlock,
            pages,
            group: group.clone(),
            refunded: Arc::default(),
        }))
    }
    pub fn budget(&self) -> Budget {
        self.0.budget
    }
    pub(crate) fn check(&self) -> Result<()> {
        super::healthy()
    }
    pub fn mapped(&self) -> u64 {
        self.0.total.used.load(Relaxed)
    }
    pub fn pages(&self) -> Pages {
        self.0.pages
    }
    pub fn memlock(&self) -> u64 {
        self.0.memlock
    }
    /// All pools are there.
    pub(crate) fn settle(&self) {
        self.0.planned.store(true, Release);
    }
    pub(crate) fn pool(&self, bytes: u64) -> Pool {
        self.0.pools.fetch_add(bytes, Relaxed);
        Pool {
            account: self.0.clone(),
            local: Arc::new(Counter::new(bytes)),
            freed: Arc::default(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Pool {
    account: Arc<Account>,
    local: Arc<Counter>,
    // Signalled when a buffer becomes idle.
    freed: Arc<Notify>,
}

struct Charge {
    pool: Pool,
    bytes: u64,
}

impl Charge {
    fn quarantine(self) {
        super::quarantine();
        std::mem::forget(self);
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        // Whoever sees room in a pool has to find it in the account too. The
        // limits of the pools add up to no more than the one of the account.
        let account = &self.pool.account;
        account.total.refund(self.bytes);
        self.pool.local.refund(self.bytes);
        // Another pool may have found only the shared account full.
        account.refunded.notify_waiters();
    }
}

impl Pool {
    pub(crate) fn check(&self) -> Result<()> {
        super::healthy()
    }
    pub(crate) fn deficit(&self, bytes: u64) -> Result<u64> {
        let charge = mapping_bytes(bytes, self.account.pages.size())?;
        let local = self.local.free();
        Ok(charge.saturating_sub(local.min(self.account.total.free())))
    }
    #[cfg(test)]
    pub(crate) fn limit(&self) -> u64 {
        self.local.limit
    }
    /// Whether an empty pool could hold this buffer.
    pub(crate) fn fits(&self, bytes: u64) -> Result<bool> {
        let charge = mapping_bytes(bytes, self.account.pages.size())?;
        Ok(charge <= self.local.limit.min(self.account.total.limit))
    }
    pub(crate) fn freed(&self) -> Arc<Notify> {
        self.freed.clone()
    }
    pub(crate) fn refunded(&self) -> Arc<Notify> {
        self.account.refunded.clone()
    }
    pub(crate) fn wake(&self) {
        self.freed.notify_waiters();
    }
    pub(crate) fn owns(&self, mapping: &Mapping) -> bool {
        Arc::ptr_eq(&self.local, &mapping.charge.as_ref().unwrap().pool.local)
    }
    pub(crate) fn map(&self, size: u64) -> Result<Mapping> {
        self.check()?;
        let pages = self.account.pages;
        let bytes = mapping_bytes(size, pages.size())?;
        if bytes > isize::MAX as u64 {
            return Err("invalid RDMA mapping size");
        }
        self.local.charge(bytes)?;
        if let Err(error) = self.account.total.charge(bytes) {
            self.local.refund(bytes);
            return Err(error);
        }
        let charge = Charge {
            pool: self.clone(),
            bytes,
        };
        let flags = libc::MAP_ANONYMOUS
            | libc::MAP_PRIVATE
            | match pages {
                Pages::Transparent => 0,
                Pages::Huge2MiB => libc::MAP_HUGETLB | libc::MAP_HUGE_2MB,
                Pages::Huge1GiB => libc::MAP_HUGETLB | libc::MAP_HUGE_1GB,
            };
        // SAFETY: anonymous private allocation, no fixed address, nonzero
        // length rounded to the requested mapping granularity.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                bytes as usize,
                libc::PROT_READ | libc::PROT_WRITE,
                flags,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            if RESERVED.load(Relaxed) > 0 {
                return Err(
                    "RDMA mapping failed, check available memory and provisioned huge pages. Addresses of unconfirmed requests also stay reserved until this process ends",
                );
            }
            return Err("RDMA mapping failed, check available memory and provisioned huge pages");
        }
        let Some(address) = NonNull::new(raw) else {
            // SAFETY: mmap returned a mapping at address zero.
            if unsafe { libc::munmap(raw, bytes as usize) } != 0 {
                charge.quarantine();
                return Err(super::QUARANTINED);
            }
            return Err("RDMA mapping returned a null address");
        };
        if matches!(pages, Pages::Transparent) {
            // SAFETY: this mapping is still privately owned. The kernel
            // may decline the hint. Explicit huge pages never fall back.
            unsafe {
                libc::madvise(raw, bytes as usize, libc::MADV_HUGEPAGE);
            }
        }
        Ok(Mapping {
            address,
            charge: Some(charge),
            exposed: false,
        })
    }
}

pub(crate) struct Mapping {
    pub(crate) address: NonNull<libc::c_void>,
    charge: Option<Charge>,
    // A peer may still hold a token for these addresses.
    pub(crate) exposed: bool,
}

impl Mapping {
    pub(crate) fn charged(&self) -> u64 {
        self.charge.as_ref().unwrap().bytes
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        let charge = self.charge.take().unwrap();
        let (address, length) = (self.address.as_ptr(), charge.bytes as usize);
        // A provider may issue the same key again. Keep the addresses of an
        // unconfirmed token reserved until the process exits, so that no
        // later registration can cover them. This returns the memory.
        // SAFETY: the registration owner drops this only after deregister.
        // No user has a live borrow. The length is the original mapped size,
        // so a fixed mapping replaces nothing else.
        let released = unsafe {
            if self.exposed {
                libc::mmap(
                    address,
                    length,
                    libc::PROT_NONE,
                    libc::MAP_ANONYMOUS | libc::MAP_PRIVATE | libc::MAP_NORESERVE | libc::MAP_FIXED,
                    -1,
                    0,
                ) == address
            } else {
                libc::munmap(address, length) == 0
            }
        };
        if !released {
            // Never refund pages that may still be mapped.
            charge.quarantine();
        } else if self.exposed {
            RESERVED.fetch_add(charge.bytes, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spt_nic::pool::Capacity;
    const MIB: u64 = 1 << 20;

    #[test]
    fn a_later_step_gets_what_others_were_not_promised() {
        let host = Capacity {
            mem_total_bytes: 64 * MIB,
            cgroup_limit_bytes: None,
        };
        let one = Group::new(1);
        // 32 MiB stay free for everything else.
        for (taken, requested, memlock, group, expected) in [
            (0, None, None, &one, Some((32, u64::MAX / MIB))),
            (0, Some(8), Some(0), &one, Some((8, 0))),
            (12, None, Some(40), &one, Some((20, 28))),
            (12, None, Some(40), &Group::new(4), Some((5, 7))),
            (28, Some(8), None, &one, Some((4, u64::MAX / MIB))),
            (20, Some(8), None, &one, Some((8, u64::MAX / MIB))),
            (32, None, None, &one, None),
            (12, None, Some(12), &one, None),
        ] {
            let budget = host.budget(requested.map(|n| n * MIB)).unwrap();
            let left = beside(taken * MIB, budget, memlock.map(|n| n * MIB), group);
            let left = left.map(|(budget, memlock)| (budget.budget_bytes / MIB, memlock / MIB));
            assert_eq!(left.ok(), expected, "{taken} {requested:?} {memlock:?}");
        }
    }

    #[test]
    fn a_step_is_promised_its_pools() {
        let host = Capacity {
            mem_total_bytes: 64 * MIB,
            cgroup_limit_bytes: None,
        };
        let engine = Engine::new(host.budget(None).unwrap(), u64::MAX, Pages::Transparent);
        let _pools = [engine.pool(3 * MIB), engine.pool(MIB)];
        // There may be more to come.
        assert_eq!(engine.0.promised(), 32 * MIB);
        engine.settle();
        assert_eq!(engine.0.promised(), 4 * MIB);
    }
}
