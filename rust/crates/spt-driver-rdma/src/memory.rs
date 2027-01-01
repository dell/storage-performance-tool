//! One account shared by all NICs until the last mapping has been unmapped.
use spt_nic::pool::{Budget, Group, mapping_bytes};
use std::{
    ptr::NonNull,
    sync::{
        Arc, Mutex, Weak,
        atomic::{
            AtomicU64,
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
    budget: Budget,
    memlock: u64,
    pages: Pages,
    group: Group,
    // Signalled when a mapping ends, whichever pool it belonged to.
    refunded: Arc<Notify>,
}

/// Address space kept for unconfirmed tokens by every step of this process.
static RESERVED: AtomicU64 = AtomicU64::new(0);

pub struct Engine(Arc<Account>);
static ACTIVE: Mutex<Vec<Weak<Account>>> = Mutex::new(Vec::new());

impl Engine {
    /// Recheck capacity in the final worker scope. A second independent
    /// process budget must never coexist with a live pool or mapping.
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
        let mut others = active.iter().filter_map(Weak::upgrade);
        if !others.all(|other| other.group.is(group)) {
            return Err("RDMA process budget already active");
        }
        let mut budget = spt_nic::linux::capacity()?.budget(requested)?;
        budget.budget_bytes = group.part(budget.budget_bytes);
        let memlock = rustix::process::getrlimit(rustix::process::Resource::Memlock)
            .current
            .map_or(u64::MAX, |bytes| group.part(bytes));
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
    pub(crate) fn pool(&self, bytes: u64) -> Pool {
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
