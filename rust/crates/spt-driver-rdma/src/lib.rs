//! Optional native Linux RDMA runtime and worker-local registration pools.
#![cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod abi;
mod admission;
pub use admission::{Admission, Admitted, Refusal};
mod memory;
mod pool;
pub use pool::{NicPool, PoolCounts};

pub use abi::{Completed, Domain, Runtime, Target, Transfer};
pub use memory::{Engine, Pages};
use memory::{Mapping, Pool};
use spt_nic::pool::{Request, State, StepDemand, mapping_bytes, registration_size};
use std::{ffi::c_void, ptr::NonNull, sync::Arc};

pub const QUARANTINED: &str = "RDMA cleanup failed, restart worker";

// A leaked provider dependency or mapping survives all engine handles.
// Never reload the runtime or admit another step in a compromised worker.
static FAILED_CLEANUP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
// The retained memory never comes back, so its waiters need this signal.
static CLEANUP_FAILED: tokio::sync::Notify = tokio::sync::Notify::const_new();

fn quarantine() {
    FAILED_CLEANUP.store(true, std::sync::atomic::Ordering::Release);
    CLEANUP_FAILED.notify_waiters();
}

/// Whether a failed cleanup has ended this process's use of RDMA.
pub fn quarantined() -> bool {
    healthy().is_err()
}

fn healthy() -> Result<()> {
    if FAILED_CLEANUP.load(std::sync::atomic::Ordering::Acquire) {
        Err(QUARANTINED)
    } else {
        Ok(())
    }
}

type Result<T> = std::result::Result<T, &'static str>;

// Private so safe clients cannot manufacture a foreign registration.
trait Registrar: Send + Sync {
    fn register(&self, mapping: &Mapping, size: usize) -> Result<NonNull<c_void>>;
    /// The registration belongs to this domain. All users must have stopped.
    unsafe fn deregister(&self, mr: NonNull<c_void>) -> bool;
}

struct Region {
    owner: Arc<dyn Registrar>,
    mapping: Mapping,
    mr: NonNull<c_void>,
    length: usize,
}

// SAFETY: the region is the only owner of its registration and mapping, and
// neither is tied to a thread. All access needs exclusive ownership.
unsafe impl Send for Region {}

/// Exclusive registration. The provider, domain and mapped storage stay
/// live even if the original pool and runtime handles have been dropped.
pub struct RdmaLease(Option<Region>);

impl RdmaLease {
    fn register(pool: &Pool, owner: Arc<dyn Registrar>, size: u64) -> Result<Self> {
        let mapping = pool.map(size)?;
        let length = size as usize;
        let mr = match owner.register(&mapping, length) {
            Ok(mr) => mr,
            Err(error) => {
                drop((mapping, owner));
                healthy()?;
                return Err(error);
            }
        };
        Ok(Self(Some(Region {
            owner,
            mapping,
            mr,
            length,
        })))
    }

    pub fn capacity(&self) -> usize {
        self.0.as_ref().unwrap().length
    }

    fn charged(&self) -> u64 {
        self.0.as_ref().unwrap().mapping.charged()
    }

    /// Record whether a peer may hold a token for this memory.
    fn expose(&mut self, exposed: bool) {
        self.0.as_mut().unwrap().mapping.exposed = exposed;
    }

    fn belongs(&self, owner: &Arc<dyn Registrar>, pool: &Pool) -> bool {
        let region = self.0.as_ref().unwrap();
        Arc::ptr_eq(&region.owner, owner) && pool.owns(&region.mapping)
    }

    /// The registered memory. A lease exists only while no peer has access.
    pub fn contents(&self) -> &[u8] {
        let region = self.0.as_ref().unwrap();
        // SAFETY: the kernel zeroed this private mapping, which lives as long
        // as the lease. An active transfer owns its lease and never shares it.
        unsafe { std::slice::from_raw_parts(region.mapping.address.as_ptr().cast(), region.length) }
    }

    fn contents_mut(&mut self) -> &mut [u8] {
        let region = self.0.as_mut().unwrap();
        // SAFETY: as above, and the lease is borrowed exclusively.
        unsafe {
            std::slice::from_raw_parts_mut(region.mapping.address.as_ptr().cast(), region.length)
        }
    }

    /// Fill the registered memory before publishing a token.
    pub fn fill(&mut self, bytes: &[u8]) -> Result<()> {
        self.contents_mut()
            .get_mut(..bytes.len())
            .ok_or("RDMA payload exceeds registered buffer")?
            .copy_from_slice(bytes);
        Ok(())
    }

    /// Fill the first `bytes` with a random sequence (SplitMix64). Objects
    /// often resemble each other, so whatever a peer leaves out of its
    /// transfer must not keep the content of an earlier one, or a predictable
    /// change of it. A peer may leave out the same part of every page, so
    /// equal places in two pages must not be related either.
    fn invalidate(&mut self, bytes: usize) {
        use std::hash::{BuildHasher, RandomState};
        let mut state = RandomState::new().hash_one(0);
        let mut next = || {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let z = (state ^ (state >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)).to_ne_bytes()
        };
        let (words, rest) = self.contents_mut()[..bytes].as_chunks_mut();
        for part in words {
            *part = next();
        }
        rest.copy_from_slice(&next()[..rest.len()]);
    }

    pub fn close(mut self) -> Result<()> {
        self.release()
    }

    fn release(&mut self) -> Result<()> {
        let Some(region) = self.0.take() else {
            return Ok(());
        };
        // SAFETY: take removes the unique handle before the call. The
        // owner, mapping and budget are still live, including on error.
        if !unsafe { region.owner.deregister(region.mr) } {
            // Never unmap or refund an MR the kernel may still use.
            // Quarantine it until worker exit, retaining its context too.
            quarantine();
            std::mem::forget(region);
            return Err(QUARANTINED);
        }
        drop(region);
        healthy()
    }
}
impl Drop for RdmaLease {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

/// What to do about a short budget, and whether to register up front.
#[derive(Clone, Copy)]
pub struct Policy {
    pub warn: bool,
    pub prewarm: bool,
}

pub struct Prepared {
    pub drivers: Vec<Vec<NicPool>>,
    pub shortfall: bool,
}

/// What one driver may map on each NIC.
#[derive(Clone, Copy, Default)]
struct Share {
    /// Towards its known demand. A NIC with fewer permits needs less.
    known: u64,
    /// For demand that was unknown when the step was planned.
    extra: u64,
}

impl Share {
    fn on(self, need: u64) -> u64 {
        self.known.min(need) + self.extra
    }
}

/// Allocate per-NIC limits. Every driver in a step uses the same NIC Set.
/// Divide usable mappings, so rounding never strands a fraction of a
/// registration in every pool. Break equal-need ties in driver order.
///
/// The limits of all pools must fit the process ceiling together. Otherwise
/// one NIC could wait forever for memory that another NIC holds idle.
/// `lockable` is the locked memory that these pools may use.
fn shares(
    step: &StepDemand,
    available: u64,
    lockable: u64,
    nics: usize,
    page: u64,
) -> Result<Vec<Share>> {
    let mut free = available / nics as u64;
    let mut shares = vec![Share::default(); step.drivers.len()];
    let mut known = Vec::new();
    let mut unknown = Vec::new();
    for (i, driver) in step.drivers.iter().enumerate() {
        let need = driver
            .nics
            .iter()
            .map(|nic| nic.need_bytes)
            .max()
            .unwrap_or(0);
        if need != 0 {
            // A driver spanning several classes can still take a smaller
            // object when the largest class no longer fits.
            let smallest = driver
                .operations
                .iter()
                .filter_map(|op| op.smallest_bytes)
                .min()
                .ok_or("missing RDMA registration size")?;
            let unit = mapping_bytes(registration_size(smallest)?, page)?;
            known.push((need, i, unit));
        }
        if driver
            .operations
            .iter()
            .any(|op| op.demand == State::Unknown)
        {
            unknown.push(i);
        }
    }
    known.sort_unstable();
    for (position, &(need, i, unit)) in known.iter().enumerate() {
        let remaining = (known.len() - position) as u64;
        shares[i].known = need.min((free / unit).div_ceil(remaining) * unit);
        free -= shares[i].known;
    }
    // A later driver may need a larger unit than the balance. Give
    // smaller mappings another chance before reserving unknown demand.
    for (need, i, unit) in known {
        let extra = (need - shares[i].known).min(free / unit * unit);
        shares[i].known += extra;
        free -= extra;
    }
    // A NIC with fewer permits leaves part of its share. Known demand uses
    // less than planned when the budget is short.
    let assigned: u64 = step
        .drivers
        .iter()
        .zip(&shares)
        .flat_map(|(driver, share)| driver.nics.iter().map(|nic| share.on(nic.need_bytes)))
        .sum();
    free = available.min(lockable).saturating_sub(assigned) / nics as u64;
    let minimum = mapping_bytes(registration_size(0)?, page)?;
    // A driver without any memory comes before one that only wants more.
    unknown.sort_by_key(|&i| shares[i].known);
    for (position, &i) in unknown.iter().enumerate() {
        let remaining = (unknown.len() - position) as u64;
        let extra = (free / minimum).div_ceil(remaining) * minimum;
        shares[i].extra = extra;
        free -= extra;
    }
    Ok(shares)
}

impl Engine {
    /// Recompute one step in its actual process and page geometry.
    /// Each driver gets one domain per NIC in plan order.
    pub fn prepare(
        &self,
        request: &Request,
        index: usize,
        names: &[String],
        domains: &[Arc<Domain>],
        policy: Policy,
        stop: impl Fn() -> bool,
    ) -> Result<Prepared> {
        let domains = domains
            .iter()
            .map(|d| d.clone() as Arc<dyn Registrar>)
            .collect::<Vec<_>>();
        self.prepare_with(request, index, names, &domains, policy, stop)
    }

    fn prepare_with(
        &self,
        request: &Request,
        index: usize,
        names: &[String],
        domains: &[Arc<dyn Registrar>],
        policy: Policy,
        stop: impl Fn() -> bool,
    ) -> Result<Prepared> {
        self.check()?;
        if names.is_empty() || names.len() != domains.len() {
            return Err("RDMA domains do not match NIC plan");
        }
        let report = request.estimate(names, self.pages().size())?;
        let step = report.steps.get(index).ok_or("missing RDMA step")?;
        let needed = step
            .drivers
            .iter()
            .flat_map(|driver| &driver.nics)
            .map(|n| n.need_bytes)
            .sum::<u64>();
        let live = self.mapped();
        let lockable = self.memlock().saturating_sub(live);
        if lockable < needed {
            return Err("insufficient RLIMIT_MEMLOCK for RDMA buffers");
        }
        let available = self.budget().budget_bytes.saturating_sub(live);
        let shortfall = step.pools_need_bytes > available;
        if shortfall && !policy.warn {
            return Err("RDMA pool shortfall");
        }
        let limits = shares(step, available, lockable, names.len(), self.pages().size())?;
        // Without any share, every buffer of a later size would be refused.
        let starved = |(driver, share): (&spt_nic::pool::DriverDemand, &Share)| {
            share.known + share.extra == 0
                && driver
                    .operations
                    .iter()
                    .any(|op| op.demand == State::Unknown)
        };
        if !policy.warn && step.drivers.iter().zip(&limits).any(starved) {
            return Err("no memory left for RDMA buffers of unknown size");
        }
        let mut prepared = Prepared {
            drivers: Vec::with_capacity(step.drivers.len()),
            shortfall,
        };
        let warmed = self.warm(step, domains, policy.prewarm, limits, stop, &mut prepared);
        // An error may have dropped partially prepared pools. A failed
        // deregistration during rollback takes precedence over that error.
        if let Err(error) = warmed {
            drop(prepared);
            self.check()?;
            return Err(error);
        }
        self.check()?;
        self.settle();
        Ok(prepared)
    }

    fn warm(
        &self,
        step: &StepDemand,
        domains: &[Arc<dyn Registrar>],
        prewarm: bool,
        limits: Vec<Share>,
        stop: impl Fn() -> bool,
        prepared: &mut Prepared,
    ) -> Result<()> {
        for (driver, share) in step.drivers.iter().zip(limits) {
            prepared.drivers.push(Vec::with_capacity(domains.len()));
            for (nic, owner) in driver.nics.iter().zip(domains) {
                if stop() {
                    return Err("RDMA preparation cancelled");
                }
                let pools = prepared.drivers.last_mut().unwrap();
                let limit = share.on(nic.need_bytes);
                pools.push(NicPool::new(
                    nic.nic.clone(),
                    owner.clone(),
                    self.pool(limit),
                ));
                if prewarm && driver.prewarm && nic.count != 0 && nic.need_bytes != 0 {
                    let count = nic.count.min(limit / (nic.need_bytes / nic.count));
                    let pool = pools.last_mut().unwrap();
                    pool.prewarm(count, nic.size_class_bytes, &stop)?;
                }
            }
        }
        if stop() {
            return Err("RDMA preparation cancelled");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
