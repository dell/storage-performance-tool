//! Optional native Linux RDMA runtime and worker-local registration pools.
#![cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod abi;
mod admission;
pub use admission::{Admission, Admitted};
mod memory;

pub use abi::{Completed, Domain, Runtime, Target, Transfer};
pub use memory::{Engine, Pages};
use memory::{Mapping, Pool};
use spt_nic::pool::{Request, State, StepDemand, mapping_bytes, registration_size};
use std::{ffi::c_void, ptr::NonNull, rc::Rc};

const QUARANTINED: &str = "RDMA cleanup failed, restart worker";

// A leaked provider dependency or mapping survives all engine handles.
// Never reload the runtime or admit another step in a compromised worker.
static FAILED_CLEANUP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn quarantine() {
    FAILED_CLEANUP.store(true, std::sync::atomic::Ordering::Release);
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
trait Registrar {
    fn register(&self, mapping: &Mapping, size: usize) -> Result<NonNull<c_void>>;
    /// The registration belongs to this domain. All users must have stopped.
    unsafe fn deregister(&self, mr: NonNull<c_void>) -> bool;
}

struct Region {
    owner: Rc<dyn Registrar>,
    mapping: Mapping,
    mr: NonNull<c_void>,
    length: usize,
}

/// Exclusive registration. The provider, domain and mapped storage stay
/// live even if the original pool and runtime handles have been dropped.
pub struct RdmaLease(Option<Region>);

impl RdmaLease {
    fn register(pool: &Pool, owner: Rc<dyn Registrar>, size: u64) -> Result<Self> {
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

    /// Fill the registered memory before publishing a token. No mapped
    /// address, key or slice escapes this interface.
    pub fn fill(&mut self, bytes: &[u8]) -> Result<()> {
        let region = self.0.as_mut().unwrap();
        if bytes.len() > region.length {
            return Err("RDMA payload exceeds registered buffer");
        }
        // SAFETY: this private owned mapping cannot alias user input and
        // the exclusive lease is not shared with an active transfer.
        unsafe {
            std::ptr::copy_nonoverlapping(
                bytes.as_ptr(),
                region.mapping.address.as_ptr().cast(),
                bytes.len(),
            )
        }
        Ok(())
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

pub struct NicPool {
    pub nic: String,
    owner: Rc<dyn Registrar>,
    pool: Pool,
    idle: Vec<RdmaLease>,
}

impl NicPool {
    pub fn take(&mut self, bytes: u64) -> Result<RdmaLease> {
        self.pool.check()?;
        let bytes = registration_size(bytes)?;
        if let Some(i) = self.idle.iter().position(|r| r.capacity() as u64 >= bytes) {
            return Ok(self.idle.swap_remove(i));
        }
        // Plan eviction using actual page charges. If even all idle regions
        // cannot cover the deficit, keep them registered for smaller calls.
        if !self.idle.is_empty() {
            let mut deficit = self.pool.deficit(bytes)?;
            let mut keep = self.idle.len();
            while deficit > 0 {
                keep = keep
                    .checked_sub(1)
                    .ok_or("RDMA mapped-byte ceiling exceeded")?;
                let region = self.idle[keep].0.as_ref().unwrap();
                deficit = deficit.saturating_sub(region.mapping.charged());
            }
            while self.idle.len() > keep {
                self.idle.pop().unwrap().close()?;
            }
        }
        RdmaLease::register(&self.pool, self.owner.clone(), bytes)
    }
    pub fn recycle(&mut self, lease: RdmaLease) -> Result<()> {
        healthy()?;
        let region = lease.0.as_ref().unwrap();
        if !Rc::ptr_eq(&region.owner, &self.owner) || !self.pool.owns(&region.mapping) {
            lease.close()?;
            return Err("foreign RDMA lease");
        }
        self.idle.push(lease);
        Ok(())
    }
    pub fn close(self) -> Result<()> {
        // The pool may hold the final domain reference. All drop failures
        // quarantine the worker, including failed deregistration of idle MRs.
        drop(self);
        healthy()
    }
}

pub struct Prepared {
    pub drivers: Vec<Vec<NicPool>>,
    pub shortfall: bool,
}

/// Allocate per-NIC limits. Every driver in a step uses the same NIC Set.
/// Divide usable mappings, so rounding never strands a fraction of a
/// registration in every pool. Break equal-need ties in driver order.
fn shares(step: &StepDemand, available: u64, nics: usize, page: u64) -> Result<Vec<u64>> {
    let mut free = available / nics as u64;
    let mut shares = vec![0; step.drivers.len()];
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
        shares[i] = need.min((free / unit).div_ceil(remaining) * unit);
        free -= shares[i];
    }
    // A later driver may need a larger unit than the balance. Give
    // smaller mappings another chance before reserving unknown demand.
    for (need, i, unit) in known {
        let extra = (need - shares[i]).min(free / unit * unit);
        shares[i] += extra;
        free -= extra;
    }
    let minimum = mapping_bytes(registration_size(0)?, page)?;
    for (position, &i) in unknown.iter().enumerate() {
        let remaining = (unknown.len() - position) as u64;
        let extra = (free / minimum).div_ceil(remaining) * minimum;
        shares[i] += extra;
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
        domains: &[Rc<Domain>],
        warn: bool,
        stop: impl Fn() -> bool,
    ) -> Result<Prepared> {
        let domains = domains
            .iter()
            .map(|d| d.clone() as Rc<dyn Registrar>)
            .collect::<Vec<_>>();
        self.prepare_with(request, index, names, &domains, warn, stop)
    }

    fn prepare_with(
        &self,
        request: &Request,
        index: usize,
        names: &[String],
        domains: &[Rc<dyn Registrar>],
        warn: bool,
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
        if needed > self.memlock().saturating_sub(live) {
            return Err("insufficient RLIMIT_MEMLOCK for RDMA buffers");
        }
        let available = self.budget().budget_bytes.saturating_sub(live);
        let shortfall = step.pools_need_bytes > available;
        if shortfall && !warn {
            return Err("RDMA pool shortfall");
        }
        let limits = shares(step, available, names.len(), self.pages().size())?;
        let prepared = self.warm(step, domains, shortfall, limits, stop);
        // An error may have dropped partially prepared pools. A failed
        // deregistration during rollback takes precedence over that error.
        self.check()?;
        prepared
    }

    fn warm(
        &self,
        step: &StepDemand,
        domains: &[Rc<dyn Registrar>],
        shortfall: bool,
        limits: Vec<u64>,
        stop: impl Fn() -> bool,
    ) -> Result<Prepared> {
        let mut drivers = Vec::new();
        for (driver, share) in step.drivers.iter().zip(limits) {
            let mut pools = Vec::new();
            for (nic, owner) in driver.nics.iter().zip(domains) {
                if stop() {
                    return Err("RDMA preparation cancelled");
                }
                let pool = self.pool(share);
                let mut idle = Vec::new();
                if driver.prewarm && nic.count != 0 && nic.need_bytes != 0 {
                    let count = nic.count.min(share / (nic.need_bytes / nic.count));
                    for _ in 0..count {
                        if stop() {
                            return Err("RDMA preparation cancelled");
                        }
                        idle.push(RdmaLease::register(
                            &pool,
                            owner.clone(),
                            nic.size_class_bytes,
                        )?);
                    }
                }
                pools.push(NicPool {
                    nic: nic.nic.clone(),
                    owner: owner.clone(),
                    pool,
                    idle,
                });
            }
            drivers.push(pools);
        }
        if stop() {
            return Err("RDMA preparation cancelled");
        }
        Ok(Prepared { drivers, shortfall })
    }
}

#[cfg(test)]
mod tests;
