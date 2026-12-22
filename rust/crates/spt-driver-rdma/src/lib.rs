//! Optional native Linux RDMA runtime and worker-local registration pools.
#![cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod abi;
mod memory;

pub use abi::{Domain, Runtime};
pub use memory::{Engine, Pages};
use memory::{Mapping, Pool};
use spt_nic::pool::{Request, StepDemand};
use std::{ffi::c_void, ptr::NonNull, rc::Rc};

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
        let mr = owner.register(&mapping, length)?;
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
            std::mem::forget(region);
            return Err("RDMA deregistration failed, restart worker");
        }
        Ok(())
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
        if bytes == 0 {
            return Err("invalid RDMA buffer size");
        }
        if let Some(i) = self.idle.iter().position(|r| r.capacity() as u64 >= bytes) {
            return Ok(self.idle.swap_remove(i));
        }
        RdmaLease::register(&self.pool, self.owner.clone(), bytes)
    }
    pub fn recycle(&mut self, lease: RdmaLease) -> Result<()> {
        let region = lease.0.as_ref().unwrap();
        if !Rc::ptr_eq(&region.owner, &self.owner) || !self.pool.owns(&region.mapping) {
            return Err("foreign RDMA lease");
        }
        self.idle.push(lease);
        Ok(())
    }
    pub fn close(self) -> Result<()> {
        let mut result = Ok(());
        for lease in self.idle {
            result = result.and(lease.close());
        }
        result
    }
}

pub struct Prepared {
    pub drivers: Vec<Vec<NicPool>>,
    pub shortfall: bool,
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
        if names.len() != domains.len() {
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
        if needed > self.memlock() {
            return Err("insufficient RLIMIT_MEMLOCK for RDMA buffers");
        }
        let shortfall = step.pools_need_bytes > self.budget().budget_bytes;
        if shortfall && !warn {
            return Err("RDMA pool shortfall");
        }
        self.warm(step, domains, shortfall, stop)
    }

    fn warm(
        &self,
        step: &StepDemand,
        domains: &[Rc<dyn Registrar>],
        shortfall: bool,
        stop: impl Fn() -> bool,
    ) -> Result<Prepared> {
        let mut drivers = Vec::new();
        let mut remaining = self.budget().budget_bytes;
        // Preserve room for operations of unknown size without consuming
        // the known reservations of another concurrent driver.
        let extra = remaining
            .saturating_sub(step.pools_need_bytes)
            .checked_div(step.drivers.len() as u64)
            .unwrap_or(0);
        for driver in &step.drivers {
            let n = driver.nics.len() as u64;
            let need = driver
                .nics
                .iter()
                .map(|nic| nic.need_bytes)
                .max()
                .unwrap_or(0);
            let share = (need + extra / n).min(remaining / n);
            remaining -= share * n;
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
