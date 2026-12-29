//! Admit every selected device and pre-warm the whole step before work.
use crate::{
    Completed, Engine, NicPool, PoolCounts, RdmaLease, Result, Runtime, Target, Transfer, healthy,
};
use spt_nic::{Gid, Inventory, Plan, pool::Request};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

/// Every device context and NIC Pool of one step. All I/O threads share it.
/// Only a buffer request or return takes its NIC's lock, never a transfer.
/// Pools are released before the targets. Outstanding transfers
/// independently retain the target and domain that own their mapping.
pub struct Admitted {
    // Declaration order is drop order.
    pools: Vec<Vec<Shared>>,
    targets: Vec<Arc<Target>>,
    shortfall: bool,
}

struct Shared {
    pool: Mutex<NicPool>,
    freed: Arc<Notify>,
}

pub struct Admission<'a> {
    pub inventory: &'a Inventory,
    pub plan: &'a Plan,
    pub request: &'a Request,
    pub index: usize,
    pub policy: crate::Policy,
}

impl Engine {
    /// Resolve the worker's plan against its own devices. No endpoint
    /// requests are permitted during this operation.
    pub fn admit(&self, step: Admission<'_>, stop: impl Fn() -> bool) -> Result<Admitted> {
        let mut runtime = None;
        self.admit_with(step, stop, |name, gid| {
            if !spt_nic::linux::uverbs_accessible(&gid.device) {
                return Err("cannot access selected RDMA device");
            }
            if runtime.is_none() {
                runtime = Some(Arc::new(Runtime::load()?));
            }
            runtime.as_ref().unwrap().target(name, gid)
        })
    }

    pub(crate) fn admit_with(
        &self,
        step: Admission<'_>,
        stop: impl Fn() -> bool,
        mut open: impl FnMut(&str, &Gid) -> Result<Arc<Target>>,
    ) -> Result<Admitted> {
        healthy()?;
        let Admission {
            inventory,
            plan,
            request,
            index,
            policy,
        } = step;
        if !plan.ok || !plan.rdma || plan.nic_set.is_empty() {
            return Err("expected a resolved RDMA NIC Set");
        }
        let result = (|| {
            let mut targets = Vec::with_capacity(plan.nic_set.len());
            for name in &plan.nic_set {
                if stop() {
                    return Err("RDMA preparation cancelled");
                }
                let gid = plan
                    .selected_gid(inventory, name)
                    .ok_or("selected RDMA GID unavailable")?;
                targets.push(open(name, gid)?);
            }
            let domains = targets
                .iter()
                .map(|target| target.domain())
                .collect::<Vec<_>>();
            let ready = self.prepare(request, index, &plan.nic_set, &domains, policy, stop)?;
            let share = |pool: NicPool| Shared {
                freed: pool.freed(),
                pool: Mutex::new(pool),
            };
            Ok(Admitted {
                pools: ready
                    .drivers
                    .into_iter()
                    .map(|nics| nics.into_iter().map(share).collect())
                    .collect(),
                shortfall: ready.shortfall,
                targets,
            })
        })();
        healthy()?;
        result
    }
}

impl Admitted {
    pub fn shortfall(&self) -> bool {
        self.shortfall
    }

    fn shared(&self, driver: usize, nic: usize) -> Result<&Shared> {
        healthy()?;
        self.pools
            .get(driver)
            .and_then(|nics| nics.get(nic))
            .ok_or("invalid RDMA driver or NIC")
    }

    /// Wait for a buffer only while other transfers hold this NIC's share.
    /// Cancellation safe. A dropped wait holds no buffer.
    async fn take(&self, driver: usize, nic: usize, bytes: u64) -> Result<RdmaLease> {
        let shared = self.shared(driver, nic)?;
        let attempt = |first: bool| {
            let mut pool = shared.pool.lock().map_err(|_| "RDMA pool unavailable")?;
            let lease = pool.take(bytes)?;
            pool.counts.exhausted += u64::from(first && lease.is_none());
            Ok::<_, &'static str>(lease)
        };
        if let Some(lease) = attempt(true)? {
            return Ok(lease);
        }
        loop {
            // Register before looking again, or a return in between is lost.
            let mut freed = std::pin::pin!(shared.freed.notified());
            freed.as_mut().enable();
            if let Some(lease) = attempt(false)? {
                return Ok(lease);
            }
            freed.await;
        }
    }

    pub async fn put(&self, driver: usize, nic: usize, payload: &[u8]) -> Result<Transfer> {
        let lease = self.take(driver, nic, payload.len() as u64).await?;
        self.targets[nic].put(lease, payload)
    }

    pub async fn get(&self, driver: usize, nic: usize, bytes: u32) -> Result<Transfer> {
        let lease = self.take(driver, nic, u64::from(bytes)).await?;
        self.targets[nic].get(lease, bytes)
    }

    fn give_back(&self, driver: usize, nic: usize, lease: RdmaLease) -> Result<()> {
        match self.shared(driver, nic) {
            Ok(shared) => shared
                .pool
                .lock()
                .map_err(|_| "RDMA pool unavailable")?
                .recycle(lease),
            Err(error) => {
                lease.close()?;
                Err(error)
            }
        }
    }

    /// Return the buffer of a transfer that was never sent. Its token has
    /// not left this process, so no peer can reach the memory.
    pub fn withdraw(&self, driver: usize, nic: usize, transfer: Transfer) -> Result<()> {
        self.give_back(driver, nic, transfer.unsent())
    }

    /// # Safety
    /// Remote access to this registration must have ended, including
    /// any work initiated by the peer before its final HTTP response.
    pub unsafe fn recycle(&self, driver: usize, nic: usize, completed: Completed) -> Result<()> {
        // SAFETY: the caller guarantees the transport is quiescent.
        self.give_back(driver, nic, unsafe { completed.confirmed() })
    }

    pub fn counts(&self, driver: usize, nic: usize) -> Option<PoolCounts> {
        let shared = self.pools.get(driver)?.get(nic)?;
        Some(shared.pool.lock().ok()?.counts())
    }

    pub fn close(self) -> Result<()> {
        drop(self.pools);
        let mut result = Ok(());
        for target in self.targets {
            result = result.and(target.close());
        }
        healthy()?;
        result
    }
}
