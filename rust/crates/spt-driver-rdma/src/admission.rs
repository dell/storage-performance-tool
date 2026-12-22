//! Admit every selected device and pre-warm the whole step before work.
use crate::{Completed, Engine, Prepared, Result, Runtime, Target, Transfer, healthy};
use spt_nic::{Gid, Inventory, Plan, pool::Request};
use std::rc::Rc;

/// All pools are released before the targets. Outstanding transfers
/// independently retain the target and domain that own their mapping.
pub struct Admitted {
    pools: Prepared,
    targets: Vec<Rc<Target>>,
}

pub struct Admission<'a> {
    pub inventory: &'a Inventory,
    pub plan: &'a Plan,
    pub request: &'a Request,
    pub index: usize,
    pub warn: bool,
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
                runtime = Some(Rc::new(Runtime::load()?));
            }
            runtime.as_ref().unwrap().target(name, gid)
        })
    }

    pub(crate) fn admit_with(
        &self,
        step: Admission<'_>,
        stop: impl Fn() -> bool,
        mut open: impl FnMut(&str, &Gid) -> Result<Rc<Target>>,
    ) -> Result<Admitted> {
        healthy()?;
        let Admission {
            inventory,
            plan,
            request,
            index,
            warn,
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
            let pools = self.prepare(request, index, &plan.nic_set, &domains, warn, stop)?;
            Ok(Admitted { pools, targets })
        })();
        healthy()?;
        result
    }
}

impl Admitted {
    pub fn shortfall(&self) -> bool {
        self.pools.shortfall
    }

    fn route(&mut self, driver: usize, nic: usize) -> Result<(&Rc<Target>, &mut crate::NicPool)> {
        healthy()?;
        let target = self.targets.get(nic).ok_or("invalid RDMA NIC")?;
        let pool = self
            .pools
            .drivers
            .get_mut(driver)
            .and_then(|p| p.get_mut(nic))
            .ok_or("invalid RDMA driver")?;
        Ok((target, pool))
    }

    pub fn put(&mut self, driver: usize, nic: usize, payload: &[u8]) -> Result<Transfer> {
        let (target, pool) = self.route(driver, nic)?;
        target.put(pool.take(payload.len() as u64)?, payload)
    }

    pub fn get(&mut self, driver: usize, nic: usize, bytes: u32) -> Result<Transfer> {
        let (target, pool) = self.route(driver, nic)?;
        target.get(pool.take(u64::from(bytes))?, bytes)
    }

    /// # Safety
    /// Remote access to this registration must have ended, including
    /// any work initiated by the peer before its final HTTP response.
    pub unsafe fn recycle(
        &mut self,
        driver: usize,
        nic: usize,
        completed: Completed,
    ) -> Result<()> {
        let (_, pool) = match self.route(driver, nic) {
            Ok(route) => route,
            Err(error) => {
                completed.close()?;
                return Err(error);
            }
        };
        // SAFETY: the caller guarantees the transport is quiescent.
        pool.recycle(unsafe { completed.confirmed() })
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
