//! Admit every selected device and pre-warm the whole step before work.
use crate::{
    CLEANUP_FAILED, Completed, Engine, NicPool, PoolCounts, RdmaLease, Result, Runtime, Target,
    Transfer, healthy,
};
use spt_nic::{Gid, Inventory, Plan, pool::Request};
use std::{
    ptr::NonNull,
    sync::{Arc, Mutex, MutexGuard},
};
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
    queue: Mutex<Queue>,
    // First come, first served. Only its holder may take a returned buffer,
    // or one lane could take the same buffer forever.
    turn: tokio::sync::Mutex<()>,
    freed: Arc<Notify>,
    refunded: Arc<Notify>,
}

struct Queue {
    pool: NicPool,
    waiting: usize,
}

impl Shared {
    fn lock(&self) -> Result<MutexGuard<'_, Queue>> {
        self.queue.lock().map_err(|_| "RDMA pool unavailable")
    }
}

struct Waiting<'a>(Option<&'a Shared>);

impl Waiting<'_> {
    /// Leave together with the buffer, so that no later request sees a
    /// waiter that has already been served.
    fn served(mut self, queue: &mut Queue) {
        self.0 = None;
        queue.waiting -= 1;
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(Ok(mut queue)) = self.0.map(|shared| shared.queue.lock()) {
            queue.waiting -= 1;
        }
    }
}

/// Why a step cannot use its devices.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The device or its runtime cannot carry RDMA on this host.
    Unavailable(&'static str),
    /// Access, memory, registration or cleanup. Never a reason to carry on
    /// over another transport.
    Denied(&'static str),
}

impl Refusal {
    /// Judge a failed provider call. Only a device that cannot do this at
    /// all is unavailable. Everything else, including an unknown code, may
    /// be a matter of access or resources.
    pub(crate) fn provider(code: i32, reason: &'static str) -> Self {
        match code {
            libc::EOPNOTSUPP | libc::ENOSYS | libc::ENODEV => Self::Unavailable(reason),
            _ => Self::Denied(reason),
        }
    }

    /// Make a call that returns null and sets `errno` when it fails. Without
    /// a new code the cause is unknown, whatever an earlier call left behind.
    pub(crate) fn unless<T>(
        reason: &'static str,
        call: impl FnOnce() -> *mut T,
    ) -> std::result::Result<NonNull<T>, Self> {
        // SAFETY: errno belongs to this thread.
        unsafe { *libc::__errno_location() = 0 };
        NonNull::new(call()).ok_or_else(|| {
            let code = std::io::Error::last_os_error().raw_os_error();
            Self::provider(code.unwrap_or(0), reason)
        })
    }
}

impl From<&'static str> for Refusal {
    fn from(reason: &'static str) -> Self {
        Self::Denied(reason)
    }
}

impl Refusal {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Unavailable(reason) | Self::Denied(reason) => reason,
        }
    }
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
    pub fn admit(
        &self,
        step: Admission<'_>,
        stop: impl Fn() -> bool,
    ) -> std::result::Result<Admitted, Refusal> {
        let mut runtime = None;
        self.admit_with(step, stop, |name, gid| {
            if !spt_nic::linux::uverbs_accessible(&gid.device) {
                return Err(Refusal::Denied("cannot access selected RDMA device"));
            }
            if runtime.is_none() {
                runtime = Some(Arc::new(Runtime::load().map_err(Refusal::Unavailable)?));
            }
            runtime.as_ref().unwrap().target(name, gid)
        })
    }

    pub(crate) fn admit_with(
        &self,
        step: Admission<'_>,
        stop: impl Fn() -> bool,
        mut open: impl FnMut(&str, &Gid) -> std::result::Result<Arc<Target>, Refusal>,
    ) -> std::result::Result<Admitted, Refusal> {
        healthy()?;
        let Admission {
            inventory,
            plan,
            request,
            index,
            policy,
        } = step;
        if !plan.ok || !plan.rdma || plan.nic_set.is_empty() {
            return Err(Refusal::Denied("expected a resolved RDMA NIC Set"));
        }
        let result = (|| {
            let mut targets = Vec::with_capacity(plan.nic_set.len());
            for name in &plan.nic_set {
                if stop() {
                    return Err(Refusal::Denied("RDMA preparation cancelled"));
                }
                let gid = plan
                    .selected_gid(inventory, name)
                    .ok_or(Refusal::Unavailable("selected RDMA GID unavailable"))?;
                targets.push(open(name, gid)?);
            }
            let domains = targets
                .iter()
                .map(|target| target.domain())
                .collect::<Vec<_>>();
            let ready = self.prepare(request, index, &plan.nic_set, &domains, policy, stop)?;
            let share = |pool: NicPool| Shared {
                freed: pool.pool.freed(),
                refunded: pool.pool.refunded(),
                queue: Mutex::new(Queue { pool, waiting: 0 }),
                turn: tokio::sync::Mutex::new(()),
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

    pub fn active_mtu(&self, nic: usize) -> Option<u32> {
        Some(self.targets.get(nic)?.active_mtu())
    }

    fn shared(&self, driver: usize, nic: usize) -> Result<&Shared> {
        healthy()?;
        self.pools
            .get(driver)
            .and_then(|nics| nics.get(nic))
            .ok_or("invalid RDMA driver or NIC")
    }

    /// Wait for a buffer only while other transfers hold this NIC's share.
    /// Waiting operations are served in order, whatever their size.
    /// Cancellation safe. A dropped wait holds no buffer.
    async fn take(&self, driver: usize, nic: usize, bytes: u64) -> Result<RdmaLease> {
        let shared = self.shared(driver, nic)?;
        let waiting = {
            let mut queue = shared.lock()?;
            if queue.waiting > 0 {
                // A buffer that can never exist must not wait for others.
                queue.pool.class(bytes)?;
            } else if let Some(lease) = queue.pool.take(bytes)? {
                return Ok(lease);
            }
            queue.pool.counts.exhausted += 1;
            queue.waiting += 1;
            Waiting(Some(shared))
        };
        let _turn = shared.turn.lock().await;
        loop {
            // Register before looking again, or a signal in between is lost.
            let mut freed = std::pin::pin!(shared.freed.notified());
            let mut refunded = std::pin::pin!(shared.refunded.notified());
            let mut failed = std::pin::pin!(CLEANUP_FAILED.notified());
            freed.as_mut().enable();
            refunded.as_mut().enable();
            failed.as_mut().enable();
            {
                let mut queue = shared.lock()?;
                // This also reports a failed cleanup.
                if let Some(lease) = queue.pool.take(bytes)? {
                    waiting.served(&mut queue);
                    return Ok(lease);
                }
            }
            tokio::select! {
                _ = freed => {}
                _ = refunded => {}
                _ = failed => {}
            }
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

    /// Return the buffer of a confirmed transfer.
    pub fn reclaim(&self, driver: usize, nic: usize, lease: RdmaLease) -> Result<()> {
        match self.shared(driver, nic) {
            Ok(shared) => shared.lock()?.pool.recycle(lease),
            Err(error) => {
                lease.close()?;
                Err(error)
            }
        }
    }

    /// Return the buffer of a transfer that was never sent. Its token has
    /// not left this process, so no peer can reach the memory.
    pub fn withdraw(&self, driver: usize, nic: usize, transfer: Transfer) -> Result<()> {
        self.reclaim(driver, nic, transfer.unsent())
    }

    /// # Safety
    /// Remote access to this registration must have ended, including
    /// any work initiated by the peer before its final HTTP response.
    pub unsafe fn recycle(&self, driver: usize, nic: usize, completed: Completed) -> Result<()> {
        // SAFETY: the caller guarantees the transport is quiescent.
        self.reclaim(driver, nic, unsafe { completed.confirmed() })
    }

    pub fn counts(&self, driver: usize, nic: usize) -> Option<PoolCounts> {
        let shared = self.pools.get(driver)?.get(nic)?;
        Some(shared.lock().ok()?.pool.counts())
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
