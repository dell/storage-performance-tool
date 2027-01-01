//! Dynamically Connected Target on the selected mlx5 port.
//! Admission and queue transitions follow the native v5 transport.
mod layout;
use super::{Destroy, Domain, Library, Ptr, Result, Runtime};
use crate::{RdmaLease, Refusal};
use layout::{Entry, Mlx, Modify, Port, Queue, Receive};
use spt_driver_s3::{
    Client, Object, Visitor,
    rdma::{Error, Operation, Policy, Receipt, Token},
};
use spt_nic::Gid;
use std::{
    ffi::{CString, c_int},
    ptr::{NonNull, null_mut},
    sync::Arc,
};

type Supported = unsafe extern "C" fn(Ptr) -> bool;
type QueryPort = unsafe extern "C" fn(Ptr, u8, *mut Port) -> c_int;
type QueryGid = unsafe extern "C" fn(Ptr, u32, u32, *mut Entry, u32, usize) -> c_int;
type CreateCq = unsafe extern "C" fn(Ptr, c_int, Ptr, Ptr, c_int) -> Ptr;
type CreateSrq = unsafe extern "C" fn(Ptr, *mut Receive) -> Ptr;
type CreateQp = unsafe extern "C" fn(Ptr, *mut Queue, *mut Mlx) -> Ptr;
type ModifyQp = unsafe extern "C" fn(Ptr, *mut Modify, c_int) -> c_int;

pub(super) struct Api {
    pub supported: Supported,
    query_port: QueryPort,
    query_gid: QueryGid,
    create_cq: CreateCq,
    create_srq: CreateSrq,
    create_qp: CreateQp,
    modify: ModifyQp,
    destroy_qp: Destroy,
    destroy_srq: Destroy,
    destroy_cq: Destroy,
}

impl Api {
    pub(super) fn load(verbs: &Library, mlx: &Library) -> Result<Self> {
        use std::mem::transmute;
        let symbol = |name| verbs.symbol(name, c"IBVERBS_1.1").map(NonNull::as_ptr);
        // SAFETY: exact function prototypes for these symbol versions on
        // the supported 64-bit Linux ABIs. Runtime retains both libraries.
        unsafe {
            Ok(Self {
                supported: transmute::<Ptr, Supported>(
                    mlx.symbol(c"mlx5dv_is_supported", c"MLX5_1.8")?.as_ptr(),
                ),
                query_port: transmute::<Ptr, QueryPort>(symbol(c"ibv_query_port")?),
                query_gid: transmute::<Ptr, QueryGid>(
                    verbs
                        .symbol(c"_ibv_query_gid_ex", c"IBVERBS_1.11")?
                        .as_ptr(),
                ),
                create_cq: transmute::<Ptr, CreateCq>(symbol(c"ibv_create_cq")?),
                create_srq: transmute::<Ptr, CreateSrq>(symbol(c"ibv_create_srq")?),
                create_qp: transmute::<Ptr, CreateQp>(
                    mlx.symbol(c"mlx5dv_create_qp", c"MLX5_1.3")?.as_ptr(),
                ),
                modify: transmute::<Ptr, ModifyQp>(symbol(c"ibv_modify_qp")?),
                destroy_qp: transmute::<Ptr, Destroy>(symbol(c"ibv_destroy_qp")?),
                destroy_srq: transmute::<Ptr, Destroy>(symbol(c"ibv_destroy_srq")?),
                destroy_cq: transmute::<Ptr, Destroy>(symbol(c"ibv_destroy_cq")?),
            })
        }
    }
}

const PORT: u8 = 1;
const ACTIVE: u32 = 4;
const ETHERNET: u8 = 2;
const ROCE_V2: u32 = 2;
const INIT: u32 = 1;
const RTR: u32 = 2;
// State, partition key, port and access. Then state, min RNR, MTU and address.
const INIT_MASK: c_int = 57;
const RTR_MASK: c_int = 33153;
const DC_KEY: u64 = 0xffeeddcc;

struct Route {
    gid: [u8; 16],
    index: u8,
    mtu: u32,
    lid: u16,
}

impl Domain {
    /// A query that fails is judged by its code. An answer that does not fit
    /// the plan means that the device is unavailable.
    fn route(&self, gid: &Gid, interface: u32) -> std::result::Result<Route, Refusal> {
        let index = u8::try_from(gid.index)
            .map_err(|_| Refusal::Unavailable("RDMA GID index out of range"))?;
        if interface == 0 || gid.port != u32::from(PORT) || !gid.roce_v2 {
            return Err(Refusal::Unavailable(
                "expected a selected RoCE v2 port 1 GID",
            ));
        }
        let mut port = Port::default();
        let mut entry = Entry::default();
        let ctx = self.context.as_ptr();
        let api = &self.runtime.api;
        // SAFETY: the context is open, both outputs are initialized and
        // writable. query_port uses the compatible public prefix.
        unsafe {
            let code = (api.query_port)(ctx, PORT, &mut port);
            if code != 0 {
                return Err(Refusal::provider(code, "cannot query the RDMA port"));
            }
            if port.state != ACTIVE || port.layer != ETHERNET || !(1..=5).contains(&port.mtu) {
                return Err(Refusal::Unavailable(
                    "RDMA port 1 is not active Ethernet with a valid MTU",
                ));
            }
            const CHANGED: Refusal =
                Refusal::Unavailable("selected RDMA address or interface changed");
            let code = (api.query_gid)(ctx, gid.port, gid.index, &mut entry, 0, size_of::<Entry>());
            // The table no longer has an entry at this index.
            if code == libc::ENODATA {
                return Err(CHANGED);
            }
            if code != 0 {
                return Err(Refusal::provider(code, "cannot query the RDMA address"));
            }
            if entry.interface != interface
                || entry.port != gid.port
                || entry.index != gid.index
                || entry.kind != ROCE_V2
                || entry.gid != gid.address.to_ipv6_mapped().octets()
            {
                return Err(CHANGED);
            }
        }
        Ok(Route {
            gid: entry.gid,
            index,
            mtu: port.mtu,
            lid: port.lid,
        })
    }
}

/// Own the DCT, its queues and the protection domain used for registration.
pub struct Target {
    domain: Arc<Domain>,
    route: Route,
    cq: Option<NonNull<std::ffi::c_void>>,
    srq: Option<NonNull<std::ffi::c_void>>,
    qp: Option<NonNull<std::ffi::c_void>>,
    number: u32,
}

// SAFETY: verbs objects outside a thread domain may be used and destroyed
// from any thread (ibv_alloc_td(3)). The queues are created before the
// target is shared and destroyed once by its last owner.
unsafe impl Send for Target {}
// SAFETY: as above. A shared target is only read to build a token.
unsafe impl Sync for Target {}

impl Runtime {
    /// Recheck the worker's planned route against the provider before
    /// allocating any data buffers. Never fall back to another GID.
    pub fn target(
        self: &Arc<Self>,
        nic: &str,
        gid: &Gid,
    ) -> std::result::Result<Arc<Target>, Refusal> {
        let name = CString::new(nic).map_err(|_| "invalid RDMA interface name")?;
        // SAFETY: the interface name is a NUL-terminated string.
        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        if index == 0 || !gid.roce_v2 || gid.port != u32::from(PORT) || gid.index > u8::MAX.into() {
            return Err(Refusal::Unavailable(
                "expected a selected RoCE v2 port 1 GID",
            ));
        }
        let domain = Arc::new(self.domain(&gid.device)?);
        Target::create(domain, gid, index).map(Arc::new)
    }
}

impl Target {
    fn create(
        domain: Arc<Domain>,
        gid: &Gid,
        interface: u32,
    ) -> std::result::Result<Self, Refusal> {
        crate::healthy()?;
        let result = Self::build(domain, gid, interface);
        // Rollback can fail after a transition error.
        crate::healthy()?;
        result
    }

    fn build(domain: Arc<Domain>, gid: &Gid, interface: u32) -> std::result::Result<Self, Refusal> {
        let route = domain.route(gid, interface)?;
        let mut target = Self {
            domain,
            route,
            cq: None,
            srq: None,
            qp: None,
            number: 0,
        };
        let api = &target.domain.runtime.api;
        let ctx = target.domain.context.as_ptr();
        let pd = target.domain.pd.as_ptr();
        let mut rx = Receive {
            requests: 128,
            segments: 1,
            ..Default::default()
        };
        // SAFETY: ctx and pd are a live pair. Each successful allocation is
        // owned by target immediately, including across partial failures.
        unsafe {
            let cq = Refusal::unless("RDMA completion queue creation failed", || {
                (api.create_cq)(ctx, 128, null_mut(), null_mut(), 0)
            })?;
            target.cq = Some(cq);
            let cq = cq.as_ptr();
            let shared = Refusal::unless("RDMA shared receive queue creation failed", || {
                (api.create_srq)(pd, &mut rx)
            })?;
            target.srq = Some(shared);
            let shared = shared.as_ptr();
            let mut queue = Queue {
                send: cq,
                receive: cq,
                shared,
                pd,
                max_recv: 1,
                recv_sge: 1,
                kind: 255,
                mask: 1, // IBV_QPT_DRIVER, IBV_QP_INIT_ATTR_PD
                ..Default::default()
            };
            let mut mlx = Mlx {
                mask: 2,
                kind: 1,
                key: DC_KEY, // MLX5DV_QP_INIT_ATTR_MASK_DC, DCT
                ..Default::default()
            };
            let qp = Refusal::unless("RDMA DC target creation failed", || {
                (api.create_qp)(ctx, &mut queue, &mut mlx)
            })?;
            target.qp = Some(qp);
            let qp = qp.as_ptr();
            let mut init = Modify {
                state: INIT,
                port: PORT,
                access: super::ACCESS,
                ..Default::default()
            };
            let code = (api.modify)(qp, &mut init, INIT_MASK);
            if code != 0 {
                return Err(Refusal::provider(code, "RDMA DC target INIT failed"));
            }
            let mut ready = Modify {
                state: RTR,
                mtu: target.route.mtu,
                min_rnr: 12,
                address: layout::Address {
                    global: 1,
                    port: PORT,
                    gid_index: target.route.index,
                    hops: 64,
                    ..Default::default()
                },
                ..Default::default()
            };
            let code = (api.modify)(qp, &mut ready, RTR_MASK);
            if code != 0 {
                return Err(Refusal::provider(code, "RDMA DC target RTR failed"));
            }
            // The public qp_num field is valid only after RTR.
            target.number = qp.byte_add(layout::QP_NUMBER).cast::<u32>().read();
        }
        if target.number > 0xff_ffff {
            return Err("invalid RDMA DC target number".into());
        }
        Ok(target)
    }

    /// A verification probe must release the queues and the domain.
    pub fn close(self: Arc<Self>) -> Result<()> {
        if Arc::strong_count(&self) != 1 || Arc::strong_count(&self.domain) != 1 {
            drop(self);
            crate::healthy()?;
            return Err("RDMA target still in use");
        }
        drop(self);
        crate::healthy()
    }

    pub fn domain(&self) -> Arc<Domain> {
        self.domain.clone()
    }

    pub fn active_mtu(&self) -> u32 {
        128 << self.route.mtu
    }

    /// Fill exactly the bytes proposed for a PUT, even on a reused lease.
    pub fn put(self: &Arc<Self>, mut lease: RdmaLease, payload: &[u8]) -> Result<Transfer> {
        crate::healthy()?;
        let result = (|| {
            let bytes = u32::try_from(payload.len()).map_err(|_| "RDMA payload too large")?;
            lease.fill(payload)?;
            self.offer(lease, bytes, Operation::Put)
        })();
        crate::healthy()?;
        result
    }

    pub fn get(self: &Arc<Self>, lease: RdmaLease, bytes: u32) -> Result<Transfer> {
        crate::healthy()?;
        let result = self.offer(lease, bytes, Operation::Get);
        crate::healthy()?;
        result
    }

    fn offer(self: &Arc<Self>, lease: RdmaLease, bytes: u32, op: Operation) -> Result<Transfer> {
        let region = lease.0.as_ref().unwrap();
        // Compare without touching the shared reference count.
        let domain = Arc::as_ptr(&self.domain).cast::<()>();
        if Arc::as_ptr(&region.owner).cast::<()>() != domain || bytes as usize > region.length {
            return Err("invalid RDMA target or transfer length");
        }
        // SAFETY: this region was registered by our domain and remains
        // exclusively held by the transfer until completion or deregistration.
        let rkey = unsafe {
            region
                .mr
                .as_ptr()
                .byte_add(layout::MR_RKEY)
                .cast::<u32>()
                .read()
        };
        let address = region.mapping.address.as_ptr() as usize;
        let lid = self.route.lid;
        let number = self.number;
        let gid = u128::from_be_bytes(self.route.gid);
        let token = Token::new(address as u64, bytes, rkey, lid, number, gid)
            .ok_or("invalid RDMA token fields")?;
        Ok(Transfer {
            lease,
            _target: self.clone(),
            token,
            op,
        })
    }
}

impl Drop for Target {
    fn drop(&mut self) {
        let api = &self.domain.runtime.api;
        for (resource, destroy) in [
            (self.qp.take(), api.destroy_qp),
            (self.srq.take(), api.destroy_srq),
            (self.cq.take(), api.destroy_cq),
        ] {
            if let Some(handle) = resource {
                // SAFETY: handles are taken once in reverse dependency order.
                if unsafe { destroy(handle.as_ptr()) } != 0 {
                    // The provider can still refer to the remaining children.
                    crate::quarantine();
                    std::mem::forget(self.domain.clone());
                    break;
                }
            }
        }
    }
}

/// A live request. Tokens contain a remote key and must never be logged.
pub struct Transfer {
    lease: RdmaLease,
    _target: Arc<Target>,
    token: Token,
    op: Operation,
}

impl Transfer {
    /// Recover the lease without ever publishing the token.
    pub(crate) fn unsent(self) -> RdmaLease {
        self.lease
    }

    /// Make sure that a GET which moves nothing cannot look complete. Then
    /// keep the buffer only if its content proves to be right.
    pub fn invalidate(&mut self) {
        self.lease.invalidate(self.token.bytes() as usize);
    }

    /// Release a transfer that was never sent, without keeping its buffer.
    pub fn discard(self) -> Result<()> {
        self.lease.close()
    }

    /// Keep the registration and target alive until the entire HTTP reply
    /// is consumed. Cancellation and all errors retire the registration.
    /// No safe method recycles a buffer based on a peer's assertion alone.
    pub async fn send(
        mut self,
        client: &mut Client,
        object: Object<'_>,
        policy: Policy,
        visit: &mut impl Visitor,
    ) -> std::result::Result<(Receipt, Completed), Error> {
        crate::healthy().map_err(|_| Error::Quarantined)?;
        // Holds until the complete final response, also when cancelled.
        self.lease.expose(true);
        // A peer that reads can do so together with this process.
        let content = match self.op {
            Operation::Put => &self.lease.contents()[..self.token.bytes() as usize],
            Operation::Get => &[],
        };
        let reply = client.propose(self.op, object, content, &self.token, policy, visit);
        match reply.await {
            Ok(receipt) => Ok((receipt, Completed(self))),
            Err(error) => {
                drop(self);
                crate::healthy().map_err(|_| Error::Quarantined)?;
                Err(error)
            }
        }
    }
}

/// A consumed proposal cannot be sent a second time.
pub struct Completed(Transfer);

impl Completed {
    /// Retire the registration and surface any failure during teardown.
    pub fn close(self) -> Result<()> {
        drop(self);
        crate::healthy()
    }

    /// Return the lease only on a confirmed transfer.
    ///
    /// # Safety
    /// The caller must have established that the remote operation is complete
    /// and the peer cannot initiate another access using the token.
    pub unsafe fn confirmed(self) -> RdmaLease {
        let mut lease = self.0.lease;
        lease.expose(false);
        lease
    }
}

#[cfg(test)]
mod tests;
