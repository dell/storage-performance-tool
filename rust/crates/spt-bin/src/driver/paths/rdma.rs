//! `s3-rdma` payloads on the bound paths. Each request still travels over
//! its path's HTTP connection, but carries a token instead of the object.
use super::*;
use crate::driver::integrity::Judge;
use spt_nic::pool::{Kind, Operation, Request, Sizes, Step as Demand, Summary, Workload as Driver};
use spt_results::DriverStats;

/// Largest payload that one registered buffer can hold.
pub(crate) const LARGEST: u64 = 1 << 30;

/// The only port that the DC targets use.
pub(crate) const PORT: u32 = 1;

/// Where a run without a NIC Set finds its single RDMA interface.
#[derive(Clone)]
pub(super) enum Single {
    /// The address that the host routes toward the first endpoint.
    Routed,
    Named(String),
    /// This address, which has to belong to this device or interface.
    Address {
        address: String,
        device: String,
    },
}

/// Why no device was admitted.
pub(super) struct Refused {
    pub reason: String,
    /// The host has no usable device, as opposed to denied access, missing
    /// memory or a failed registration. Those always stop the step.
    pub unavailable: bool,
}

impl Refused {
    pub(super) fn unavailable(reason: String) -> Self {
        Self {
            reason,
            unavailable: true,
        }
    }
}

/// A failed release outranks the operation's own error.
fn fatal(reason: &'static str) -> Failure {
    Failure::Fatal(if quarantined() { CLEANUP } else { reason }.into())
}

// A build without the runtime validates these, then refuses the step.
#[cfg_attr(
    not(all(
        feature = "rdma",
        target_os = "linux",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )),
    allow(dead_code)
)]
pub(crate) struct Settings {
    pub(super) threshold: u64,
    pub(super) fallback: bool,
    allow_missing_bytes: bool,
    pub(super) reuse: bool,
    warn: bool,
    timeout: Option<Duration>,
    budget: Option<u64>,
    pages: Pages,
    pub(super) single: Option<Single>,
    notes: Vec<String>,
}

#[derive(Clone, Copy)]
enum Pages {
    Transparent,
    Huge2MiB,
    Huge1GiB,
}

impl Settings {
    pub(super) fn parse(v: &Value, nic_set: bool) -> Result<Option<Self>, String> {
        if !spt_core::uses_rdma(v) {
            return Ok(None);
        }
        let rdma = &v["storage"]["rdma"];
        let flag = |key: &str| {
            rdma[key]
                .as_bool()
                .ok_or_else(|| format!("invalid storage.rdma.{key}"))
        };
        // As in v5, a negative threshold or timeout means the same as zero.
        let number = |key: &str| {
            rdma[key]
                .as_i64()
                .map(|n| n.max(0) as u64)
                .ok_or_else(|| format!("invalid storage.rdma.{key}"))
        };
        let text = |key: &str| {
            rdma[key]
                .as_str()
                .map(str::trim)
                .ok_or_else(|| format!("invalid storage.rdma.{key}"))
        };
        let warn = match text("poolShortfall")? {
            "fail" => false,
            "warn" => true,
            _ => return Err("storage.rdma.poolShortfall must be fail or warn".into()),
        };
        let budget = match text("poolBudget")? {
            "" => None,
            size => Some(
                spt_core::size::parse_cli(size)
                    .filter(|n| *n > 0)
                    .ok_or("storage.rdma.poolBudget must be a positive size")?,
            ),
        };
        let pages = match text("hugePages")? {
            "" => Pages::Transparent,
            "2MiB" => Pages::Huge2MiB,
            "1GiB" => Pages::Huge1GiB,
            _ => return Err("storage.rdma.hugePages must be 2MiB, 1GiB or empty".into()),
        };
        let device = text("device")?;
        let address = text("localIp")?;
        if !nic_set && !address.is_empty() && address.parse::<Ipv4Addr>().is_err() {
            return Err("storage.rdma.localIp must be an IPv4 address".into());
        }
        let single = if nic_set {
            None
        } else if !matches!(device, "" | "auto") {
            Some(if address.is_empty() {
                Single::Named(device.into())
            } else {
                Single::Address {
                    address: address.into(),
                    device: device.into(),
                }
            })
        } else if !address.is_empty() {
            Some(Single::Named(address.into()))
        } else {
            Some(Single::Routed)
        };
        let mut notes = Vec::new();
        if number("copyThreads")? == 0 {
            return Err("storage.rdma.copyThreads must be at least 1".into());
        }
        if number("copyThreads")? > 1 {
            notes.push(
                "storage.rdma.copyThreads has no effect, each I/O thread copies its own payloads"
                    .into(),
            );
        }
        let timeout = number("timeoutMs")?;
        // A buffer that no transfer has filled is found by its content. A
        // few bytes could match by chance.
        let least = if spt_core::in_metadata_mode(v) { 16 } else { 0 };
        Ok(Some(Self {
            threshold: number("thresholdBytes")?.max(least),
            fallback: flag("fallback")?,
            allow_missing_bytes: flag("allowMissingBytesHeader")?,
            reuse: flag("bufferPool")?,
            warn,
            timeout: (timeout > 0).then(|| Duration::from_millis(timeout)),
            budget,
            pages,
            single,
            notes,
        }))
    }

    /// Pool Demand of the one driver in this step.
    fn demand(&self, id: &str, permits: usize, payloads: &Payloads) -> Request {
        let Payloads { sizes, split } = payloads;
        let operation = |(op, sizes): &(OpType, SizeBounds)| Operation {
            kind: match op {
                OpType::Create => Kind::Create,
                OpType::Read => Kind::Read,
                _ => Kind::Other,
            },
            part_bytes: (split.as_ref())
                .filter(|split| split.splits(*op))
                .map_or(0, |split| split.threshold),
            ranged: false,
            sizes: Sizes {
                listed: Some(Summary::listed("step items", sizes.clone())),
                ..Sizes::default()
            },
        };
        // A participant without items still proves that its devices open.
        if sizes.is_empty() {
            return Request {
                steps: vec![Demand {
                    id: id.into(),
                    drivers: Vec::new(),
                }],
            };
        }
        Request {
            steps: vec![Demand {
                id: id.into(),
                drivers: vec![Driver {
                    concurrency: permits as u32,
                    threshold_bytes: self.threshold,
                    multipart_objects: split.map_or(0, |split| split.objects as u32),
                    multipart_parts: split.map_or(0, |split| split.parts as u32),
                    operations: sizes.iter().map(operation).collect(),
                }],
            }],
        }
    }
}

/// The local address that the host routes toward an endpoint. Connecting a
/// UDP socket only looks up the route, no packet is sent.
pub(super) fn routed(endpoint: &str, port: u16) -> Option<Ipv4Addr> {
    let host = endpoint.split_once(':').map_or(endpoint, |(host, _)| host);
    let address = spt_nic::resolve_ipv4(host)?;
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect((address, port.max(1))).ok()?;
    match socket.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(ip) if !ip.is_unspecified() => Some(ip),
        _ => None,
    }
}

impl Single {
    /// Loopback and unresolved addresses never carry RDMA.
    pub(super) fn interface(&self, endpoint: &str, port: u16) -> Result<String, String> {
        match self {
            Self::Named(name) => Ok(name.clone()),
            Self::Address { address, .. } => Ok(address.clone()),
            Self::Routed => routed(endpoint, port)
                .filter(|ip| !ip.is_loopback())
                .map(|ip| ip.to_string())
                .ok_or_else(|| {
                    "cannot select an RDMA interface for the storage endpoint, use --interfaces"
                        .into()
                }),
        }
    }

    /// An address of this host has to be on the device given with it, also
    /// when that device turns out to be unusable. An address that the host
    /// does not have only means that the device is missing. So does an
    /// interface without an RDMA device when the host lacks the given one.
    pub(super) fn check(&self, inventory: &spt_nic::Inventory) -> Result<(), String> {
        let Self::Address { address, device } = self else {
            return Ok(());
        };
        let address = address.parse::<Ipv4Addr>().ok();
        let present = inventory.rdma_devices.iter().any(|d| d.name == *device)
            || inventory.nics.iter().any(|nic| nic.name == *device);
        let agrees = inventory
            .nics
            .iter()
            .filter(|nic| nic.addresses.iter().any(|own| Some(own.address) == address))
            .all(|nic| {
                nic.name == *device
                    || match &nic.rdma_device {
                        Some(own) => own == device,
                        None => !present,
                    }
            });
        agrees
            .then_some(())
            .ok_or_else(|| "the RDMA local address does not belong to the RDMA device".into())
    }
}

/// Requests sent and preparations refused, by the names v5 reports.
#[derive(Clone, Copy, Default)]
pub(super) struct Stats {
    transferred: u64,
    bytes_assumed: u64,
    declined_over_http: u64,
    declined_failed: u64,
    request_failed: u64,
    protocol_error: u64,
    timed_out: u64,
    unavailable: u64,
    below_threshold: u64,
    oversize: u64,
    fallback: u64,
    prepare_failed: u64,
}

impl Stats {
    fn fields(&mut self) -> [&mut u64; 12] {
        [
            &mut self.transferred,
            &mut self.bytes_assumed,
            &mut self.declined_over_http,
            &mut self.declined_failed,
            &mut self.request_failed,
            &mut self.protocol_error,
            &mut self.timed_out,
            &mut self.unavailable,
            &mut self.below_threshold,
            &mut self.oversize,
            &mut self.fallback,
            &mut self.prepare_failed,
        ]
    }

    pub(super) fn add(&mut self, mut other: Self) {
        for (total, value) in self.fields().into_iter().zip(other.fields()) {
            *total += *value;
        }
    }

    /// Each request over RDMA has one of these ends.
    fn sent(&self) -> u64 {
        let declined = self.declined_over_http + self.declined_failed;
        let failed = self.request_failed + self.protocol_error + self.timed_out;
        self.transferred + declined + failed
    }

    fn summary(&self) -> String {
        format!(
            "rdmaTransferred={} (bytesAssumed={}), rdmaDeclined={}, rdmaHttpError={}, rdmaProtocolError={}, rdmaTimedOut={}, httpRdmaUnavailable={}, httpBelowThreshold={}, httpOversize={}, httpFallback={}, prepareFailed={}",
            self.transferred,
            self.bytes_assumed,
            self.declined_over_http + self.declined_failed,
            self.request_failed,
            self.protocol_error,
            self.timed_out,
            self.unavailable,
            self.below_threshold,
            self.oversize,
            self.fallback,
            self.prepare_failed
        )
    }
}

/// The NIC Pool columns of one `nic` row.
#[derive(Clone, Copy, Default)]
pub(super) struct Pool {
    pub created: u64,
    pub hits: u64,
    pub exhausted: u64,
    pub prewarmed: u64,
}

/// The device behind one NIC, for the plan columns.
pub(super) struct Device {
    pub name: String,
    pub port: u32,
    pub gid: u32,
    /// As the open device reports it.
    mtu: Option<u32>,
}

pub(super) use fabric::quarantined;

/// RDMA state shared by every lane of a step.
pub(super) struct Shared {
    settings: Settings,
    pub(super) devices: Vec<Option<Device>>,
    // Lanes clone the handle when they start. Taking it here ends the step.
    fabric: Mutex<Option<Arc<fabric::Fabric>>>,
    pools: OnceLock<Vec<Pool>>,
    stats: Vec<Mutex<Stats>>,
    available: bool,
    refused: OnceLock<&'static str>,
}

impl Shared {
    /// Open every selected device and register the buffers. No object
    /// request may be sent before this succeeds.
    pub(super) fn admit(
        settings: Settings,
        group: &Group,
        inventory: &spt_nic::Inventory,
        plan: &spt_nic::Plan,
        permits: usize,
        payloads: &Payloads,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, Box<(Settings, Refused)>> {
        let demand = settings.demand("step", permits, payloads);
        match fabric::Fabric::open(&settings, group, inventory, plan, &demand, stop) {
            Ok(fabric) => {
                let mtu = |nic| fabric.active_mtu(nic);
                let mut shared = Self::new(settings, plan.nic_set.len());
                if fabric.shortfall() {
                    shared.settings.notes.push(
                        "RDMA pool shortfall accepted, operations wait for a free buffer".into(),
                    );
                }
                shared.devices = plan
                    .nic_set
                    .iter()
                    .enumerate()
                    .map(|(nic, name)| {
                        plan.selected_gid(inventory, name).map(|gid| Device {
                            name: gid.device.clone(),
                            port: gid.port,
                            gid: gid.index,
                            mtu: mtu(nic),
                        })
                    })
                    .collect();
                shared.available = true;
                shared.fabric = Mutex::new(Some(Arc::new(fabric)));
                Ok(shared)
            }
            Err(refused) => Err(Box::new((settings, refused))),
        }
    }

    /// Payloads use HTTP for the whole step, counted as unavailable.
    pub(super) fn unavailable(mut settings: Settings, nics: usize, reason: &str) -> Self {
        settings
            .notes
            .push(format!("RDMA unavailable, using HTTP: {reason}"));
        Self::new(settings, nics)
    }

    /// Admission created a DC target on every NIC. Replace what the plan
    /// could only assume about the devices.
    pub(super) fn observe(&self, inventory: &spt_nic::Inventory, plan: &mut spt_nic::Plan) {
        let mut inventory = inventory.clone();
        for device in self.devices.iter().flatten() {
            let known = inventory.rdma_devices.iter_mut();
            for entry in known.filter(|entry| entry.name == device.name) {
                entry.dc_supported = Some(true);
                entry.active_mtu = device.mtu;
            }
        }
        plan.refresh_devices(&inventory);
    }

    fn new(settings: Settings, nics: usize) -> Self {
        Self {
            settings,
            devices: (0..nics).map(|_| None).collect(),
            fabric: Mutex::new(None),
            pools: OnceLock::new(),
            stats: (0..nics).map(|_| Mutex::default()).collect(),
            available: false,
            refused: OnceLock::new(),
        }
    }

    pub(super) fn flush(&self, nic: usize, stats: Stats) {
        self.stats[nic].lock().unwrap().add(stats);
    }

    /// End the step's use of the devices, after its last lane. Counts stay
    /// readable. A failed release leaves this process unable to use RDMA.
    pub(super) fn release(&self) -> Result<(), String> {
        let Some(fabric) = self.fabric.lock().unwrap().take() else {
            return Ok(());
        };
        let pools = (0..self.stats.len())
            .map(|nic| fabric.pool(nic).filter(|_| self.settings.reuse))
            .map(Option::unwrap_or_default)
            .collect();
        let _ = self.pools.set(pools);
        Arc::into_inner(fabric)
            .ok_or("RDMA resources still in use")?
            .close()
            .map_err(str::to_owned)
    }

    pub(super) fn pool(&self, nic: usize) -> Pool {
        self.pools
            .get()
            .and_then(|pools| pools.get(nic))
            .copied()
            .unwrap_or_default()
    }

    /// The counts of the step, by the names that v5 gives them in its results.
    pub(super) fn counted(&self) -> DriverStats {
        let mut all = Stats::default();
        let mut pool = Pool::default();
        for nic in 0..self.stats.len() {
            all.add(*self.stats[nic].lock().unwrap());
            let one = self.pool(nic);
            pool.created += one.created;
            pool.hits += one.hits;
            pool.exhausted += one.exhausted;
        }
        let counters = [
            ("rdma_requests_sent", all.sent()),
            ("rdma_transferred", all.transferred),
            ("rdma_bytes_assumed", all.bytes_assumed),
            ("rdma_declined_served_over_http", all.declined_over_http),
            ("rdma_declined_failed", all.declined_failed),
            ("rdma_request_failed", all.request_failed),
            ("rdma_protocol_error", all.protocol_error),
            ("rdma_timed_out", all.timed_out),
            ("http_rdma_unavailable", all.unavailable),
            ("http_below_threshold", all.below_threshold),
            ("http_oversize", all.oversize),
            ("http_fallback", all.fallback),
            ("prepare_failed", all.prepare_failed),
            ("registrations_pooled", pool.created),
            ("pool_hits", pool.hits),
            ("pool_exhausted", pool.exhausted),
        ];
        let gauges = [
            ("drivers", 1),
            ("transport_available", u64::from(self.available)),
        ];
        let named = |(name, count): (&str, u64)| (name.to_owned(), count);
        DriverStats {
            driver: "s3-rdma".into(),
            counters: counters.map(named).into(),
            gauges: gauges.map(named).into(),
            ..DriverStats::default()
        }
    }

    /// One line per NIC, then the step's total and any degraded behavior.
    pub(super) fn report<'a>(&self, names: impl Iterator<Item = &'a str>) -> Vec<String> {
        let state = if self.available {
            "available"
        } else {
            "unavailable"
        };
        let mut total = Stats::default();
        let mut lines = Vec::new();
        for (nic, name) in names.enumerate() {
            let stats = *self.stats[nic].lock().unwrap();
            let pool = self.pool(nic);
            lines.push(format!(
                "nic={name}: RDMA data path summary (transport {state}): {}, poolCreated={}, poolHits={}, poolExhausted={}, poolPrewarmed={}",
                stats.summary(), pool.created, pool.hits, pool.exhausted, pool.prewarmed
            ));
            total.add(stats);
        }
        lines.push(format!(
            "RDMA data path summary (transport {state}): {}",
            total.summary()
        ));
        lines.extend(self.settings.notes.iter().cloned());
        if let Some(reason) = self.refused.get() {
            lines.push(format!(
                "RDMA preparation failed ({reason}), {}",
                if self.settings.fallback {
                    "using HTTP"
                } else {
                    "the operation failed"
                }
            ));
        }
        lines
    }
}

/// How the current operation's payload travels.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Way {
    /// A request without an object payload.
    #[default]
    Bodyless,
    Rdma,
    Unavailable,
    BelowThreshold,
    Oversize,
    Fallback,
}

/// The payload that a settled operation moved, for its path's row.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Moved {
    #[default]
    None,
    Rdma,
    Http,
}

/// One lane's RDMA state. Never shared, like its connections.
pub(super) struct LaneState {
    fabric: Option<Arc<fabric::Fabric>>,
    offer: Option<fabric::Transfer>,
    // The pool may have counted a request whose attempt has not ended yet.
    asked: bool,
    // The buffer of this offer no longer has its old content.
    altered: bool,
    // Reported once the operation is claimed, never for a withdrawn one.
    refused: Option<&'static str>,
    way: Way,
    pub(super) moved: Moved,
    stats: Vec<Stats>,
}

impl LaneState {
    pub(super) fn new(shared: &Shared) -> Self {
        Self {
            fabric: shared.fabric.lock().unwrap().clone(),
            offer: None,
            asked: false,
            altered: false,
            refused: None,
            way: Way::default(),
            moved: Moved::default(),
            stats: vec![Stats::default(); shared.stats.len()],
        }
    }

    pub(super) fn flush(&mut self, shared: &Shared) {
        for (nic, stats) in self.stats.iter_mut().enumerate() {
            shared.flush(nic, std::mem::take(stats));
        }
    }

    /// Choose the payload's way and, for RDMA, fill a registered buffer.
    /// Nothing has been sent. Returns whether the wait or copy may have
    /// outlived the reserved connection. A read that is `judged` must not
    /// find old content in its buffer.
    pub(super) async fn prepare(
        &mut self,
        shared: &Shared,
        nic: usize,
        op: OpType,
        size: usize,
        body: Option<&[u8]>,
        judged: bool,
    ) -> Result<bool, Failure> {
        self.moved = Moved::None;
        self.way = match op {
            OpType::Create | OpType::Read => match &self.fabric {
                None => Way::Unavailable,
                Some(_) if (size as u64) < shared.settings.threshold => Way::BelowThreshold,
                Some(_) if size as u64 > LARGEST => Way::Oversize,
                Some(_) => Way::Rdma,
            },
            _ => Way::Bodyless,
        };
        if self.way != Way::Rdma {
            return Ok(false);
        }
        let fabric = self.fabric.as_ref().unwrap();
        self.asked = true;
        match fabric.offer(nic, body, size as u32).await {
            Ok(mut offer) => {
                self.altered = judged && op == OpType::Read;
                if self.altered {
                    offer.invalidate();
                }
                self.offer = Some(offer);
            }
            Err(reason) => {
                self.refused = Some(reason);
                if quarantined() {
                    return Err(fatal(reason));
                }
                if !shared.settings.fallback {
                    return Err(Failure::Storage);
                }
                self.way = Way::Fallback;
            }
        }
        Ok(true)
    }

    /// A claimed operation failed because it had no buffer.
    pub(super) fn unprepared(&mut self, shared: &Shared, nic: usize) {
        self.stats[nic].prepare_failed += 1;
        self.explain(shared);
    }

    fn explain(&mut self, shared: &Shared) {
        if let Some(reason) = self.refused.take() {
            shared.refused.get_or_init(|| reason);
        }
    }

    /// Whether the pool has counted a request for a buffer since the last call.
    /// The attempt that wanted it has to count then too.
    pub(super) fn take_asked(&mut self) -> bool {
        std::mem::take(&mut self.asked)
    }

    /// The path's connection failed before the token was sent.
    pub(super) fn withdraw(&mut self, shared: &Shared, nic: usize) -> Result<(), Failure> {
        let (Some(fabric), Some(offer)) = (&self.fabric, self.offer.take()) else {
            return Ok(());
        };
        fabric
            .withdraw(nic, offer, shared.settings.reuse && !self.altered)
            .map_err(fatal)
    }

    /// Send a prepared offer, or `None` when this operation uses HTTP.
    pub(super) async fn send(
        &mut self,
        shared: &Shared,
        nic: usize,
        client: &mut Client,
        object: Object<'_>,
        judge: &mut impl Judge,
    ) -> Option<Result<u64, (Failure, RequestError)>> {
        let stats = &mut self.stats[nic];
        match self.way {
            Way::Bodyless | Way::Rdma => {}
            Way::Unavailable => stats.unavailable += 1,
            Way::BelowThreshold => stats.below_threshold += 1,
            Way::Oversize => stats.oversize += 1,
            Way::Fallback => {
                stats.fallback += 1;
                self.explain(shared);
            }
        }
        let stats = &mut self.stats[nic];
        if self.way != Way::Bodyless {
            self.moved = Moved::Http;
        }
        let offer = self.offer.take()?;
        let fabric = self.fabric.as_ref()?;
        let outcome = fabric
            .send(nic, offer, client, object, &shared.settings, judge)
            .await;
        Some(match outcome {
            fabric::Outcome::Transferred { bytes, assumed } => {
                stats.transferred += 1;
                stats.bytes_assumed += u64::from(assumed);
                self.moved = Moved::Rdma;
                Ok(bytes)
            }
            fabric::Outcome::OverHttp { bytes } => {
                stats.declined_over_http += 1;
                Ok(bytes)
            }
            fabric::Outcome::Failed(reason) => {
                *match reason {
                    RequestError::RdmaDeclined => &mut stats.declined_failed,
                    RequestError::RdmaProtocol => &mut stats.protocol_error,
                    RequestError::RdmaTimeout => &mut stats.timed_out,
                    _ => &mut stats.request_failed,
                } += 1;
                Err((Failure::Storage, reason))
            }
            fabric::Outcome::Fatal(reason) => Err((fatal(reason), RequestError::Transport)),
        })
    }
}

#[cfg(all(
    feature = "rdma",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod fabric {
    use super::{
        Client, Duration, Group, Judge, Object, Pages, Pool, Refused, Request, RequestError,
        Settings,
    };
    use spt_driver_rdma::{self as native, Admission, Admitted, Engine, Policy as Warmup, Refusal};
    use spt_driver_s3::rdma::{Error, Policy, Receipt};

    pub use native::Transfer;

    pub fn quarantined() -> bool {
        native::quarantined()
    }

    pub struct Fabric(Admitted);

    pub enum Outcome {
        Transferred { bytes: u64, assumed: bool },
        OverHttp { bytes: u64 },
        Failed(RequestError),
        Fatal(&'static str),
    }

    impl Fabric {
        pub fn open(
            settings: &Settings,
            group: &Group,
            inventory: &spt_nic::Inventory,
            plan: &spt_nic::Plan,
            demand: &Request,
            stop: &dyn Fn() -> bool,
        ) -> Result<Self, Refused> {
            let pages = match settings.pages {
                Pages::Transparent => native::Pages::Transparent,
                Pages::Huge2MiB => native::Pages::Huge2MiB,
                Pages::Huge1GiB => native::Pages::Huge1GiB,
            };
            let engine =
                Engine::open_in(group, settings.budget, pages).map_err(|reason| Refused {
                    reason: reason.into(),
                    unavailable: false,
                })?;
            let step = Admission {
                inventory,
                plan,
                request: demand,
                index: 0,
                policy: Warmup {
                    warn: settings.warn,
                    prewarm: settings.reuse,
                },
            };
            engine.admit(step, stop).map(Self).map_err(|refusal| {
                let reason = refusal.reason();
                if let Refusal::Unavailable(_) = refusal {
                    return Refused::unavailable(reason.into());
                }
                let need = demand
                    .estimate(&plan.nic_set, pages.size())
                    .map_or(0, |d| d.required_budget_bytes);
                let memlock = match engine.memlock() {
                    u64::MAX => "unlimited".into(),
                    n => n.to_string(),
                };
                let budget = engine.budget().budget_bytes;
                Refused {
                    reason: format!(
                        "{reason} (buffers need {need} bytes, budget {budget}, memlock limit {memlock})"
                    ),
                    unavailable: false,
                }
            })
        }

        pub fn shortfall(&self) -> bool {
            self.0.shortfall()
        }

        pub fn active_mtu(&self, nic: usize) -> Option<u32> {
            self.0.active_mtu(nic)
        }

        pub fn pool(&self, nic: usize) -> Option<Pool> {
            let counts = self.0.counts(0, nic)?;
            Some(Pool {
                created: counts.created,
                hits: counts.hits,
                exhausted: counts.exhausted,
                prewarmed: counts.prewarmed,
            })
        }

        pub fn close(self) -> Result<(), &'static str> {
            self.0.close()
        }

        pub async fn offer(
            &self,
            nic: usize,
            body: Option<&[u8]>,
            size: u32,
        ) -> Result<Transfer, &'static str> {
            match body {
                Some(data) => self.0.put(0, nic, data).await,
                None => self.0.get(0, nic, size).await,
            }
        }

        pub fn withdraw(
            &self,
            nic: usize,
            offer: Transfer,
            reuse: bool,
        ) -> Result<(), &'static str> {
            if reuse {
                self.0.withdraw(0, nic, offer)
            } else {
                offer.discard()
            }
        }

        pub async fn send<J: Judge>(
            &self,
            nic: usize,
            offer: Transfer,
            client: &mut Client,
            object: Object<'_>,
            settings: &Settings,
            judge: &mut J,
        ) -> Outcome {
            let policy = Policy {
                fallback: settings.fallback,
                allow_missing_bytes_header: settings.allow_missing_bytes,
            };
            let reply = offer.send(client, object, policy, judge);
            let reply = match settings.timeout {
                Some(limit) => bounded(limit, reply).await,
                None => Some(reply.await),
            };
            let (receipt, completed) = match reply {
                Some(Ok(done)) => done,
                // An abandoned request retired its buffer and connection.
                None if quarantined() => return Outcome::Fatal(native::QUARANTINED),
                None => return Outcome::Failed(RequestError::RdmaTimeout),
                Some(Err(Error::Quarantined)) => return Outcome::Fatal(native::QUARANTINED),
                Some(Err(Error::Http(status))) => {
                    return Outcome::Failed(RequestError::Http(status));
                }
                Some(Err(Error::Declined)) => {
                    return Outcome::Failed(RequestError::RdmaDeclined);
                }
                Some(Err(Error::Protocol)) => {
                    return Outcome::Failed(RequestError::RdmaProtocol);
                }
                Some(Err(Error::Expression(what))) => {
                    return Outcome::Failed(RequestError::Expression(what));
                }
                Some(Err(Error::Transport | Error::InvalidPath)) => {
                    return Outcome::Failed(RequestError::Transport);
                }
            };
            // SAFETY: the final response was read completely. Under the
            // S3-RDMA reply contract the server sends it only after its last
            // access to the memory, or without any access when it declined
            // the offer. v5 reuses its buffers on this rule.
            let buffer = unsafe { completed.confirmed() };
            let filled = match receipt {
                Receipt::Transferred { bytes, .. } if J::CONTENT => {
                    judge.landed(&buffer.contents()[..bytes as usize])
                }
                _ => !J::CONTENT,
            };
            let returned = if settings.reuse && filled {
                self.0.reclaim(0, nic, buffer)
            } else {
                buffer.close()
            };
            // The object has moved. A failed cleanup then ends the step at
            // the next preparation or at its release, never this operation.
            if let Err(reason) = returned
                && !quarantined()
            {
                return Outcome::Fatal(reason);
            }
            match receipt {
                Receipt::Transferred { bytes, assumed } => Outcome::Transferred {
                    bytes: bytes.into(),
                    assumed,
                },
                Receipt::HttpFallback { bytes } => Outcome::OverHttp { bytes },
            }
        }
    }

    async fn bounded<F: Future>(limit: Duration, reply: F) -> Option<F::Output> {
        tokio::time::timeout(limit, reply).await.ok()
    }
}

/// Builds without the RDMA runtime refuse the step before this is used.
#[cfg(not(all(
    feature = "rdma",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
mod fabric {
    use super::{Client, Group, Judge, Object, Pool, Refused, Request, RequestError, Settings};

    pub enum Fabric {}
    pub enum Transfer {}

    impl Transfer {
        pub fn invalidate(&mut self) {
            match *self {}
        }
    }

    #[allow(dead_code)]
    pub enum Outcome {
        Transferred { bytes: u64, assumed: bool },
        OverHttp { bytes: u64 },
        Failed(RequestError),
        Fatal(&'static str),
    }

    pub fn quarantined() -> bool {
        false
    }

    impl Fabric {
        pub fn open(
            _: &Settings,
            _: &Group,
            _: &spt_nic::Inventory,
            _: &spt_nic::Plan,
            _: &Request,
            _: &dyn Fn() -> bool,
        ) -> Result<Self, Refused> {
            Err(Refused {
                reason: "this build has no RDMA support".into(),
                unavailable: false,
            })
        }
        pub fn shortfall(&self) -> bool {
            match *self {}
        }
        pub fn active_mtu(&self, _: usize) -> Option<u32> {
            match *self {}
        }
        pub fn pool(&self, _: usize) -> Option<Pool> {
            match *self {}
        }
        pub fn close(self) -> Result<(), &'static str> {
            match self {}
        }
        pub async fn offer(
            &self,
            _: usize,
            _: Option<&[u8]>,
            _: u32,
        ) -> Result<Transfer, &'static str> {
            match *self {}
        }
        pub fn withdraw(&self, _: usize, _: Transfer, _: bool) -> Result<(), &'static str> {
            match *self {}
        }
        pub async fn send(
            &self,
            _: usize,
            _: Transfer,
            _: &mut Client,
            _: Object<'_>,
            _: &Settings,
            _: &mut impl Judge,
        ) -> Outcome {
            match *self {}
        }
    }
}
