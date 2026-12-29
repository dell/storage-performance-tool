//! `s3-rdma` payloads on the bound paths. Each request still travels over
//! its path's HTTP connection, but carries a token instead of the object.
use super::*;
use spt_nic::pool::{Kind, Operation, Request, Sizes, Step as Demand, Summary, Workload as Driver};

/// Largest payload that one registered buffer can hold.
const LARGEST: u64 = 1 << 30;

/// Where a run without a NIC Set finds its single RDMA interface.
#[derive(Clone)]
pub(super) enum Single {
    /// The address that the host routes toward the first endpoint.
    Routed,
    Named(String),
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
    threshold: u64,
    pub(super) fallback: bool,
    allow_missing_bytes: bool,
    reuse: bool,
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
        let number = |key: &str| {
            rdma[key]
                .as_u64()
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
        let single = if nic_set {
            None
        } else if !matches!(device, "" | "auto") {
            Some(Single::Named(device.into()))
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
        Ok(Some(Self {
            threshold: number("thresholdBytes")?,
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
    fn demand(&self, id: &str, op: OpType, permits: usize, items: &Items) -> Request {
        Request {
            steps: vec![Demand {
                id: id.into(),
                drivers: vec![Driver {
                    concurrency: permits as u32,
                    threshold_bytes: self.threshold,
                    multipart_objects: 0,
                    multipart_parts: 0,
                    operations: vec![Operation {
                        kind: match op {
                            OpType::Create => Kind::Create,
                            OpType::Read => Kind::Read,
                            _ => Kind::Other,
                        },
                        part_bytes: 0,
                        ranged: false,
                        sizes: Sizes {
                            listed: Some(Summary::listed("step items", items.sizes())),
                            ..Sizes::default()
                        },
                    }],
                }],
            }],
        }
    }
}

impl Single {
    /// Loopback and unresolved addresses never carry RDMA. Connecting a UDP
    /// socket only looks up the route, no packet is sent.
    pub(super) fn interface(&self, endpoint: &str, port: u16) -> Result<String, String> {
        match self {
            Self::Named(name) => Ok(name.clone()),
            Self::Routed => {
                let host = endpoint.split_once(':').map_or(endpoint, |(host, _)| host);
                spt_nic::linux::resolve_ipv4(host)
                    .and_then(|address| {
                        let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
                        socket.connect((address, port.max(1))).ok()?;
                        match socket.local_addr().ok()?.ip() {
                            std::net::IpAddr::V4(ip) if !ip.is_loopback() => Some(ip.to_string()),
                            _ => None,
                        }
                    })
                    .ok_or_else(|| {
                        "cannot select an RDMA interface for the storage endpoint, use --interfaces"
                            .into()
                    })
            }
        }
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
        inventory: &spt_nic::Inventory,
        plan: &spt_nic::Plan,
        op: OpType,
        permits: usize,
        items: Option<&Items>,
        stop: &dyn Fn() -> bool,
    ) -> Result<Self, (Settings, String)> {
        // A participant without items still proves that its devices open.
        let demand = match items {
            Some(items) => settings.demand("step", op, permits, items),
            None => Request {
                steps: vec![Demand {
                    id: "step".into(),
                    drivers: Vec::new(),
                }],
            },
        };
        match fabric::Fabric::open(&settings, inventory, plan, &demand, stop) {
            Ok(fabric) => {
                let mut shared = Self::new(settings, plan.nic_set.len());
                if fabric.shortfall() {
                    shared.settings.notes.push(
                        "RDMA pool shortfall accepted, operations wait for a free buffer".into(),
                    );
                }
                shared.devices = plan
                    .nic_set
                    .iter()
                    .map(|name| {
                        plan.selected_gid(inventory, name).map(|gid| Device {
                            name: gid.device.clone(),
                            port: gid.port,
                            gid: gid.index,
                        })
                    })
                    .collect();
                shared.available = true;
                shared.fabric = Mutex::new(Some(Arc::new(fabric)));
                Ok(shared)
            }
            Err(reason) => Err((settings, reason)),
        }
    }

    /// Payloads use HTTP for the whole step, counted as unavailable.
    pub(super) fn unavailable(mut settings: Settings, nics: usize, reason: &str) -> Self {
        settings
            .notes
            .push(format!("RDMA unavailable, using HTTP: {reason}"));
        Self::new(settings, nics)
    }

    pub(super) fn available(&self) -> bool {
        self.available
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
    way: Way,
    pub(super) moved: Moved,
    stats: Vec<Stats>,
}

impl LaneState {
    pub(super) fn new(shared: &Shared) -> Self {
        Self {
            fabric: shared.fabric.lock().unwrap().clone(),
            offer: None,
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
    /// outlived the reserved connection.
    pub(super) async fn prepare(
        &mut self,
        shared: &Shared,
        nic: usize,
        op: OpType,
        size: usize,
        body: Option<&[u8]>,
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
        match fabric.offer(nic, body, size as u32).await {
            Ok(offer) => self.offer = Some(offer),
            Err(reason) => {
                if quarantined() {
                    return Err(Failure::Fatal(reason.into()));
                }
                shared.refused.get_or_init(|| reason);
                if !shared.settings.fallback {
                    return Err(Failure::Storage);
                }
                self.way = Way::Fallback;
            }
        }
        Ok(true)
    }

    /// A claimed operation failed because it had no buffer.
    pub(super) fn unprepared(&mut self, nic: usize) {
        self.stats[nic].prepare_failed += 1;
    }

    /// The path's connection failed before the token was sent.
    pub(super) fn withdraw(&mut self, shared: &Shared, nic: usize) -> Result<(), Failure> {
        let (Some(fabric), Some(offer)) = (&self.fabric, self.offer.take()) else {
            return Ok(());
        };
        fabric
            .withdraw(nic, offer, shared.settings.reuse)
            .map_err(|reason| Failure::Fatal(reason.into()))
    }

    /// Send a prepared offer, or `None` when this operation uses HTTP.
    pub(super) async fn send(
        &mut self,
        shared: &Shared,
        nic: usize,
        client: &mut Client,
        path: &str,
    ) -> Option<Result<u64, (Failure, RequestError)>> {
        let stats = &mut self.stats[nic];
        match self.way {
            Way::Bodyless | Way::Rdma => {}
            Way::Unavailable => stats.unavailable += 1,
            Way::BelowThreshold => stats.below_threshold += 1,
            Way::Oversize => stats.oversize += 1,
            Way::Fallback => stats.fallback += 1,
        }
        if self.way != Way::Bodyless {
            self.moved = Moved::Http;
        }
        let offer = self.offer.take()?;
        let fabric = self.fabric.as_ref()?;
        let outcome = fabric
            .send(nic, offer, client, path, &shared.settings)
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
            fabric::Outcome::Fatal(reason) => {
                Err((Failure::Fatal(reason.into()), RequestError::Transport))
            }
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
    use super::{Client, Duration, Pages, Pool, Request, RequestError, Settings};
    use spt_driver_rdma::{self as native, Admission, Admitted, Engine, Policy as Warmup};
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
            inventory: &spt_nic::Inventory,
            plan: &spt_nic::Plan,
            demand: &Request,
            stop: &dyn Fn() -> bool,
        ) -> Result<Self, String> {
            let pages = match settings.pages {
                Pages::Transparent => native::Pages::Transparent,
                Pages::Huge2MiB => native::Pages::Huge2MiB,
                Pages::Huge1GiB => native::Pages::Huge1GiB,
            };
            let engine = Engine::open(settings.budget, pages)?;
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
            engine.admit(step, stop).map(Self).map_err(|reason| {
                let need = demand
                    .estimate(&plan.nic_set, pages.size())
                    .map_or(0, |d| d.required_budget_bytes);
                format!(
                    "{reason} (buffers need {need} bytes, budget {}, memlock limit {})",
                    engine.budget().budget_bytes,
                    match engine.memlock() {
                        u64::MAX => "unlimited".into(),
                        n => n.to_string(),
                    }
                )
            })
        }

        pub fn shortfall(&self) -> bool {
            self.0.shortfall()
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
                drop(offer);
                Ok(())
            }
        }

        pub async fn send(
            &self,
            nic: usize,
            offer: Transfer,
            client: &mut Client,
            path: &str,
            settings: &Settings,
        ) -> Outcome {
            let policy = Policy {
                fallback: settings.fallback,
                allow_missing_bytes_header: settings.allow_missing_bytes,
            };
            let reply = offer.send(client, path, policy);
            let reply = match settings.timeout {
                Some(limit) => bounded(limit, reply).await,
                None => Some(reply.await),
            };
            let (receipt, completed) = match reply {
                Some(Ok(done)) => done,
                // An abandoned request retired its buffer and connection.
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
                Some(Err(Error::Transport | Error::InvalidPath)) => {
                    return Outcome::Failed(RequestError::Transport);
                }
            };
            let returned = if settings.reuse {
                // SAFETY: the final response was read completely. Under the
                // S3-RDMA reply contract the server sends it only after its
                // last access to the memory, or without any access when it
                // declined the offer. v5 reuses its buffers on this rule.
                unsafe { self.0.recycle(0, nic, completed) }
            } else {
                completed.close()
            };
            if let Err(reason) = returned {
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
    use super::{Client, Pool, Request, RequestError, Settings};

    pub enum Fabric {}
    pub enum Transfer {}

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
            _: &spt_nic::Inventory,
            _: &spt_nic::Plan,
            _: &Request,
            _: &dyn Fn() -> bool,
        ) -> Result<Self, String> {
            Err("this build has no RDMA support".into())
        }
        pub fn shortfall(&self) -> bool {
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
            _: &str,
            _: &Settings,
        ) -> Outcome {
            match *self {}
        }
    }
}
