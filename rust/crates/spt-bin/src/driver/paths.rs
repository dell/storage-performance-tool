//! Resolved HTTP paths. Bucket administration stays on the control route.
//! Each lane owns one permit and all of its socket and payload state.
use super::*;
use spt_engine::Limits;
use std::{net::Ipv4Addr, sync::atomic::AtomicUsize};

mod backoff;
pub(crate) mod evidence;
mod lane;
mod rdma;

pub(crate) struct Selection {
    interfaces: Vec<String>,
    endpoints: Vec<String>,
    clients: Vec<ClientConfig>,
    rdma: Option<rdma::Settings>,
}

/// Registered memory or a device handle could not be returned.
pub(crate) const CLEANUP: &str =
    "RDMA cleanup failed, this process cannot use RDMA again. Restart it.";

/// What a worker's evidence has to agree with.
pub(crate) struct Planned {
    pub endpoints: std::collections::HashMap<String, u16>,
    pub rdma: bool,
}

/// What a driver has to know about the step before it can admit its NICs.
pub(crate) struct Work<'a> {
    pub op: OpType,
    /// Absent for a participant without any items of its own.
    pub items: Option<&'a Items>,
    pub limits: &'a mut Limits,
    pub stop: &'a dyn Fn() -> bool,
}

pub(crate) struct Paths {
    rdma: Option<rdma::Shared>,
    nics: Vec<Nic>,
    routes: Vec<Route>,
    next_nic: AtomicUsize,
    failing: AtomicUsize,
    throttled: bool,
    warnings: Vec<&'static str>,
}

struct Nic {
    name: String,
    source: Ipv4Addr,
    numa: Option<u32>,
    port: Option<String>,
    share: Option<usize>,
    first: usize,
    count: usize,
    next_path: AtomicUsize,
}

struct Route {
    nic: usize,
    endpoint: String,
    address: Ipv4Addr,
    client: ClientConfig,
    gate: Mutex<backoff::Backoff>,
    totals: Mutex<evidence::Counts>,
}

pub(crate) fn requested(v: &Value) -> bool {
    nic_set(v) || spt_core::uses_rdma(v)
}

pub(crate) fn nic_set(v: &Value) -> bool {
    v["storage"]["net"]["interfaces"]
        .as_array()
        .is_some_and(|a| !spt_core::empty_interface_list(a))
}

impl Selection {
    pub(super) fn planned(&self) -> Planned {
        let ports = self.clients.iter().map(|c| c.port());
        Planned {
            endpoints: self.endpoints.iter().cloned().zip(ports).collect(),
            rdma: self.rdma.is_some(),
        }
    }

    pub(super) fn parse(v: &Value) -> Result<Self, String> {
        let net = &v["storage"]["net"];
        let device = &v["storage"]["rdma"];
        if net["transport"] != "epoll" {
            return Err("NIC Sets and RDMA require epoll".into());
        }
        let nic_set = nic_set(v);
        if nic_set && (device["device"] != "auto" || device["localIp"] != "") {
            return Err(
                "a NIC Set cannot be combined with storage.rdma.device or storage.rdma.localIp"
                    .into(),
            );
        }
        let rdma = rdma::Settings::parse(v, nic_set)?;
        let interfaces = spt_cluster::step_interfaces(v)?;
        let mut settings = v.clone();
        let net = &mut settings["storage"]["net"];
        net["interfaces"] = serde_json::json!([]);
        net["node"]["slice"] = false.into();
        let endpoints: Vec<String> = serde_json::from_value(net["node"]["addrs"].take())
            .map_err(|_| "invalid storage endpoints")?;
        if endpoints.is_empty() {
            return Err("NIC Sets require storage endpoints".into());
        }
        let mut unique = std::collections::HashSet::new();
        let mut clients = Vec::with_capacity(endpoints.len());
        for endpoint in &endpoints {
            if !unique.insert(endpoint) {
                return Err("endpoint_duplicate: repeated storage endpoint".into());
            }
            if endpoint.matches(':').count() > 1 {
                return Err("NIC Sets require IPv4 endpoints".into());
            }
            settings["storage"]["net"]["node"]["addrs"] = serde_json::json!([endpoint]);
            clients.push(ClientConfig::from_config(&settings)?);
        }
        Ok(Self {
            interfaces,
            endpoints,
            clients,
            rdma,
        })
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn resolve(mut self, work: Work<'_>) -> Result<(ClientConfig, Arc<Paths>), String> {
        use spt_nic::linux;
        let single = self.rdma.as_ref().and_then(|rdma| rdma.single.clone());
        if let Some(single) = &single {
            self.interfaces = vec![single.interface(&self.endpoints[0], self.clients[0].port())?];
        }
        let inv = linux::inventory().map_err(|_| "cannot read Linux network inventory")?;
        let select = |rdma: bool| {
            let plan = spt_nic::plan(
                &inv,
                &self.interfaces,
                &self.endpoints,
                rdma,
                linux::resolve_ipv4,
            );
            if plan.ok && !plan.nic_set.is_empty() {
                return Ok(plan);
            }
            let codes = plan
                .failures
                .iter()
                .map(|f| f.code)
                .collect::<Vec<_>>()
                .join(", ");
            Err(format!(
                "NIC Set rejected ({codes}). Check spt nic-plan{} on the worker",
                if rdma { " --rdma" } else { "" }
            ))
        };
        let Work {
            op,
            items,
            limits,
            stop,
        } = work;
        let permits = limits.concurrency;
        let (plan, rdma) = match self.rdma.take() {
            None => (select(false)?, None),
            Some(settings) => {
                let admitted = match select(true) {
                    Ok(plan) => {
                        rdma::Shared::admit(settings, &inv, &plan, op, permits, items, stop)
                            .map(|shared| (plan, shared))
                    }
                    Err(reason) => Err((settings, reason)),
                };
                let (plan, shared) = match admitted {
                    Ok(ready) => ready,
                    // As in v5, only a run without a NIC Set may continue
                    // on HTTP when its device is unavailable.
                    // A failed cleanup or a stop is never that case.
                    Err((settings, reason))
                        if single.is_some()
                            && settings.fallback
                            && !rdma::quarantined()
                            && !stop() =>
                    {
                        let plan = select(false)?;
                        let nics = plan.nic_set.len();
                        let shared = rdma::Shared::unavailable(settings, nics, &reason);
                        (plan, shared)
                    }
                    Err((_, reason)) => return Err(format!("RDMA admission failed: {reason}")),
                };
                (plan, Some(shared))
            }
        };
        // Admission created a DC target on every NIC.
        let proven = rdma.as_ref().is_some_and(rdma::Shared::available);
        let warnings = plan.warnings.iter().map(|f| f.code);
        let warnings = warnings.filter(|code| !(proven && *code == "rdma_dc_unknown"));
        let warnings = warnings.collect();
        let n = plan.nic_set.len();
        // Round-robin lane ordinals visit the first N shards before
        // returning to a NIC. Keep dedicated groups disjoint.
        limits.shards = shards(limits.concurrency, limits.shards, n)?;
        let mut nics = Vec::with_capacity(n);
        let mut routes = Vec::new();
        for (i, name) in plan.nic_set.iter().enumerate() {
            let source = plan
                .nics
                .iter()
                .find(|p| p.name == *name)
                .and_then(|p| p.address)
                .ok_or("missing NIC source")?;
            let first = routes.len();
            for path in plan
                .groups
                .iter()
                .flat_map(|g| &g.paths)
                .filter(|p| p.nic == *name)
            {
                let (endpoint, cfg) = plan
                    .endpoints
                    .iter()
                    .zip(&self.clients)
                    .find(|(e, _)| e.endpoint == path.endpoint)
                    .ok_or("unknown NIC endpoint")?;
                let address = endpoint.address.ok_or("missing NIC destination")?;
                let client = cfg.clone().bind_ipv4(name, source, address)?;
                routes.push(Route {
                    nic: i,
                    endpoint: path.endpoint.clone(),
                    address,
                    client,
                    gate: Mutex::default(),
                    totals: Mutex::default(),
                });
            }
            if first == routes.len() {
                return Err("selected NIC has no paths".into());
            }
            nics.push(Nic {
                name: name.clone(),
                source,
                numa: inv
                    .nics
                    .iter()
                    .find(|nic| nic.name == *name)
                    .and_then(|nic| nic.numa_node),
                port: plan
                    .ports
                    .iter()
                    .find(|port| port.nics.contains(name))
                    .map(|port| port.id.clone()),
                share: share(limits.concurrency, n, i),
                first,
                count: routes.len() - first,
                next_path: AtomicUsize::new(0),
            });
        }
        let control = self.clients[0]
            .clone()
            .control_ipv4(plan.endpoints[0].address.ok_or("missing NIC destination")?);
        Ok((
            control,
            Arc::new(Paths {
                rdma,
                nics,
                routes,
                next_nic: AtomicUsize::new(0),
                failing: AtomicUsize::new(0),
                throttled: limits.rate > 0.0,
                warnings,
            }),
        ))
    }

    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )))]
    pub(super) fn resolve(self, _: Work<'_>) -> Result<(ClientConfig, Arc<Paths>), String> {
        let _ = (self.interfaces, self.endpoints, self.clients, self.rdma);
        Err("NIC Sets and RDMA require Linux x86-64 or arm64".into())
    }
}

impl Paths {
    /// Return the registered memory and device handles once every lane has
    /// ended. A failure must not be reported as a clean step.
    pub(crate) fn release(&self) -> Result<(), String> {
        match self.rdma.as_ref().map(rdma::Shared::release) {
            Some(Err(_)) => Err(CLEANUP.into()),
            _ => Ok(()),
        }
    }
}

#[cfg(any(
    test,
    all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )
))]
fn shards(p: usize, threads: usize, n: usize) -> Result<usize, String> {
    let total = if p < n { p } else { threads.min(p / n) * n };
    if total > 256 {
        return Err("NIC Set exceeds the native worker thread limit".into());
    }
    Ok(total)
}

#[cfg(any(
    test,
    all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )
))]
fn share(p: usize, n: usize, i: usize) -> Option<usize> {
    (p >= n).then_some(p / n + usize::from(i < p % n))
}

pub(crate) struct Bound {
    pub step: Arc<Step>,
    pub paths: Arc<Paths>,
    pub shards: usize,
}

impl Workload for Bound {
    type Client = lane::Lane;
    fn connect(&self, shard: usize, lane: usize) -> Result<Self::Client, String> {
        Ok(lane::Lane::new(self, lane * self.shards + shard))
    }
    fn record(&self, shard: usize, duration: u64, result: Option<&Sample>) {
        self.step.record(shard, duration, result);
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        self.step.byte_progress()
    }
    fn tick(&self, in_flight: u64, exhausted: bool) -> Result<(), String> {
        self.step.tick(in_flight, exhausted)
    }
    fn close_window(&self, stop: Stop, in_flight: u64) {
        self.step.close_window(stop, in_flight)
    }
}
