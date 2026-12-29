//! Resolved HTTP paths. Bucket administration stays on the control route.
//! Each lane owns one permit and all of its socket and payload state.
use super::*;
use spt_engine::Limits;
use std::{net::Ipv4Addr, sync::atomic::AtomicUsize};

mod backoff;
pub(crate) mod evidence;
mod lane;

pub(crate) struct Selection {
    interfaces: Vec<String>,
    endpoints: Vec<String>,
    clients: Vec<ClientConfig>,
}

pub(crate) struct Paths {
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
    endpoint: String,
    address: Ipv4Addr,
    client: ClientConfig,
    gate: Mutex<backoff::Backoff>,
    totals: Mutex<evidence::Counts>,
}

pub(crate) fn requested(v: &Value) -> bool {
    v["storage"]["net"]["interfaces"]
        .as_array()
        .is_some_and(|a| !spt_core::empty_interface_list(a))
}

impl Selection {
    pub(super) fn endpoints(&self) -> impl Iterator<Item = (String, u16)> + '_ {
        self.endpoints
            .iter()
            .cloned()
            .zip(self.clients.iter().map(|c| c.port()))
    }

    pub(super) fn parse(v: &Value) -> Result<Self, String> {
        let net = &v["storage"]["net"];
        let rdma = &v["storage"]["rdma"];
        if net["transport"] != "epoll" || rdma["device"] != "auto" || rdma["localIp"] != "" {
            return Err("NIC Sets require epoll and no explicit RDMA device or local IP".into());
        }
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
        })
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(super) fn resolve(self, limits: &mut Limits) -> Result<(ClientConfig, Arc<Paths>), String> {
        use spt_nic::linux;
        let inv = linux::inventory().map_err(|_| "cannot read Linux network inventory")?;
        let plan = spt_nic::plan(
            &inv,
            &self.interfaces,
            &self.endpoints,
            false,
            linux::resolve_ipv4,
        );
        if !plan.ok || plan.nic_set.is_empty() {
            let codes = plan
                .failures
                .iter()
                .map(|f| f.code)
                .collect::<Vec<_>>()
                .join(", ");
            return Err(format!(
                "NIC Set rejected ({codes}). Check spt nic-plan on the worker"
            ));
        }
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
                nics,
                routes,
                next_nic: AtomicUsize::new(0),
                failing: AtomicUsize::new(0),
                throttled: limits.rate > 0.0,
                warnings: plan.warnings.iter().map(|f| f.code).collect(),
            }),
        ))
    }

    #[cfg(not(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )))]
    pub(super) fn resolve(self, _: &mut Limits) -> Result<(ClientConfig, Arc<Paths>), String> {
        let _ = (self.interfaces, self.endpoints, self.clients);
        Err("NIC Sets require Linux x86-64 or arm64".into())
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

pub(crate) struct Work {
    pub step: Arc<Step>,
    pub paths: Arc<Paths>,
    pub shards: usize,
}

impl Workload for Work {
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
