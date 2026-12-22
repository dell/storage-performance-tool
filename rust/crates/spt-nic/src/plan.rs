use crate::{Inventory, Kind, Nic, Prefix, natural};
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    net::Ipv4Addr,
};

mod checks;
mod select;

impl Plan {
    /// Resolve only the selected address and GID. A worker must refuse
    /// a missing selection instead of trying a different address or port.
    pub fn selected_gid<'a>(&self, inventory: &'a Inventory, name: &str) -> Option<&'a crate::Gid> {
        if !self.ok || !self.rdma {
            return None;
        }
        let choice = self
            .nics
            .iter()
            .find(|choice| choice.name == name && choice.used)?;
        let nic = inventory.nics.iter().find(|nic| nic.name == name)?;
        let device = inventory.device(nic)?;
        nic.gids.iter().find(|gid| {
            gid.device == device.name
                && gid.roce_v2
                && gid.port == 1
                && Some(gid.index) == choice.gid_index
                && Some(gid.address) == choice.address
        })
    }
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub interfaces: Vec<String>,
    pub mode: &'static str,
    pub rdma: bool,
    pub ok: bool,
    pub nic_set: Vec<String>,
    pub nics: Vec<PlannedNic>,
    pub endpoints: Vec<Endpoint>,
    pub ports: Vec<SharedPort>,
    pub groups: Vec<Group>,
    pub failures: Vec<Finding>,
    pub warnings: Vec<Finding>,
}

#[derive(Serialize, Debug)]
pub struct Finding {
    pub code: &'static str,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix: Option<&'static str>,
}

impl Finding {
    fn new(code: &'static str, text: impl Into<String>) -> Self {
        Self {
            code,
            text: text.into(),
            nic: None,
            endpoint: None,
            fix: None,
        }
    }
    fn nic(mut self, n: &str) -> Self {
        self.nic = Some(n.into());
        self
    }
    fn endpoint(mut self, e: &str) -> Self {
        self.endpoint = Some(e.into());
        self
    }
    fn fix(mut self, s: &'static str) -> Self {
        self.fix = Some(s);
        self
    }
}

#[derive(Serialize, Debug)]
pub struct Reason {
    pub code: &'static str,
    pub text: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub with: Option<String>,
}

impl Reason {
    fn new(code: &'static str, text: &'static str) -> Self {
        Self {
            code,
            text,
            with: None,
        }
    }
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct PlannedNic {
    pub name: String,
    pub used: bool,
    pub address: Option<Ipv4Addr>,
    pub gid_index: Option<u32>,
    pub serves: Vec<String>,
    pub paths: usize,
    pub reason: Option<Reason>,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Endpoint {
    pub endpoint: String,
    pub address: Option<Ipv4Addr>,
    pub candidates: Vec<String>,
    pub tier_speed_mbps: Option<u32>,
    pub kept: Vec<String>,
    pub reductions: Vec<Reduction>,
}

#[derive(Serialize, Debug)]
pub struct Reduction {
    pub nic: String,
    pub code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub with: Option<String>,
}

#[derive(Serialize, Debug)]
pub struct SharedPort {
    pub id: String,
    pub nics: Vec<String>,
}

#[derive(Serialize, Debug)]
pub struct Group {
    pub nics: Vec<String>,
    pub endpoints: Vec<String>,
    pub paths: Vec<Path>,
}

#[derive(Serialize, Debug)]
pub struct Path {
    pub nic: String,
    pub endpoint: String,
}

// v5 parses four decimal octets before consulting the resolver. Some
// libc resolvers would otherwise interpret leading zeroes as octal.
fn ipv4(text: &str) -> Option<Ipv4Addr> {
    let mut parts = text.split('.');
    let mut bytes = [0u8; 4];
    for octet in &mut bytes {
        let part = parts.next()?;
        if part.len() > 3 || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *octet = part.parse().ok()?;
    }
    parts.next().is_none().then(|| Ipv4Addr::from(bytes))
}

#[test]
fn padded_octets_are_decimal() {
    assert_eq!(ipv4("127.0.0.010"), Some(Ipv4Addr::new(127, 0, 0, 10)));
    for bad in ["127.0", "1.2.3.4.5", "256.0.0.0", "1.2.3.+4"] {
        assert!(ipv4(bad).is_none());
    }
}

struct Candidate<'a> {
    nic: &'a Nic,
    prefix: Option<Prefix>,
    gid: Option<u32>,
    serves: Vec<String>,
}

impl Candidate<'_> {
    fn on_link(&self, addr: Ipv4Addr) -> bool {
        self.prefix.is_some_and(|p| p.contains(addr))
    }
}

/// Select addresses once on the engine that will bind them. The resolver
/// receives hostnames only. List order and endpoint spelling are significant.
pub fn plan(
    inv: &Inventory,
    interfaces: &[String],
    endpoints: &[String],
    rdma: bool,
    resolve: impl FnMut(&str) -> Option<Ipv4Addr>,
) -> Plan {
    let interfaces: Vec<_> = interfaces.iter().map(|s| s.trim().to_owned()).collect();
    let auto = interfaces.iter().any(|s| s.eq_ignore_ascii_case("auto"));
    let mut plan = Plan {
        interfaces,
        mode: if auto { "auto" } else { "list" },
        rdma,
        ok: false,
        nic_set: vec![],
        nics: vec![],
        endpoints: vec![],
        ports: vec![],
        groups: vec![],
        failures: vec![],
        warnings: vec![],
    };
    let mut nics: Vec<_> = inv.nics.iter().collect();
    nics.sort_by(|a, b| natural(&a.name, &b.name));
    plan.resolve(endpoints, resolve);
    let mut reasons = HashMap::new();
    let candidates = if auto && plan.interfaces.len() != 1 {
        plan.failures.push(Finding::new(
            "auto_mixed",
            "auto must be the only interface entry",
        ));
        vec![]
    } else if auto {
        plan.auto(inv, &nics, &mut reasons)
    } else {
        plan.list(inv, &mut reasons)
    };
    let selected: Vec<_> = candidates
        .iter()
        .filter(|c| !auto || !c.serves.is_empty())
        .collect();
    plan.nic_set = selected.iter().map(|c| c.nic.name.clone()).collect();
    plan.check(inv, &selected);
    plan.pair();
    for nic in nics {
        if let Some(port) = &nic.port {
            if let Some(group) = plan.ports.iter_mut().find(|g| g.id == *port) {
                group.nics.push(nic.name.clone());
            } else {
                plan.ports.push(SharedPort {
                    id: port.clone(),
                    nics: vec![nic.name.clone()],
                });
            }
        }
        let candidate = candidates.iter().find(|c| c.nic.name == nic.name);
        plan.nics.push(PlannedNic {
            name: nic.name.clone(),
            used: plan.nic_set.contains(&nic.name),
            address: candidate.and_then(|c| c.prefix).map(|p| p.address),
            gid_index: candidate.and_then(|c| c.gid),
            serves: candidate.map(|c| c.serves.clone()).unwrap_or_default(),
            paths: plan
                .groups
                .iter()
                .flat_map(|g| &g.paths)
                .filter(|p| p.nic == nic.name)
                .count(),
            reason: reasons.remove(&nic.name),
        });
    }
    plan.ports.retain(|group| group.nics.len() > 1);
    plan.ok = plan.failures.is_empty();
    plan
}

impl Plan {
    fn resolve(
        &mut self,
        configured: &[String],
        mut resolve: impl FnMut(&str) -> Option<Ipv4Addr>,
    ) {
        let mut seen = HashSet::new();
        let mut duplicates = HashSet::new();
        let mut by_address = HashMap::new();
        for e in configured {
            if !seen.insert(e) {
                if duplicates.insert(e) {
                    self.failures.push(
                        Finding::new(
                            "endpoint_duplicate",
                            format!("endpoint {e} is given more than once"),
                        )
                        .endpoint(e)
                        .fix("remove the repeated endpoint"),
                    );
                }
                continue;
            }
            let text = e.trim();
            let (host, port) = match text.split_once(':') {
                Some((h, p)) if !p.contains(':') => (h, p.parse::<u16>().ok()),
                _ => (text, None),
            };
            let host = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            let address = if host.is_empty() || host.contains(':') {
                None
            } else {
                ipv4(host).or_else(|| resolve(host))
            };
            if let Some(addr) = address {
                let first = by_address.entry((addr, port)).or_insert(e);
                if *first != e {
                    self.warnings.push(
                        Finding::new(
                            "endpoint_same_address",
                            format!(
                                "endpoints {first} and {e} resolve to the same address and port"
                            ),
                        )
                        .endpoint(e),
                    );
                }
            } else {
                self.failures.push(
                    Finding::new(
                        "endpoint_no_ipv4",
                        format!("endpoint {e} has no IPv4 address"),
                    )
                    .endpoint(e),
                );
            }
            self.endpoints.push(Endpoint {
                endpoint: e.clone(),
                address,
                candidates: vec![],
                tier_speed_mbps: None,
                kept: vec![],
                reductions: vec![],
            });
        }
    }

    fn pair(&mut self) {
        for e in self.endpoints.iter().filter(|e| !e.kept.is_empty()) {
            if let Some(g) = self.groups.iter_mut().find(|g| g.nics == e.kept) {
                g.endpoints.push(e.endpoint.clone());
            } else {
                self.groups.push(Group {
                    nics: e.kept.clone(),
                    endpoints: vec![e.endpoint.clone()],
                    paths: vec![],
                });
            }
        }
        for group in &mut self.groups {
            let (n, e) = (group.nics.len(), group.endpoints.len());
            group.paths = (0..e.max(n))
                .map(|i| Path {
                    nic: group.nics[i % n].clone(),
                    endpoint: group.endpoints[i % e].clone(),
                })
                .collect();
            if !e.is_multiple_of(n) && !n.is_multiple_of(e) {
                self.warnings.push(Finding::new(
                    "uneven_pairing",
                    format!("{n} NICs and {e} endpoints give an uneven number of paths"),
                ));
            }
        }
        let mut seen = HashSet::new();
        for name in self
            .groups
            .iter()
            .flat_map(|g| &g.nics)
            .filter(|name| seen.insert(*name))
        {
            let groups = self.groups.iter().filter(|g| g.nics.contains(name)).count();
            if groups > 1 {
                self.warnings.push(
                    Finding::new(
                        "nic_in_several_groups",
                        format!("{name} shares its permits across {groups} pairing groups"),
                    )
                    .nic(name),
                );
            }
        }
    }
}
