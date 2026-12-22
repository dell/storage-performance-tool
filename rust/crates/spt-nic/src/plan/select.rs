use super::*;

fn structure(inv: &Inventory, nic: &Nic, seen: &mut HashSet<String>) -> Option<Reason> {
    let unsupported = || Reason::new("virtual", "virtual");
    if !seen.insert(nic.name.clone())
        || seen.len() > 128
        || matches!(nic.kind, Kind::Virtual | Kind::Loopback)
    {
        return Some(unsupported());
    }
    if matches!(nic.kind, Kind::Bond | Kind::Vlan) {
        if nic.lower_devices.is_empty() {
            return Some(unsupported());
        }
        for lower in &nic.lower_devices {
            let Some(other) = inv.nics.iter().find(|n| n.name == *lower) else {
                return Some(unsupported());
            };
            if let Some(reason) = structure(inv, other, seen)
                && !(nic.kind == Kind::Bond && reason.code == "bond_member")
            {
                return Some(reason);
            }
        }
    }
    if nic.not_ethernet {
        return Some(Reason::new(
            "not_ethernet",
            "not a wired Ethernet interface",
        ));
    }
    nic.bond_master
        .as_ref()
        .map(|_| Reason::new("bond_member", "bond member"))
}

fn gid(inv: &Inventory, nic: &Nic, prefix: Prefix, rdma: bool) -> Result<Option<u32>, Reason> {
    if !rdma {
        return Ok(None);
    }
    let device = inv
        .device(nic)
        .ok_or_else(|| Reason::new("no_rdma_device", "no RDMA device"))?;
    if device.driver.as_deref() != Some("mlx5_core") || device.dc_supported == Some(false) {
        return Err(Reason::new("rdma_no_dc", "RDMA device without DC support"));
    }
    if !device.ports.iter().any(|p| {
        p.number == 1
            && p.state.as_deref() == Some("ACTIVE")
            && p.link_layer.as_deref() == Some("Ethernet")
    }) {
        return Err(Reason::new("rdma_port_not_active", "RDMA port not active"));
    }
    let mut wrong_port = false;
    for g in &nic.gids {
        if g.roce_v2 && g.device == device.name && g.address == prefix.address {
            if g.port == 1 {
                return Ok(Some(g.index));
            }
            wrong_port = true;
        }
    }
    Err(if wrong_port {
        Reason::new(
            "rocev2_gid_not_port_1",
            "RoCE v2 GID on a port other than 1",
        )
    } else {
        Reason::new("no_rocev2_gid", "no RoCE v2 GID")
    })
}

impl Plan {
    fn source(&self, nic: &Nic) -> Result<Prefix, Reason> {
        let mut matching = nic.addresses.iter().filter(|p| {
            self.endpoints
                .iter()
                .filter_map(|e| e.address)
                .any(|a| p.contains(a))
        });
        let first = matching
            .next()
            .ok_or_else(|| Reason::new("no_endpoint_on_subnet", "no endpoint on its subnet"))?;
        if matching.next().is_some() {
            return Err(Reason::new(
                "address_ambiguous",
                "several of its IPv4 addresses reach endpoints",
            ));
        }
        Ok(*first)
    }

    fn eligible<'a>(&self, inv: &Inventory, nic: &'a Nic) -> Result<Candidate<'a>, Reason> {
        if let Some(reason) = structure(inv, nic, &mut HashSet::new()) {
            return Err(reason);
        }
        if !nic.up {
            return Err(Reason::new("interface_down", "interface down"));
        }
        let prefix = self.source(nic)?;
        Ok(Candidate {
            nic,
            prefix: Some(prefix),
            gid: gid(inv, nic, prefix, self.rdma)?,
            serves: vec![],
        })
    }

    pub(super) fn auto<'a>(
        &mut self,
        inv: &Inventory,
        nics: &[&'a Nic],
        reasons: &mut HashMap<String, Reason>,
    ) -> Vec<Candidate<'a>> {
        let mut candidates = Vec::new();
        for nic in nics {
            match self.eligible(inv, nic) {
                Ok(c) => candidates.push(c),
                Err(reason) => {
                    reasons.insert(nic.name.clone(), reason);
                }
            }
        }
        for e in &mut self.endpoints {
            let Some(addr) = e.address else { continue };
            let mut ports = HashMap::new();
            let mut retained = Vec::new();
            for c in candidates.iter_mut().filter(|c| c.on_link(addr)) {
                let nic = c.nic;
                e.candidates.push(nic.name.clone());
                if let Some(port) = &nic.port {
                    let first = ports.entry(port).or_insert(&nic.name);
                    if *first != &nic.name {
                        e.reductions.push(Reduction {
                            nic: nic.name.clone(),
                            code: "shares_port",
                            with: Some(first.to_string()),
                        });
                        continue;
                    }
                }
                e.tier_speed_mbps = e.tier_speed_mbps.max(nic.speed_mbps);
                retained.push(c);
            }
            for c in retained {
                let nic = c.nic;
                if nic.speed_mbps == e.tier_speed_mbps {
                    e.kept.push(nic.name.clone());
                    c.serves.push(e.endpoint.clone());
                } else {
                    let code = if nic.speed_mbps.is_none() {
                        "speed_unknown_beside_known"
                    } else {
                        "slower_speed_tier"
                    };
                    e.reductions.push(Reduction {
                        nic: nic.name.clone(),
                        code,
                        with: None,
                    });
                }
            }
        }
        for c in candidates.iter().filter(|c| c.serves.is_empty()) {
            let reductions = self
                .endpoints
                .iter()
                .flat_map(|e| &e.reductions)
                .filter(|r| r.nic == c.nic.name);
            if let Some(r) = reductions.min_by_key(|r| r.code != "shares_port") {
                let text = match r.code {
                    "shares_port" => "shares a port",
                    "slower_speed_tier" => "slower speed tier",
                    _ => "speed unknown, beside a NIC of known speed",
                };
                reasons.insert(
                    c.nic.name.clone(),
                    Reason {
                        code: r.code,
                        text,
                        with: r.with.clone(),
                    },
                );
            }
        }
        if candidates.iter().all(|c| c.serves.is_empty()) {
            self.failures.push(
                Finding::new("auto_none_eligible", "auto found no eligible NIC")
                    .fix("name the NICs in a list, or fix the reasons shown"),
            );
        }
        candidates
    }

    fn explicit<'a>(&mut self, inv: &'a Inventory, entry: &str) -> Result<Candidate<'a>, Finding> {
        if entry.is_empty() {
            return Err(Finding::new(
                "entry_unresolved",
                "the interface list has an empty entry",
            ));
        }
        if entry.contains(':') {
            return Err(Finding::new("entry_ipv6", "NIC sets are IPv4 only")
                .fix("name the NIC or its IPv4 address"));
        }
        let ip = ipv4(entry);
        let matches: Vec<_> = if let Some(ip) = ip {
            inv.nics
                .iter()
                .flat_map(|nic| {
                    nic.addresses
                        .iter()
                        .filter(move |p| p.address == ip)
                        .map(move |p| (nic, Some(*p)))
                })
                .collect()
        } else if let Some(nic) = inv.nics.iter().find(|nic| nic.name == entry) {
            vec![(nic, None)]
        } else {
            inv.nics
                .iter()
                .filter(|n| {
                    n.rdma_device.as_deref() == Some(entry)
                        && n.kind != Kind::Vlan
                        && n.bond_master.is_none()
                })
                .map(|n| (n, None))
                .collect()
        };
        let (nic, prefix) = match matches.as_slice() {
            [found] => *found,
            [] => {
                return Err(Finding::new(
                    "entry_unresolved",
                    format!("no interface, IPv4 address or RDMA device matches {entry}"),
                ));
            }
            _ => {
                return Err(Finding::new(
                    "entry_ambiguous",
                    format!("several addresses or interfaces match {entry}"),
                )
                .fix("name the interface instead"));
            }
        };
        let prefix = prefix.or_else(|| match nic.addresses.as_slice() {
            [only] => Some(*only),
            [] => {
                self.failures.push(
                    Finding::new("nic_no_ipv4", format!("{} has no IPv4 address", nic.name))
                        .nic(&nic.name),
                );
                None
            }
            _ => self
                .source(nic)
                .map_err(|_| {
                    self.failures.push(
                        Finding::new(
                            "entry_ambiguous",
                            format!(
                                "{} has several IPv4 addresses and no unique choice",
                                nic.name
                            ),
                        )
                        .nic(&nic.name)
                        .fix("name the address instead"),
                    )
                })
                .ok(),
        });
        let mut candidate = Candidate {
            nic,
            prefix,
            gid: None,
            serves: vec![],
        };
        if let Some(prefix) = prefix {
            match gid(inv, nic, prefix, self.rdma) {
                Ok(index) => candidate.gid = index,
                Err(r) => self.failures.push(
                    Finding::new(
                        r.code,
                        format!("{} ({}): {}", nic.name, prefix.address, r.text),
                    )
                    .nic(&nic.name),
                ),
            }
            for e in &self.endpoints {
                if let Some(addr) = e.address
                    && (prefix.contains(addr)
                        || inv
                            .routes
                            .iter()
                            .any(|r| r.device == nic.name && r.network.contains(addr)))
                {
                    candidate.serves.push(e.endpoint.clone());
                }
            }
        }
        Ok(candidate)
    }

    pub(super) fn list<'a>(
        &mut self,
        inv: &'a Inventory,
        reasons: &mut HashMap<String, Reason>,
    ) -> Vec<Candidate<'a>> {
        let mut chosen = Vec::new();
        let mut seen = HashSet::new();
        if self.interfaces.is_empty() {
            self.failures
                .push(Finding::new("entry_unresolved", "empty interface list"))
        }
        for entry in self.interfaces.clone() {
            match self.explicit(inv, &entry) {
                Ok(c) if !seen.insert(&c.nic.name) => self.failures.push(
                    Finding::new(
                        "entry_duplicate",
                        format!("{} is listed more than once", c.nic.name),
                    )
                    .nic(&c.nic.name)
                    .fix("list each NIC once"),
                ),
                Ok(c) => chosen.push(c),
                Err(err) => self.failures.push(err),
            }
        }
        for c in &chosen {
            let name = &c.nic.name;
            if !c.nic.up {
                self.failures.push(
                    Finding::new("nic_down", format!("{name} is down"))
                        .nic(name)
                        .fix("bring the interface up or remove it from the list"),
                )
            }
            if c.prefix.is_some() && c.serves.is_empty() {
                self.failures.push(
                    Finding::new(
                        "nic_serves_no_endpoint",
                        format!("{name} reaches none of the endpoints"),
                    )
                    .nic(name)
                    .fix("remove it from the list, or add a route through it"),
                )
            }
        }
        for n in &inv.nics {
            if !seen.contains(&n.name) {
                reasons.insert(
                    n.name.clone(),
                    Reason::new("not_listed", "not in the interface list"),
                );
            }
        }
        for e in &mut self.endpoints {
            e.kept = chosen
                .iter()
                .filter(|c| c.serves.contains(&e.endpoint))
                .map(|c| c.nic.name.clone())
                .collect();
            e.candidates.clone_from(&e.kept);
        }
        let speeds: HashSet<_> = chosen.iter().filter_map(|c| c.nic.speed_mbps).collect();
        if speeds.len() > 1 {
            self.warnings.push(Finding::new(
                "mixed_speeds",
                "the listed NICs run at different speeds",
            ))
        }
        chosen
    }
}
