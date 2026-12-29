use super::*;

const ARP_FIX: &str = "set net.ipv4.conf.all.arp_ignore=1 and net.ipv4.conf.all.arp_announce=2";

impl Plan {
    pub(super) fn check(&mut self, inv: &Inventory, chosen: &[&Candidate<'_>]) {
        if chosen.is_empty() {
            return;
        }
        for e in &self.endpoints {
            if let Some(ip) = e.address
                && e.kept.is_empty()
            {
                self.failures.push(
                    Finding::new(
                        "endpoint_unserved",
                        format!("no chosen NIC serves endpoint {} ({ip})", e.endpoint),
                    )
                    .endpoint(&e.endpoint),
                );
            }
        }
        for (i, a) in chosen.iter().enumerate() {
            let Some(port) = &a.nic.port else { continue };
            for b in &chosen[i + 1..] {
                if b.nic.port.as_ref() != Some(port) {
                    continue;
                }
                let common: Vec<_> = a
                    .serves
                    .iter()
                    .filter(|e| b.serves.contains(e))
                    .map(String::as_str)
                    .collect();
                let shared = format!("{} and {} share port {port}", a.nic.name, b.nic.name);
                if let Some(first) = common.first() {
                    self.failures.push(
                        Finding::new(
                            "shared_port_common_endpoint",
                            format!("{shared} and both serve {}", common.join(", ")),
                        )
                        .nic(&b.nic.name)
                        .endpoint(first)
                        .fix("list only one NIC of each physical port for these endpoints"),
                    );
                } else {
                    self.warnings.push(
                        Finding::new(
                            "shared_port_chosen",
                            format!("{shared} and together they add no bandwidth"),
                        )
                        .nic(&b.nic.name),
                    );
                }
            }
        }
        for c in chosen {
            let nic = c.nic;
            let name = &nic.name;
            if let Some(p) = c.prefix {
                self.check_subnet(inv, nic, p)
            }
            if nic.kind == Kind::Bond
                && let Some(policy @ ("layer2" | "layer2+3")) = nic.bond_hash_policy.as_deref()
            {
                let text = format!(
                    "{name} hashes by {policy}, so every connection to one endpoint uses one member link"
                );
                self.warnings.push(
                    Finding::new("bond_hash_layer2", text)
                        .nic(name)
                        .fix("set the bond's xmit_hash_policy to layer3+4"),
                );
            }
            self.check_device(inv, nic);
        }
    }

    /// Refresh only capability warnings after a live probe. Preserve the
    /// selected routes and the original DNS results.
    pub fn refresh_devices(&mut self, inv: &Inventory) {
        if !self.rdma {
            return;
        }
        self.warnings
            .retain(|w| !matches!(w.code, "roce_mtu_low" | "rdma_dc_unknown"));
        for index in 0..self.nic_set.len() {
            if let Some(nic) = inv.nics.iter().find(|nic| nic.name == self.nic_set[index]) {
                self.check_device(inv, nic);
            }
        }
    }

    fn check_device(&mut self, inv: &Inventory, nic: &Nic) {
        let name = &nic.name;
        if self.rdma
            && let Some(device) = inv.device(nic)
        {
            if let Some(mtu) = device.active_mtu
                && mtu < 4096
            {
                let text = format!("{name} ({}) has RoCE active MTU {mtu}", device.name);
                let fix = "raise the port MTU so the RoCE active MTU is 4096, on the client and the servers";
                self.warnings
                    .push(Finding::new("roce_mtu_low", text).nic(name).fix(fix));
            }
            if device.driver.as_deref() == Some("mlx5_core") && device.dc_supported.is_none() {
                self.warnings.push(
                    Finding::new(
                        "rdma_dc_unknown",
                        format!("DC support for {name} ({}) is unknown", device.name),
                    )
                    .nic(name),
                );
            }
        }
    }

    fn check_subnet(&mut self, inv: &Inventory, nic: &Nic, source: Prefix) {
        let name = &nic.name;
        let neighbours: Vec<_> = inv
            .nics
            .iter()
            .filter(|n| {
                n.up && n.name != *name
                    && n.addresses
                        .iter()
                        .any(|p| p.contains(source.address) || source.contains(p.address))
            })
            .collect();
        if neighbours.is_empty() {
            return;
        }
        let names = neighbours
            .iter()
            .map(|n| n.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let shared = format!("{name} ({source}) shares its subnet with {names}");
        let all = inv.sysctls;
        let on_subnet = std::iter::once(nic).chain(neighbours);
        let ignore: Vec<_> = on_subnet
            .clone()
            .filter(|n| all.arp_ignore.max(n.sysctls.arp_ignore).unwrap_or_default() < 1)
            .map(|n| n.name.as_str())
            .collect();
        if !ignore.is_empty() {
            self.failures.push(
                Finding::new(
                    "arp_flux",
                    format!(
                        "{shared}, and the effective arp_ignore is 0 on {}",
                        ignore.join(", ")
                    ),
                )
                .nic(name)
                .fix(ARP_FIX),
            );
        }
        let announce: Vec<_> = on_subnet
            .filter(|n| {
                all.arp_announce
                    .max(n.sysctls.arp_announce)
                    .unwrap_or_default()
                    < 2
            })
            .map(|n| n.name.as_str())
            .collect();
        if !announce.is_empty() {
            self.warnings.push(
                Finding::new(
                    "arp_announce_low",
                    format!(
                        "{shared}, and the effective arp_announce is below 2 on {}",
                        announce.join(", ")
                    ),
                )
                .nic(name)
                .fix(ARP_FIX),
            );
        }
        if all.rp_filter.max(nic.sysctls.rp_filter) == Some(1) {
            self.failures.push(
                Finding::new(
                    "rp_filter_strict",
                    format!("{shared}, and its effective rp_filter is 1 (strict)"),
                )
                .nic(name)
                .fix("set net.ipv4.conf.all.rp_filter=2"),
            );
        }
    }
}
