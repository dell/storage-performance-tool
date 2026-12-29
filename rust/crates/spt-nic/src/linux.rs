//! Read a point-in-time inventory. Kernel attributes may be absent or
//! unreadable. Treat them as unknown and never change host settings.
use crate::{Inventory, Kind, Nic, Prefix, Route, Sysctls, natural};
use std::{
    collections::{HashMap, HashSet},
    fs, io,
    net::Ipv4Addr,
    path::Path,
};
mod addresses;
mod memory;
mod rdma;
mod verbs;
pub use memory::capacity;
pub use verbs::uverbs_accessible;
#[cfg(test)]
mod tests;

pub fn resolve_ipv4(host: &str) -> Option<std::net::Ipv4Addr> {
    use std::net::{IpAddr, ToSocketAddrs};
    (host, 0)
        .to_socket_addrs()
        .ok()?
        .find_map(|address| match address.ip() {
            IpAddr::V4(ip) => Some(ip),
            _ => None,
        })
}

pub fn inventory() -> io::Result<Inventory> {
    snapshot(Path::new("/"), addresses::read()?)
}

pub fn hostname() -> Option<String> {
    read("/proc/sys/kernel/hostname")
}

fn read(path: impl AsRef<Path>) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn number(path: impl AsRef<Path>) -> Option<u32> {
    read(path)?.parse().ok()
}

fn basename(link: &Path) -> Option<String> {
    Some(link.canonicalize().ok()?.file_name()?.to_str()?.to_owned())
}

fn names(path: &Path) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(path) {
        Ok(d) => d,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e),
    };
    let mut names = vec![];
    for entry in entries {
        names.push(
            entry?
                .file_name()
                .into_string()
                .map_err(|_| io::ErrorKind::InvalidData)?,
        );
    }
    names.sort_by(|a, b| natural(a, b));
    Ok(names)
}

fn sysctls(root: &Path, name: &str) -> Sysctls {
    let dir = root.join("proc/sys/net/ipv4/conf").join(name);
    Sysctls {
        arp_ignore: number(dir.join("arp_ignore")),
        arp_announce: number(dir.join("arp_announce")),
        rp_filter: number(dir.join("rp_filter")),
    }
}

fn routes(root: &Path) -> Vec<Route> {
    let table = read(root.join("proc/net/route")).unwrap_or_default();
    table
        .lines()
        .skip(1)
        .filter_map(|line| {
            let fields: Vec<_> = line.split_whitespace().collect();
            // RTF_UP | RTF_GATEWAY. On-link paths come from address prefixes.
            if fields.len() < 8 || u32::from_str_radix(fields[3], 16).ok()? & 3 != 3 {
                return None;
            }
            let address = |s: &str| {
                u32::from_str_radix(s, 16)
                    .ok()
                    .map(|n| Ipv4Addr::from(n.to_ne_bytes()))
            };
            let network = address(fields[1])?;
            address(fields[2])?;
            let mask = address(fields[7])?;
            if network.to_bits() & !mask.to_bits() != 0 {
                return None;
            }
            Some(Route {
                device: fields[0].to_owned(),
                network: Prefix::new(network, addresses::bits(mask)?)?,
            })
        })
        .collect()
}

fn pci(device: &Path) -> Option<String> {
    let physical = device.join("physfn").canonicalize().ok();
    physical
        .as_deref()
        .unwrap_or(device)
        .ancestors()
        .filter_map(|p| p.file_name()?.to_str())
        .find(|id| {
            let Some((bus, function)) = id.rsplit_once('.') else {
                return false;
            };
            let mut fields = bus.split(':');
            let (Some(domain), Some(bus), Some(slot), None) =
                (fields.next(), fields.next(), fields.next(), fields.next())
            else {
                return false;
            };
            domain.len() >= 4
                && bus.len() == 2
                && slot.len() == 2
                && matches!(function.as_bytes(), [b'0'..=b'7'])
                && [domain, bus, slot]
                    .iter()
                    .all(|s| s.bytes().all(|b| b.is_ascii_hexdigit()))
        })
        .map(str::to_owned)
}

fn is_up(dir: &Path) -> bool {
    match read(dir.join("operstate")).as_deref() {
        Some("up") => true,
        Some("unknown") => {
            read(dir.join("flags"))
                .and_then(|s| u32::from_str_radix(s.trim_start_matches("0x"), 16).ok())
                .is_some_and(|flags| flags & 1 != 0)
                && number(dir.join("carrier")) == Some(1)
        }
        _ => false,
    }
}

fn interface(root: &Path, name: String) -> io::Result<Nic> {
    let dir = root.join("sys/class/net").join(&name);
    let ty = number(dir.join("type"));
    let event = read(dir.join("uevent")).unwrap_or_default();
    let devtype = event.lines().find_map(|s| s.strip_prefix("DEVTYPE="));
    let device = dir.join("device").canonicalize().ok();
    let pci = device.as_deref().and_then(pci);
    let kind = if ty == Some(772) {
        Kind::Loopback
    } else if dir.join("bonding").is_dir() || devtype == Some("bond") {
        Kind::Bond
    } else if devtype == Some("vlan") {
        Kind::Vlan
    } else if pci.is_some() {
        Kind::Physical
    } else {
        Kind::Virtual
    };
    let mut lower_devices: Vec<_> = names(&dir)?
        .iter()
        .filter_map(|s| s.strip_prefix("lower_").map(str::to_owned))
        .collect();
    if kind == Kind::Bond
        && let Some(slaves) = read(dir.join("bonding/slaves"))
    {
        lower_devices.extend(slaves.split_whitespace().map(str::to_owned));
        lower_devices.sort_by(|a, b| natural(a, b));
        lower_devices.dedup();
    }
    let master = dir.join("master");
    let bond_master = if master.join("bonding").is_dir() || dir.join("bonding_slave").is_dir() {
        basename(&master)
    } else {
        None
    };
    let bond_hash_policy = read(dir.join("bonding/xmit_hash_policy"))
        .and_then(|s| s.split_whitespace().next().map(str::to_owned));
    let port = match kind {
        Kind::Physical => pci.map(|p| {
            format!(
                "{p}/{}",
                read(dir.join("dev_port")).as_deref().unwrap_or("0")
            )
        }),
        Kind::Bond => Some(format!("bond:{name}")),
        _ => None,
    };
    let mut numa_node = None;
    let mut rdma_device = None;
    if let Some(device) = device {
        rdma_device = names(&device.join("infiniband"))?.into_iter().next();
        let devices = root.join("sys/devices");
        let devices = devices.canonicalize().unwrap_or(devices);
        numa_node = device
            .ancestors()
            .take_while(|d| d.starts_with(&devices))
            .find_map(|p| read(p.join("numa_node")))
            .and_then(|s| s.parse().ok());
    }
    Ok(Nic {
        sysctls: sysctls(root, &name),
        name,
        kind,
        up: is_up(&dir),
        addresses: vec![],
        speed_mbps: number(dir.join("speed")),
        mtu: number(dir.join("mtu")),
        numa_node,
        port,
        lower_devices,
        bond_master,
        bond_hash_policy,
        rdma_device,
        gids: vec![],
        not_ethernet: ty != Some(1)
            || devtype == Some("wlan")
            || dir.join("wireless").exists()
            || dir.join("phy80211").exists(),
    })
}

type Interfaces<'a> = HashMap<&'a str, &'a Nic>;

fn numa(nic: &Nic, all: &Interfaces<'_>, seen: &mut HashSet<String>) -> Option<u32> {
    if !seen.insert(nic.name.clone()) || seen.len() > 128 {
        return None;
    }
    match nic.kind {
        Kind::Physical => nic.numa_node,
        Kind::Vlan | Kind::Bond => {
            let mut found = None;
            for lower in &nic.lower_devices {
                let node = numa(all.get(lower.as_str())?, all, seen)?;
                if found.is_some_and(|n| n != node) {
                    return None;
                }
                found = Some(node);
            }
            found
        }
        _ => None,
    }
}

fn snapshot(root: &Path, mut addresses: HashMap<String, Vec<Prefix>>) -> io::Result<Inventory> {
    let mut gids = HashMap::new();
    let rdma_devices = rdma::devices(root, &mut gids)?;
    let dir = root.join("sys/class/net");
    let mut raw = vec![];
    for name in names(&dir)? {
        if dir.join(&name).is_dir() {
            raw.push(interface(root, name)?);
        }
    }
    let all: Interfaces = raw.iter().map(|n| (n.name.as_str(), n)).collect();
    let mut nics = vec![];
    for nic in &raw {
        let mut resolved = nic.clone();
        resolved.addresses = addresses.remove(&nic.name).unwrap_or_default();
        resolved.numa_node = numa(nic, &all, &mut HashSet::new());
        // VLANs inherit the lower port and structural RDMA attachment.
        let mut parent = nic;
        for _ in 0..raw.len() {
            if parent.kind != Kind::Vlan {
                break;
            }
            let Some(next) = parent
                .lower_devices
                .first()
                .and_then(|s| all.get(s.as_str()))
            else {
                break;
            };
            parent = next;
            resolved.port.clone_from(&parent.port);
            if resolved.rdma_device.is_none() {
                resolved.rdma_device.clone_from(&parent.rdma_device);
            }
        }
        resolved.gids = gids.remove(&nic.name).unwrap_or_default();
        if let Some(gid) = resolved.gids.first() {
            resolved.rdma_device = Some(gid.device.clone());
        }
        nics.push(resolved);
    }
    Ok(Inventory {
        nics,
        rdma_devices,
        routes: routes(root),
        sysctls: sysctls(root, "all"),
    })
}
