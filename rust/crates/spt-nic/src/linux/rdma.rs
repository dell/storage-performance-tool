use super::{basename, names, read};
use crate::{Device, Gid, Port};
use std::{collections::HashMap, io, net::Ipv6Addr, path::Path};

pub(super) fn devices(
    root: &Path,
    gids: &mut HashMap<String, Vec<Gid>>,
) -> io::Result<Vec<Device>> {
    let mut devices = vec![];
    let class = root.join("sys/class/infiniband");
    for name in names(&class)? {
        let dir = class.join(&name);
        let mut ports = vec![];
        for port in names(&dir.join("ports"))? {
            let Ok(number) = port.parse() else {
                continue;
            };
            let path = dir.join("ports").join(port);
            let state = read(path.join("state")).map(|s| {
                s.split_once(':')
                    .map(|(_, v)| v.trim().to_owned())
                    .unwrap_or(s)
            });
            ports.push(Port {
                number,
                state,
                link_layer: read(path.join("link_layer")),
            });
            for slot in names(&path.join("gids"))? {
                let Ok(index) = slot.parse() else {
                    continue;
                };
                let Some(address) = read(path.join("gids").join(&slot))
                    .and_then(|s| s.parse::<Ipv6Addr>().ok())
                    .and_then(|ip| ip.to_ipv4_mapped())
                else {
                    continue;
                };
                let (Some(kind), Some(nic)) = (
                    read(path.join("gid_attrs/types").join(&slot)),
                    read(path.join("gid_attrs/ndevs").join(&slot)),
                ) else {
                    continue;
                };
                gids.entry(nic).or_default().push(Gid {
                    device: name.clone(),
                    port: number,
                    index,
                    address,
                    roce_v2: kind.eq_ignore_ascii_case("RoCE v2"),
                });
            }
        }
        // Only a native device probe can establish these capabilities.
        devices.push(Device {
            name,
            driver: basename(&dir.join("device/driver")),
            dc_supported: None,
            active_mtu: None,
            ports,
        });
    }
    Ok(devices)
}
