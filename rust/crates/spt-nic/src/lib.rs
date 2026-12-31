//! Host-local IPv4 inventory and deterministic NIC selection.
//! Planning never opens a connection or changes host networking.

mod inventory;
#[cfg(target_os = "linux")]
pub mod linux;
mod plan;
pub mod pool;

pub use inventory::*;
pub use plan::{Endpoint, Finding, Group, Path, Plan, PlannedNic, plan};
use serde::Serialize;

#[derive(Serialize)]
pub struct Engine<'a> {
    pub version: &'a str,
    pub revision: &'a str,
}

#[derive(Serialize)]
pub struct Report<'a> {
    format: &'static str,
    version: u8,
    engine: Engine<'a>,
    host: Option<&'a str>,
    inventory: &'a Inventory,
    #[serde(skip_serializing_if = "Option::is_none")]
    plan: Option<&'a Plan>,
}

pub fn report<'a>(
    engine: Engine<'a>,
    host: Option<&'a str>,
    inventory: &'a Inventory,
    plan: Option<&'a Plan>,
) -> Report<'a> {
    Report {
        format: "spt.nic-plan",
        version: 1,
        engine,
        host,
        inventory,
        plan,
    }
}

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
