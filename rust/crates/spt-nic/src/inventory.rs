use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, fmt, net::Ipv4Addr, str::FromStr};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Prefix {
    pub address: Ipv4Addr,
    bits: u8,
}

impl Prefix {
    pub fn new(address: Ipv4Addr, bits: u8) -> Option<Self> {
        (bits <= 32).then_some(Self { address, bits })
    }

    pub fn contains(self, other: Ipv4Addr) -> bool {
        let mask = u32::MAX
            .checked_shl(32 - u32::from(self.bits))
            .unwrap_or_default();
        (self.address.to_bits() ^ other.to_bits()) & mask == 0
    }
}

impl FromStr for Prefix {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        const BAD: &str = "invalid IPv4 prefix";
        let (ip, bits) = s.split_once('/').ok_or(BAD)?;
        Self::new(ip.parse().map_err(|_| BAD)?, bits.parse().map_err(|_| BAD)?).ok_or(BAD)
    }
}

impl TryFrom<String> for Prefix {
    type Error = &'static str;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl fmt::Display for Prefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.address, self.bits)
    }
}

impl From<Prefix> for String {
    fn from(prefix: Prefix) -> Self {
        prefix.to_string()
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Sysctls {
    pub arp_ignore: Option<u32>,
    pub arp_announce: Option<u32>,
    pub rp_filter: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Gid {
    pub device: String,
    pub port: u32,
    pub index: u32,
    pub address: Ipv4Addr,
    pub roce_v2: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Port {
    pub number: u32,
    pub state: Option<String>,
    pub link_layer: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Device {
    pub name: String,
    pub driver: Option<String>,
    pub dc_supported: Option<bool>,
    pub active_mtu: Option<u32>,
    pub ports: Vec<Port>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Physical,
    Bond,
    Vlan,
    Virtual,
    Loopback,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Nic {
    pub name: String,
    pub kind: Kind,
    pub up: bool,
    pub addresses: Vec<Prefix>,
    pub speed_mbps: Option<u32>,
    pub mtu: Option<u32>,
    pub numa_node: Option<u32>,
    pub port: Option<String>,
    pub lower_devices: Vec<String>,
    pub bond_master: Option<String>,
    pub bond_hash_policy: Option<String>,
    pub rdma_device: Option<String>,
    pub gids: Vec<Gid>,
    pub sysctls: Sysctls,
    // Host-only information not present in nic-plan-v1.
    #[serde(skip)]
    pub not_ethernet: bool,
}

/// A main-table IPv4 route through a gateway. Local subnets are
/// checked against the selected source address on each NIC.
#[derive(Clone, Debug)]
pub struct Route {
    pub device: String,
    pub network: Prefix,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Inventory {
    pub nics: Vec<Nic>,
    pub rdma_devices: Vec<Device>,
    pub sysctls: Sysctls,
    #[serde(skip)]
    pub routes: Vec<Route>,
}

impl Inventory {
    pub fn device(&self, nic: &Nic) -> Option<&Device> {
        let name = nic.rdma_device.as_ref()?;
        self.rdma_devices.iter().find(|d| d.name == *name)
    }
}

// Compare runs of digits by value without overflowing an integer. The
// original spelling breaks ties only after comparing every remaining run.
pub fn natural(a: &str, b: &str) -> Ordering {
    let (mut left, mut right) = (a.as_bytes(), b.as_bytes());
    while let (Some(x), Some(y)) = (left.first(), right.first()) {
        let order = if x.is_ascii_digit() && y.is_ascii_digit() {
            let digits = |s: &[u8]| s.iter().take_while(|v| v.is_ascii_digit()).count();
            let (l, r) = (digits(left), digits(right));
            let (p, q) = (&left[..l], &right[..r]);
            left = &left[l..];
            right = &right[r..];
            let zeros = |s: &[u8]| s.iter().take_while(|v| **v == b'0').count();
            let (p, q) = (&p[zeros(p)..], &q[zeros(q)..]);
            p.len().cmp(&q.len()).then_with(|| p.cmp(q))
        } else {
            left = &left[1..];
            right = &right[1..];
            x.cmp(y)
        };
        if !order.is_eq() {
            return order;
        }
    }
    left.len().cmp(&right.len()).then_with(|| a.cmp(b))
}
