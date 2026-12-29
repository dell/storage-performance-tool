use super::{Destination, Environment, hosts, normalize};
use std::collections::HashMap;

#[derive(clap::Args)]
pub(super) struct Options {
    /// Plan paths on each worker using auto, NIC names, addresses or RDMA device names.
    #[arg(long, value_name = "LIST")]
    interfaces: Option<String>,
    /// Replace one host's list. Repeat for other hosts. Use none for inventory only.
    #[arg(long, value_name = "HOST=LIST")]
    host_interfaces: Vec<String>,
    /// S3 endpoint URLs, comma-separated or repeated (S3_ENDPOINTS).
    #[arg(short = 'e', long, alias = "endpoint", value_delimiter = ',')]
    endpoints: Vec<String>,
    /// Partition the endpoints in the requested host order.
    #[arg(long)]
    slice_endpoints: bool,
    /// Show permit shares for this concurrency (THREADS, default 1).
    #[arg(short = 't', long)]
    threads: Option<u32>,
}

#[derive(Default)]
pub struct Preview {
    pub interfaces: Vec<Vec<String>>,
    /// Even a policy that opts out every host differs from a plain budget probe.
    pub has_interface_policy: bool,
    pub endpoints: Vec<String>,
    pub slice: bool,
    pub threads: u32,
    pub pools: super::Pools,
}

pub(crate) fn entries(list: &str) -> Result<Vec<String>, String> {
    let mut result = vec![];
    for entry in list.split(',').map(str::trim) {
        if entry.is_empty()
            || entry == "none"
            || !entry
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_.:-".contains(&b))
        {
            return Err("invalid interface list".into());
        }
        result.push(if entry.eq_ignore_ascii_case("auto") {
            "auto".to_owned()
        } else {
            entry.to_owned()
        });
    }
    if result.len() > 1 && result.iter().any(|s| s.eq_ignore_ascii_case("auto")) {
        return Err("auto must be the only interface entry".into());
    }
    Ok(result)
}

pub(crate) fn host_overrides(
    flags: &[String],
    env: &Environment,
    hosts: &[Destination],
) -> Result<HashMap<String, Vec<String>>, String> {
    let raw = if flags.is_empty() {
        env.get("SPT_HOST_INTERFACES")
            .into_iter()
            .flat_map(|value| value.split([';', '\r', '\n']))
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .collect::<Vec<_>>()
    } else {
        flags.iter().map(String::as_str).collect()
    };
    let mut overrides = HashMap::new();
    for entry in raw {
        let (label, value) = entry
            .split_once('=')
            .ok_or("expected --host-interfaces HOST=LIST")?;
        let label = label.trim();
        if label.is_empty() || label.contains(',') {
            return Err("invalid interface override host".into());
        }
        let name = normalize(&hosts::parse(label)?[0].address).0;
        if !hosts.iter().any(|h| h.address == name) {
            return Err("interface override host is absent from --test-hosts".into());
        }
        let list = if value.trim() == "none" {
            vec![]
        } else {
            entries(value)?
        };
        if overrides.insert(name, list).is_some() {
            return Err("duplicate interface override host".into());
        }
    }
    Ok(overrides)
}

impl Options {
    pub(super) fn resolve(
        self,
        env: &Environment,
        hosts: &[Destination],
    ) -> Result<Preview, String> {
        let common = self
            .interfaces
            .as_deref()
            .or(env.get("SPT_INTERFACES"))
            .filter(|value| !value.trim().is_empty())
            .map(entries)
            .transpose()?
            .unwrap_or_default();
        let mut overrides = host_overrides(&self.host_interfaces, env, hosts)?;
        let has_interface_policy = !common.is_empty() || !overrides.is_empty();
        let interfaces: Vec<_> = hosts
            .iter()
            .map(|h| {
                overrides
                    .remove(&h.address)
                    .unwrap_or_else(|| common.clone())
            })
            .collect();
        let mut endpoints = vec![];
        if interfaces.iter().any(|v| !v.is_empty()) {
            let raw = if self.endpoints.is_empty() {
                env.get("S3_ENDPOINTS")
                    .or(env.get("S3_ENDPOINT"))
                    .ok_or("--interfaces requires --endpoints or S3_ENDPOINTS")?
                    .split(',')
                    .collect::<Vec<_>>()
            } else {
                self.endpoints.iter().map(String::as_str).collect()
            };
            for (host, port) in crate::storage::parse_nodes(&raw)?.1 {
                if !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.:[]-".contains(&b))
                {
                    return Err("invalid NIC planning endpoint".into());
                }
                endpoints.push(format!("{host}:{port}"));
            }
        }
        Ok(Preview {
            pools: Default::default(),
            has_interface_policy,
            interfaces,
            endpoints,
            slice: self.slice_endpoints,
            threads: self
                .threads
                .or(env.parse("THREADS", self.threads.is_none())?)
                .unwrap_or(1),
        })
    }
}
