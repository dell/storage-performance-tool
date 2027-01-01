use serde_json::{Map, Value, json};
use spt_config::Config;
use std::collections::{HashMap, HashSet};

pub(crate) const ENTRY: &str = "entry";

pub(crate) struct Nodes {
    pub names: Vec<String>,
    pub step: Vec<String>,
    pub overrides: HashMap<String, Vec<String>>,
}

impl Nodes {
    pub fn parse(values: &Value) -> Result<Self, &'static str> {
        let node = &values["load"]["step"]["node"];
        let port = node["port"]
            .as_u64()
            .filter(|p| (1..=65535).contains(p))
            .ok_or("invalid load.step.node.port")?;
        let mut names = vec![ENTRY.to_owned()];
        let mut unique = HashSet::new();
        for raw in optional_list(&node["addrs"], "invalid load.step.node.addrs")? {
            let addr = address(raw.as_str().ok_or("invalid worker address")?, port)?;
            if !unique.insert(addr.clone()) {
                return Err("duplicate worker address");
            }
            names.push(addr);
        }
        let net = &values["storage"]["net"];
        let step = step_interfaces(values)?;
        let mut overrides = HashMap::new();
        for (key, value) in net["nodeInterfaces"]
            .as_object()
            .ok_or("invalid storage.net.nodeInterfaces")?
        {
            let name = participant(key, port)?;
            if name != ENTRY && !unique.contains(&name) {
                return Err("storage.net.nodeInterfaces names an unconfigured worker");
            }
            let entries: Vec<_> = value
                .as_str()
                .ok_or("invalid Host Override")?
                .split(',')
                .collect();
            if overrides
                .insert(name, interfaces(&entries, true)?)
                .is_some()
            {
                return Err("duplicate Host Override");
            }
        }
        Ok(Self {
            names,
            step,
            overrides,
        })
    }
}

// A Host Override key names the Entry Node or one worker.
fn participant(key: &str, port: u64) -> Result<String, &'static str> {
    if key == ENTRY {
        Ok(key.to_owned())
    } else if key.eq_ignore_ascii_case(ENTRY) {
        Err("use entry for the Entry Node or an explicit worker port")
    } else {
        address(key, port)
    }
}

/// The Host Override key of worker `name` on `port`. A worker that is itself
/// called entry needs its port to differ from the Entry Node.
pub fn override_key(name: &str, port: &Value) -> String {
    if name.eq_ignore_ascii_case(ENTRY) {
        format!("{name}:{port}")
    } else {
        name.to_owned()
    }
}

/// The NIC Set of every participant of a step, in launch order. Hosts with
/// equal ones are planned alike, whatever their names.
pub fn participant_interfaces(step: &Config) -> Result<Vec<Vec<String>>, &'static str> {
    let nodes = Nodes::parse(step.values())?;
    Ok(nodes
        .names
        .iter()
        .map(|name| nodes.overrides.get(name).unwrap_or(&nodes.step).clone())
        .collect())
}

/// Keep the participants at the increasing indexes `admitted` of a step that
/// was planned for the whole fleet. The first one becomes the Entry Node.
/// Every Host Override follows its host, or leaves with it.
pub fn admitted(step: &Config, admitted: &[usize]) -> Result<Config, &'static str> {
    let v = step.values();
    let node = &v["load"]["step"]["node"];
    let names = Nodes::parse(v)?.names;
    let port = node["port"].as_u64().ok_or("invalid load.step.node.port")?;
    let peers = optional_list(&node["addrs"], "invalid load.step.node.addrs")?
        .iter()
        .map(|raw| raw.as_str().ok_or("invalid worker address"))
        .collect::<Result<Vec<_>, _>>()?;
    if admitted.first().is_none_or(|first| *first > peers.len()) {
        return Err("invalid participant index");
    }
    let kept = admitted
        .iter()
        .skip(1)
        .map(|i| i.checked_sub(1).and_then(|i| peers.get(i)).copied())
        .collect::<Option<Vec<_>>>()
        .ok_or("invalid participant index")?;
    let mut interfaces = Map::new();
    for (key, value) in v["storage"]["net"]["nodeInterfaces"]
        .as_object()
        .ok_or("invalid storage.net.nodeInterfaces")?
    {
        let name = participant(key, port)?;
        let host = names.iter().position(|n| *n == name);
        let Some(role) = admitted.iter().position(|i| Some(*i) == host) else {
            continue;
        };
        let key = match role {
            0 => ENTRY.to_owned(),
            i => override_key(kept[i - 1], &node["port"]),
        };
        interfaces.insert(key, value.clone());
    }
    let mut step = step.for_fleet(&kept, interfaces);
    let v = step.values();
    let tables = &v["storage"]["s3tables"]["opMode"];
    // Each participant prepares or watches the same table, once.
    let once = spt_core::uses_tables(v)
        && (tables == "provision" || tables == "tableCompactionPoll")
        && v["load"]["op"]["limit"]["count"] == names.len();
    if once {
        let count = json!({"load":{"op":{"limit":{"count":admitted.len()}}}});
        step.merge(&count)
            .map_err(|_| "invalid number of operations")?;
    }
    Ok(step)
}

// In a scenario overlay, null explicitly clears an inherited list.
fn optional_list<'a>(value: &'a Value, error: &'static str) -> Result<&'a [Value], &'static str> {
    match value {
        Value::Null => Ok(&[]),
        Value::Array(entries) => Ok(entries),
        _ => Err(error),
    }
}

// Worker identity only. No DNS or connection attempts during slicing.
fn address(raw: &str, default: u64) -> Result<String, &'static str> {
    if let Ok(ip) = raw.parse::<std::net::Ipv6Addr>() {
        return Ok(format!("[{ip}]:{default}"));
    }
    let (host, port) = match raw.split_once(':') {
        None => (raw, default),
        Some((_, port)) if !port.bytes().all(|b| b.is_ascii_digit()) => {
            return Err("invalid worker port");
        }
        Some((host, port)) => (
            host,
            port.parse::<u16>().map_err(|_| "invalid worker port")? as u64,
        ),
    };
    let labels = host.strip_suffix('.').unwrap_or(host);
    if labels
        .split('.')
        .any(|label| !label.bytes().any(|b| b.is_ascii_alphanumeric()))
        || port == 0
        || !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    {
        return Err("expected worker hostname or IPv4 address with optional port");
    }
    Ok(format!("{}:{port}", host.to_ascii_lowercase()))
}

/// Validate a host-local NIC Set with the same rules as the slicer.
pub fn step_interfaces(values: &Value) -> Result<Vec<String>, &'static str> {
    let entries = optional_list(
        &values["storage"]["net"]["interfaces"],
        "invalid storage.net.interfaces",
    )?;
    let mut step = Vec::new();
    for entry in entries {
        step.push(entry.as_str().ok_or("invalid storage.net.interfaces")?);
    }
    if step.len() == 1 && step[0].trim().is_empty() {
        Ok(Vec::new())
    } else {
        interfaces(&step, false)
    }
}

fn interfaces(entries: &[&str], host: bool) -> Result<Vec<String>, &'static str> {
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    for raw in entries {
        let entry = raw.trim();
        if entry == "none" && host && entries.len() == 1 {
            return Ok(Vec::new());
        }
        if entry.is_empty()
            || entry.contains(':')
            || entry == "none"
            || (entry.eq_ignore_ascii_case("auto") && (entries.len() != 1 || entry != "auto"))
            || !seen.insert(entry)
        {
            return Err("invalid or repeated NIC Set entry");
        }
        result.push(entry.to_owned());
    }
    Ok(result)
}
