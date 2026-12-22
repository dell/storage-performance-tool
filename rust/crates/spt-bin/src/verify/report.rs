//! Decode only the display fields of the worker's bounded nic-plan-v1 document.
use crate::controller::Probe;
use serde::Deserialize;
use spt_build_info::EngineBuildInfo;
use spt_cluster::session::InspectNics;
use spt_nic::Inventory;
use std::{
    fmt::{Display, Write},
    net::Ipv4Addr,
};

#[derive(Deserialize)]
struct Report {
    format: String,
    version: u8,
    engine: Engine,
    inventory: Inventory,
    plan: Option<Plan>,
    capacity: Option<super::pools::Memory>,
    #[serde(rename = "pageSizeBytes")]
    page_size: Option<u64>,
    access: Option<super::pools::Access>,
}
#[derive(Deserialize)]
struct Engine {
    version: String,
    revision: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Plan {
    interfaces: Vec<String>,
    rdma: bool,
    ok: bool,
    nic_set: Vec<String>,
    nics: Vec<Choice>,
    endpoints: Vec<Endpoint>,
    groups: Vec<Group>,
    failures: Vec<Finding>,
    warnings: Vec<Finding>,
}
#[derive(Deserialize)]
struct Choice {
    name: String,
    address: Option<Ipv4Addr>,
    used: bool,
    reason: Option<Finding>,
}
#[derive(Deserialize)]
struct Endpoint {
    endpoint: String,
    address: Option<Ipv4Addr>,
}
#[derive(Deserialize)]
struct Group {
    paths: Vec<Path>,
}
#[derive(Deserialize)]
struct Path {
    nic: String,
    endpoint: String,
}
#[derive(Deserialize)]
struct Finding {
    code: String,
    text: String,
    fix: Option<String>,
}

fn value<T: Display>(v: Option<T>) -> String {
    v.map_or_else(|| "unknown".to_owned(), |v| v.to_string())
}

// Host names, labels and diagnostics are never terminal control sequences.
fn safe(text: &str) -> String {
    text.escape_default().to_string()
}

pub(crate) fn describe(
    source: &'static str,
    build: &EngineBuildInfo,
    request: &InspectNics,
    bytes: &[u8],
    threads: u32,
    pools: &super::pools::Preview,
) -> Result<Probe, &'static str> {
    if bytes == spt_cluster::session::NIC_REPORT_UNAVAILABLE {
        let passed = request.interfaces.is_empty() && !request.rdma && !request.capacity;
        let level = if passed { "WARNING" } else { "FAIL" };
        return Ok(Probe {
            source,
            passed,
            details: format!(
                "  {level} NIC inspection unavailable, timed out or exceeded the report limit\n"
            ),
        });
    }
    const BAD: &str = "invalid worker NIC report";
    let report: Report = serde_json::from_slice(bytes).map_err(|_| BAD)?;
    if report.format != "spt.nic-plan"
        || report.version != 1
        || report.engine.version != build.version
        || report.engine.revision != build.revision
        || report.plan.is_some() == request.interfaces.is_empty()
    {
        return Err(BAD);
    }
    let mut out = String::new();
    for nic in &report.inventory.nics {
        let addresses = nic
            .addresses
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        writeln!(
            out,
            "  NIC {} {:?} {}  IPv4 {}  speed {} Mbps  MTU {}",
            safe(&nic.name),
            nic.kind,
            if nic.up { "up" } else { "down" },
            if addresses.is_empty() {
                "none"
            } else {
                &addresses
            },
            value(nic.speed_mbps),
            value(nic.mtu)
        )
        .unwrap();
    }
    for dev in &report.inventory.rdma_devices {
        writeln!(
            out,
            "  RDMA {}  DC {}  active MTU {}",
            safe(&dev.name),
            value(dev.dc_supported),
            value(dev.active_mtu)
        )
        .unwrap();
    }
    let mut passed = true;
    if request.capacity {
        let layout = report
            .plan
            .as_ref()
            .filter(|p| p.ok)
            .map(|p| p.nic_set.as_slice());
        if report.access.is_some() != (request.rdma && layout.is_some()) {
            return Err(BAD);
        }
        passed = pools.render(
            report.capacity.ok_or(BAD)?,
            report.page_size.ok_or(BAD)?,
            layout,
            report.access,
            &mut out,
        )?;
    }
    if let Some(plan) = report.plan {
        if plan.interfaces != request.interfaces
            || plan.rdma != request.rdma
            || !plan
                .endpoints
                .iter()
                .map(|e| &e.endpoint)
                .eq(&request.endpoints)
            || plan.ok != plan.failures.is_empty()
        {
            return Err(BAD);
        }
        passed &= plan.ok;
        for choice in &plan.nics {
            if !choice.used
                && let Some(reason) = &choice.reason
            {
                writeln!(
                    out,
                    "  Skipped {}  {}  {}",
                    safe(&choice.name),
                    safe(&reason.code),
                    safe(&reason.text)
                )
                .unwrap();
            }
        }
        for (level, findings) in [("WARNING", plan.warnings), ("FAIL", plan.failures)] {
            for finding in findings {
                write!(
                    out,
                    "  {level} {}  {}",
                    safe(&finding.code),
                    safe(&finding.text)
                )
                .unwrap();
                if let Some(fix) = finding.fix {
                    write!(out, "  {}", safe(&fix)).unwrap();
                }
                out.push('\n');
            }
        }
        for endpoint in &plan.endpoints {
            writeln!(
                out,
                "  Endpoint {}  IPv4 {}",
                safe(&endpoint.endpoint),
                value(endpoint.address)
            )
            .unwrap();
        }
        if plan.ok {
            let n = plan.nic_set.len() as u32;
            if n == 0
                || plan.groups.is_empty()
                || plan.endpoints.iter().any(|e| e.address.is_none())
            {
                return Err(BAD);
            }
            let mut selected = std::collections::HashSet::new();
            for (i, name) in plan.nic_set.iter().enumerate() {
                let ip = plan
                    .nics
                    .iter()
                    .find(|nic| nic.used && nic.name == *name)
                    .and_then(|nic| nic.address)
                    .ok_or(BAD)?;
                if !selected.insert(name.as_str())
                    || !report.inventory.nics.iter().any(|nic| {
                        nic.name == *name && nic.up && nic.addresses.iter().any(|a| a.address == ip)
                    })
                {
                    return Err(BAD);
                }
                let permits = if threads < n {
                    "shared".into()
                } else {
                    (threads / n + u32::from((i as u32) < threads % n)).to_string()
                };
                writeln!(
                    out,
                    "  Selected {}  source {ip}  permits {permits}",
                    safe(name)
                )
                .unwrap();
            }
            let mut covered = std::collections::HashSet::new();
            let mut used = std::collections::HashSet::new();
            for group in plan.groups {
                if group.paths.is_empty() {
                    return Err(BAD);
                }
                for path in group.paths {
                    if !selected.contains(path.nic.as_str())
                        || !request.endpoints.contains(&path.endpoint)
                    {
                        return Err(BAD);
                    }
                    covered.insert(path.endpoint.clone());
                    used.insert(path.nic.clone());
                    writeln!(
                        out,
                        "  Path {} -> {}",
                        safe(&path.nic),
                        safe(&path.endpoint)
                    )
                    .unwrap();
                }
            }
            if covered.len() != request.endpoints.len() || used.len() != selected.len() {
                return Err(BAD);
            }
        }
    }
    Ok(Probe {
        source,
        passed,
        details: out,
    })
}

#[test]
fn fixture_shares_and_worker_report_validation() {
    let mut doc: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../test-fixtures/nic-plan/sc26-auto-rdma.json"
    ))
    .unwrap();
    let build = crate::build();
    doc["engine"] = serde_json::json!({"version":build.version,"revision":build.revision});
    let request = InspectNics {
        interfaces: vec!["auto".into()],
        rdma: true,
        capacity: false,
        endpoints: doc["plan"]["endpoints"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["endpoint"].as_str().unwrap().into())
            .collect(),
    };
    let check = |value: &serde_json::Value, threads| {
        describe(
            "test",
            &build,
            &request,
            &serde_json::to_vec(value).unwrap(),
            threads,
            &Default::default(),
        )
    };
    let unavailable = |r: &InspectNics| {
        describe(
            "test",
            &build,
            r,
            spt_cluster::session::NIC_REPORT_UNAVAILABLE,
            6,
            &Default::default(),
        )
        .unwrap()
    };
    assert!(unavailable(&InspectNics::default()).passed);
    assert!(!unavailable(&request).passed);
    assert!(
        describe(
            "test",
            &build,
            &InspectNics::default(),
            b"{}",
            6,
            &Default::default()
        )
        .is_err()
    );
    let split = check(&doc, 6).unwrap();
    assert!(split.passed);
    assert_eq!(split.details.matches("permits 2").count(), 2);
    assert_eq!(split.details.matches("permits 1").count(), 2);
    for limit in [0, 3] {
        assert_eq!(
            check(&doc, limit)
                .unwrap()
                .details
                .matches("permits shared")
                .count(),
            4
        );
    }
    assert!(!safe("abc\n\x1b[2J").chars().any(char::is_control));
    for path in [
        "/version",
        "/engine/revision",
        "/plan/ok",
        "/plan/endpoints/0/endpoint",
        "/plan/groups/0/paths/0/nic",
    ] {
        let mut altered = doc.clone();
        *altered.pointer_mut(path).unwrap() = serde_json::json!("invalid");
        assert!(check(&altered, 4).is_err());
    }
}
