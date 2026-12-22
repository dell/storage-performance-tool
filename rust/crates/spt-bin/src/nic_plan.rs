use super::{Outcome, argument};
#[cfg(target_os = "linux")]
mod verbs;

pub fn run(args: &[String]) -> Outcome {
    let options = spt_cli::nic_plan::parse(args).map_err(argument)?;
    let request = options
        .pool_request
        .as_deref()
        .map(decode_request)
        .transpose()
        .map_err(argument)?;
    inspect(options, request).map_err(super::failure)
}

use spt_nic::pool::Request;

fn decode_request(text: &str) -> Result<Request, String> {
    use base64::{
        Engine,
        engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
    };
    const BAD: &str = "invalid --pool-request, expected base64 workload JSON";
    let text = text.trim();
    if text.len() > 128 * 1024 {
        return Err(BAD.to_owned());
    }
    let bytes = STANDARD
        .decode(text)
        .or_else(|_| STANDARD_NO_PAD.decode(text))
        .map_err(|_| BAD)?;
    let request: Request = serde_json::from_slice(&bytes).map_err(|_| BAD)?;
    // Invalid size descriptions are usage errors even when the host
    // has no eligible NICs. No host access is needed for this check.
    request
        .estimate(&["preview".into()], 4096)
        .map_err(|_| BAD)?;
    Ok(request)
}

#[cfg(not(target_os = "linux"))]
fn inspect(_: spt_cli::nic_plan::Options, _: Option<Request>) -> Result<(), String> {
    Err("nic-plan requires a Linux host".into())
}

#[cfg(target_os = "linux")]
fn inspect(options: spt_cli::nic_plan::Options, request: Option<Request>) -> Result<(), String> {
    use std::io::Write;
    let interfaces = options
        .interfaces
        .map(|list| list.split(',').map(str::to_owned).collect())
        .unwrap_or_default();
    let json = encode(
        spt_cluster::session::InspectNics {
            interfaces,
            endpoints: options.endpoints,
            rdma: options.rdma,
            capacity: options.capacity || options.rdma_pool_budget.is_some(),
        },
        options.pretty,
        request.as_ref(),
        options.rdma_pool_budget,
        false,
    )?;
    std::io::stdout()
        .lock()
        .write_all(&json)
        .map_err(|_| "cannot write NIC report".into())
}

#[cfg(target_os = "linux")]
pub(super) fn worker(input: spt_cluster::session::InspectNics) -> Option<Vec<u8>> {
    // The system resolver may block beyond the session RPC deadline.
    // This single-use worker cannot run a workload after inspection.
    // A late resolver has only a dropped reply channel and no file access
    // to the run. Process exit does not wait on the blocking pool.
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("spt-inspect".into())
        .spawn(move || {
            let _ = send.send(encode(input, false, None, None, true));
        })
        .ok()?;
    receive
        .recv_timeout(spt_cluster::session::INSPECTION_TIMEOUT)
        .ok()?
        .ok()
}

#[cfg(target_os = "linux")]
fn encode(
    options: spt_cluster::session::InspectNics,
    pretty: bool,
    request: Option<&Request>,
    requested: Option<u64>,
    worker: bool,
) -> Result<Vec<u8>, String> {
    use spt_nic::{Engine, linux, plan, report};
    use std::net::ToSocketAddrs;
    let capacity = options
        .capacity
        .then(|| linux::capacity()?.budget(requested))
        .transpose()?;
    let mut inventory = linux::inventory().map_err(|_| "cannot read Linux network inventory")?;
    let host = linux::hostname();
    let mut selection = (!options.interfaces.is_empty()).then(|| {
        plan(
            &inventory,
            &options.interfaces,
            &options.endpoints,
            options.rdma,
            |host| {
                (host, 0)
                    .to_socket_addrs()
                    .ok()?
                    .find_map(|address| match address.ip() {
                        std::net::IpAddr::V4(ip) => Some(ip),
                        _ => None,
                    })
            },
        )
    });
    let build = spt_bin::build();
    let engine = Engine {
        version: &build.version,
        revision: &build.revision,
    };
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Inspection<'a> {
        #[serde(flatten)]
        nic: spt_nic::Report<'a>,
        #[serde(skip_serializing_if = "Option::is_none")]
        capacity: Option<spt_nic::pool::Budget>,
        #[serde(skip_serializing_if = "Option::is_none")]
        page_size_bytes: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        access: Option<verbs::Access>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pool_demand: Option<&'a spt_nic::pool::Demand>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pool_shortfalls: Option<Vec<spt_nic::pool::Shortfall<'a>>>,
    }
    let demand = match (request, selection.as_ref().filter(|p| p.ok)) {
        (Some(req), Some(plan)) => {
            Some(req.estimate(&plan.nic_set, rustix::param::page_size() as u64)?)
        }
        _ => None,
    };
    let access = selection
        .as_mut()
        .filter(|plan| worker && options.capacity && plan.rdma && plan.ok)
        .map(|plan| verbs::check(plan, &mut inventory));
    let report = Inspection {
        nic: report(engine, host.as_deref(), &inventory, selection.as_ref()),
        capacity,
        access,
        page_size_bytes: capacity.map(|_| rustix::param::page_size() as u64),
        pool_demand: demand.as_ref(),
        pool_shortfalls: demand.as_ref().zip(capacity).map(|(d, b)| d.shortfalls(b)),
    };
    let mut json = if pretty {
        serde_json::to_vec_pretty(&report)
    } else {
        serde_json::to_vec(&report)
    }
    .map_err(|_| "cannot encode NIC report")?;
    json.push(b'\n');
    Ok(json)
}
