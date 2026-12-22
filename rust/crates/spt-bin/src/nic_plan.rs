use super::{Outcome, argument};

pub fn run(args: &[String]) -> Outcome {
    let options = spt_cli::nic_plan::parse(args).map_err(argument)?;
    inspect(options).map_err(super::failure)
}

#[cfg(not(target_os = "linux"))]
fn inspect(_: spt_cli::nic_plan::Options) -> Result<(), String> {
    Err("nic-plan requires a Linux host".into())
}

#[cfg(target_os = "linux")]
fn inspect(options: spt_cli::nic_plan::Options) -> Result<(), String> {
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
        },
        options.pretty,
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
            let _ = send.send(encode(input, false));
        })
        .ok()?;
    receive
        .recv_timeout(spt_cluster::session::INSPECTION_TIMEOUT)
        .ok()?
        .ok()
}

#[cfg(target_os = "linux")]
fn encode(options: spt_cluster::session::InspectNics, pretty: bool) -> Result<Vec<u8>, String> {
    use spt_nic::{Engine, linux, plan, report};
    use std::net::ToSocketAddrs;
    let inventory = linux::inventory().map_err(|_| "cannot read Linux network inventory")?;
    let host = linux::hostname();
    let selection = (!options.interfaces.is_empty()).then(|| {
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
    let report = report(engine, host.as_deref(), &inventory, selection.as_ref());
    let mut json = if pretty {
        serde_json::to_vec_pretty(&report)
    } else {
        serde_json::to_vec(&report)
    }
    .map_err(|_| "cannot encode NIC report")?;
    json.push(b'\n');
    Ok(json)
}
