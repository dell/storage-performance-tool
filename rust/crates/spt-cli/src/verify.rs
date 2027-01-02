//! Validate all verification requests before the controller opens any channel.
use super::{args::Environment, hosts, retired::RetiredFlags};
mod nics;
mod pools;
use clap::Parser;
pub use nics::Preview;
pub(crate) use nics::{entries as interface_entries, host_overrides};
pub use pools::{Pools, Workload};
use std::{collections::HashSet, net::IpAddr, path::PathBuf};

#[derive(Parser)]
#[command(
    bin_name = "spt verify",
    args_override_self = true,
    about = "Start, authenticate and stop native Linux workers without running a workload.",
    after_help = "Workers require Linux x86-64 or arm64. For a different controller platform, use a release build and a remote-only host list. This downloads a verified Linux release over HTTPS. Remote hosts use OpenSSH and SFTP with strict host key checks. This checks private worker sessions only. Each worker reports its NICs. Use --interfaces and --endpoints for IPv4 path checks. No storage workload or RDMA operation runs."
)]
struct Flags {
    #[command(flatten)]
    workers: WorkerFlags,
    #[command(flatten)]
    nics: nics::Options,
    #[command(flatten)]
    pools: Pools,
    #[command(flatten)]
    retired: RetiredFlags,
    /// Workers need no port.
    #[arg(long, hide = true)]
    api_port: Option<String>,
}

#[derive(clap::Args, Default)]
pub(super) struct WorkerFlags {
    /// Comma-separated [user@]host list (HOSTS, or local 127.0.0.1).
    #[arg(long, alias = "hosts", value_name = "LIST")]
    pub(super) test_hosts: Option<String>,
    /// Minimum number of successful workers. Zero requires every worker.
    #[arg(long, default_value_t = 0, value_name = "N")]
    min_hosts: usize,
    /// Absolute executable directory for remote uploads.
    #[arg(long, value_name = "DIR")]
    worker_stage_dir: Option<String>,
    /// Absolute path to a trusted local OpenSSH configuration file.
    #[arg(long, value_name = "FILE")]
    ssh_config: Option<PathBuf>,
    /// Request a system slice for each worker. Requires unified cgroup v2.
    #[arg(long, value_name = "NAME.slice")]
    cgroup_slice: Option<String>,
}

pub fn help() -> String {
    crate::command::<Flags>().render_long_help().to_string()
}

pub struct Verify {
    pub hosts: Vec<Destination>,
    pub preview: Box<Preview>,
    pub minimum: usize,
    pub directory: Option<String>,
    pub config: Option<PathBuf>,
    pub slice: Option<String>,
    /// About the options themselves.
    pub warnings: Vec<String>,
}

impl Verify {
    /// The same for the hosts at `kept`, which all have to be there.
    pub fn only(&self, kept: &[usize]) -> Self {
        Self {
            hosts: kept.iter().map(|&i| self.hosts[i].clone()).collect(),
            preview: Box::default(),
            minimum: kept.len(),
            directory: self.directory.clone(),
            config: self.config.clone(),
            slice: self.slice.clone(),
            warnings: Vec::new(),
        }
    }
}

#[derive(Clone)]
pub struct Destination {
    pub address: String,
    pub label: String,
    pub local: bool,
}

/// Standalone listeners only trust destinations fixed on the process
/// command line. Profiles and request arguments cannot enable a fleet.
pub fn explicit(args: &[String]) -> Result<Verify, String> {
    #[derive(Parser)]
    struct Explicit {
        #[command(flatten)]
        workers: WorkerFlags,
    }
    let flags = Explicit::try_parse_from(args).map_err(|_| "invalid worker options")?;
    if flags
        .workers
        .test_hosts
        .as_deref()
        .is_none_or(|v| v.trim().is_empty())
    {
        return Err("specify --test-hosts for worker options".into());
    }
    resolve(flags.workers, &Environment::default())
}

pub fn parse(args: &[String]) -> Result<Verify, String> {
    let flags: Flags =
        crate::read(args).map_err(|_| "invalid verify arguments, see spt verify --help")?;
    let warnings = flags.retired.check()?;
    let env = Environment::load()?;
    let mut options = resolve(flags.workers, &env)?;
    options.warnings.extend(warnings);
    if let Some(port) = flags.api_port {
        if !port.is_empty() {
            super::status::port(&port)?;
        }
        let hint = "ignoring --api-port, as workers need no port";
        options.warnings.push(hint.into());
    }
    *options.preview = flags.nics.resolve(&env, &options.hosts)?;
    let mut pools = flags.pools;
    pools.resolve(
        &env,
        options
            .preview
            .interfaces
            .iter()
            .any(|list| !list.is_empty()),
    )?;
    options.preview.pools = pools;
    Ok(options)
}

fn normalize(host: &str) -> (String, bool) {
    // Use the same DNS spelling for the route and the duplicate key.
    // Status deliberately has a stricter bearer-token policy.
    let address = host.trim_end_matches('.');
    let ip = address.parse::<IpAddr>().ok();
    // Preserve the v5 IPv4 route. Other 127/8 addresses can identify
    // different sshd instances on the same machine.
    let local = address.eq_ignore_ascii_case("localhost")
        || matches!(
            ip,
            Some(
                IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                    | IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
            )
        );
    let name = if local {
        "127.0.0.1".to_string()
    } else if let Some(ip) = ip {
        ip.to_string()
    } else {
        address.to_ascii_lowercase()
    };
    (name, local)
}

pub(super) fn resolve(flags: WorkerFlags, env: &Environment) -> Result<Verify, String> {
    spt_core::validate_stage_dir(flags.worker_stage_dir.as_deref())?;
    if let Some(slice) = &flags.cgroup_slice {
        spt_core::validate_system_slice(slice)?;
    }
    if flags
        .ssh_config
        .as_ref()
        .is_some_and(|path| !path.is_absolute())
    {
        return Err("--ssh-config requires an absolute path".into());
    }
    let list = flags
        .test_hosts
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| env.get("HOSTS"))
        .unwrap_or("");
    let mut hosts = Vec::new();
    let mut seen = HashSet::new();
    for host in hosts::parse(list)? {
        let (name, local) = normalize(&host.address);
        if !seen.insert(name.clone()) {
            return Err("duplicate worker host".into());
        }
        hosts.push(Destination {
            label: host.label,
            address: name,
            local,
        });
    }
    let minimum = match flags.min_hosts {
        0 => hosts.len(),
        n if n <= hosts.len() => n,
        _ => return Err("--min-hosts exceeds the number of hosts".into()),
    };
    Ok(Verify {
        preview: Box::default(),
        hosts,
        minimum,
        directory: flags.worker_stage_dir,
        config: flags.ssh_config,
        slice: flags.cgroup_slice,
        warnings: Vec::new(),
    })
}

#[test]
fn stage_directory_is_validated_before_platform_selection() {
    let args = [
        "verify".to_owned(),
        "--worker-stage-dir=../unsafe".to_owned(),
    ];
    assert_eq!(
        parse(&args).err().as_deref(),
        Some("worker staging requires a safe absolute Linux directory")
    );
}
