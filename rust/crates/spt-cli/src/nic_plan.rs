//! Local NIC inspection never takes workload settings from the environment.
use clap::{CommandFactory, Parser};

#[derive(Parser)]
#[command(
    bin_name = "spt nic-plan",
    about = "Print a Linux NIC inventory and optional IPv4 plan as JSON. Check plan.ok for admission failures."
)]
pub struct Options {
    /// Select auto or a comma-separated list of NIC names, IPv4 addresses or RDMA devices.
    #[arg(long, value_name = "LIST")]
    pub interfaces: Option<String>,
    /// Repeat for each endpoint assigned to this host, in order.
    #[arg(long = "endpoint", value_name = "HOST[:PORT]")]
    pub endpoints: Vec<String>,
    /// Check RDMA attachment and RoCE v2 GIDs. DC support and active MTU remain unknown.
    #[arg(long)]
    pub rdma: bool,
    /// Inspect physical memory, cgroup limits and the native pool budget.
    #[arg(long)]
    pub capacity: bool,
    /// Estimate RDMA buffer demand for a base64-encoded workload on the planned NICs.
    #[arg(long, value_name = "BASE64", requires = "interfaces")]
    pub pool_request: Option<String>,
    /// Check a positive pool budget against available capacity. Implies --capacity.
    #[arg(long,value_name="SIZE",value_parser=pool_budget)]
    pub rdma_pool_budget: Option<u64>,
    /// Indent the JSON report.
    #[arg(long)]
    pub pretty: bool,
}

pub fn pool_budget(text: &str) -> Result<u64, &'static str> {
    spt_core::size::parse_cli(text)
        .filter(|b| *b > 0)
        .ok_or("invalid NIC pool budget")
}

pub fn help() -> String {
    Options::command().render_long_help().to_string()
}

pub fn parse(args: &[String]) -> Result<Options, String> {
    let mut flags = Options::try_parse_from(args)
        .map_err(|_| "invalid nic-plan arguments, see spt nic-plan --help")?;
    if flags
        .interfaces
        .as_ref()
        .is_some_and(|s| s.trim().is_empty())
    {
        return Err("--interfaces needs a value".into());
    }
    for endpoint in &mut flags.endpoints {
        *endpoint = endpoint.trim().to_owned();
        if endpoint.is_empty()
            || endpoint.contains(['@', '/', '?', '#'])
            || endpoint
                .chars()
                .any(|c| c.is_control() || c.is_whitespace())
        {
            return Err("expected an endpoint host with optional port".into());
        }
        if let Some((host, port)) = endpoint.split_once(':')
            && !port.contains(':')
            && (host.is_empty()
                || !port.bytes().all(|c| c.is_ascii_digit())
                || !matches!(port.parse::<u16>(), Ok(1..)))
        {
            return Err("invalid endpoint host or port".into());
        }
    }
    Ok(flags)
}
