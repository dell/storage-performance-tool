//! Read-only REST inspection. Validate every destination before contacting any.
use super::args::Environment;
use clap::Parser;
use std::net::IpAddr;

#[derive(Parser)]
#[command(
    bin_name = "spt status",
    args_override_self = true,
    about = "Show readiness, run state and recent metrics for REST nodes."
)]
struct Flags {
    /// Comma-separated [user@]host list (HOSTS, or 127.0.0.1). No SSH connection is made.
    #[arg(long, value_name = "LIST")]
    test_hosts: Option<String>,
    /// Query this REST port on each host.
    #[arg(long, default_value_t = spt_core::DEFAULT_API_PORT.to_string(), value_name = "PORT")]
    api_port: String,
    /// Send SPT_API_TOKEN from the process environment to trusted loopback listeners only.
    #[arg(long)]
    use_api_token: bool,
}

pub fn help() -> String {
    crate::command::<Flags>().render_long_help().to_string()
}

pub struct Status {
    pub hosts: Vec<Host>,
    pub port: u16,
    pub use_api_token: bool,
}

pub use super::hosts::Host;

pub(super) fn port(given: &str) -> Result<u16, &'static str> {
    let port = given.parse::<u16>().ok();
    port.filter(|port| *port != 0 && given.bytes().all(|b| b.is_ascii_digit()))
        .ok_or("invalid --api-port, expected 1 to 65535")
}

pub fn parse(args: &[String]) -> Result<Status, String> {
    let flags: Flags =
        crate::read(args).map_err(|_| "invalid status arguments, see spt status --help")?;
    let port = match &*flags.api_port {
        "" => spt_core::DEFAULT_API_PORT,
        given => port(given)?,
    };
    let env = Environment::load()?;
    let list = flags
        .test_hosts
        .as_deref()
        .or_else(|| env.get("HOSTS"))
        .unwrap_or("");
    let hosts = super::hosts::parse(list)?;
    if flags.use_api_token
        && hosts.iter().any(|host| {
            !host
                .address
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        })
    {
        return Err("--use-api-token requires localhost or literal loopback addresses".into());
    }
    Ok(Status {
        hosts,
        port,
        use_api_token: flags.use_api_token,
    })
}
