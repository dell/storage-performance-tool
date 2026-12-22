//! Read-only REST inspection. Validate every destination before contacting any.
use super::args::Environment;
use clap::{CommandFactory, Parser};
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
    Flags::command().render_long_help().to_string()
}

pub struct Status {
    pub hosts: Vec<Host>,
    pub port: u16,
    pub use_api_token: bool,
}

pub struct Host {
    pub label: String,
    pub address: String,
}

pub fn parse(args: &[String]) -> Result<Status, String> {
    let flags = Flags::try_parse_from(args)
        .map_err(|_| "invalid status arguments, see spt status --help")?;
    let port = if flags.api_port.is_empty() {
        spt_core::DEFAULT_API_PORT
    } else {
        flags
            .api_port
            .parse::<u16>()
            .ok()
            .filter(|&port| port != 0 && flags.api_port.bytes().all(|b| b.is_ascii_digit()))
            .ok_or("invalid --api-port, expected 1 to 65535")?
    };
    let env = Environment::load()?;
    let list = flags
        .test_hosts
        .as_deref()
        .or_else(|| env.get("HOSTS"))
        .unwrap_or("");
    let list = if list.is_empty() { "127.0.0.1" } else { list };
    let mut hosts = Vec::new();
    for label in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let address = address(label).ok_or("invalid host in --test-hosts or HOSTS")?;
        if flags.use_api_token && !address.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
            return Err("--use-api-token requires localhost or literal loopback addresses".into());
        }
        hosts.push(Host {
            label: label.into(),
            address: address.into(),
        });
    }
    if hosts.is_empty() {
        return Err("no hosts in --test-hosts or HOSTS".into());
    }
    Ok(Status {
        hosts,
        port,
        use_api_token: flags.use_api_token,
    })
}

// Match the v5 host grammar. Keep the optional SSH user out of the HTTP authority.
fn address(label: &str) -> Option<&str> {
    let host = if let Some((user, host)) = label.split_once('@') {
        if user.is_empty()
            || user.len() > 32
            || !user.bytes().enumerate().all(|(i, b)| {
                b == b'_' || b.is_ascii_alphabetic() || (i > 0 && (b.is_ascii_digit() || b == b'-'))
            })
        {
            return None;
        }
        host
    } else {
        label
    };
    if host == "localhost" {
        return Some("127.0.0.1");
    }
    if let Some(ip) = host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        return ip.parse::<IpAddr>().ok().map(|_| ip);
    }
    let dns = host.strip_suffix('.').unwrap_or(host);
    (host.parse::<IpAddr>().is_ok()
        || (host.len() <= 253
            && dns.split('.').all(|s| {
                (1..=63).contains(&s.len())
                    && !s.starts_with('-')
                    && !s.ends_with('-')
                    && s.bytes().all(|b| b == b'-' || b.is_ascii_alphanumeric())
            })))
    .then_some(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destinations_match_test_hosts_syntax() {
        for (label, host) in [
            ("localhost", "127.0.0.1"),
            ("_a-B2@host-2.example.", "host-2.example."),
            ("user@[::1]", "::1"),
            ("::1", "::1"),
            ("127.0.0.2", "127.0.0.2"),
        ] {
            assert_eq!(address(label), Some(host));
        }
        for bad in [
            "",
            "user@",
            "a@b@c",
            "1user@host",
            "a..b",
            "a.-b",
            "b-.",
            "[name]",
            "a:80",
            "http://a",
            "b\nheader",
            "x/y",
            &"x".repeat(64),
        ] {
            assert_eq!(address(bad), None);
        }
    }
}
