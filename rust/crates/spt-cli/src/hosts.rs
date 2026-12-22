use std::net::IpAddr;

pub struct Host {
    pub label: String,
    pub address: String,
}

pub(super) fn parse(list: &str) -> Result<Vec<Host>, String> {
    let list = if list.is_empty() { "127.0.0.1" } else { list };
    let mut hosts = Vec::new();
    for label in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let address = address(label).ok_or("invalid host in --test-hosts or HOSTS")?;
        hosts.push(Host {
            label: label.into(),
            address: address.into(),
        });
    }
    if hosts.is_empty() {
        return Err("no hosts in --test-hosts or HOSTS".into());
    }
    Ok(hosts)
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
