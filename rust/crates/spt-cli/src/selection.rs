//! How each request gets to one of the endpoints.
use crate::{delete::duration, replay::Selection};

const MODES: &str = "--endpoint-selection round-robin or per-request-dns";

#[derive(clap::Args, Default)]
pub(super) struct SelectionFlags {
    /// Endpoint of each request: default keeps connections, round-robin takes the next IPv4 address of --endpoints, per-request-dns looks up its single hostname.
    #[arg(long, value_name = "MODE")]
    endpoint_selection: Option<String>,
    /// Hostname for HTTP, signatures and TLS in round-robin mode, instead of the address.
    #[arg(long, value_name = "NAME")]
    endpoint_hostname: Option<String>,
    /// The only server for per-request-dns, instead of those of the worker's host.
    #[arg(long, value_name = "IPV4[:PORT]")]
    dns_server: Option<String>,
    /// Limit for a whole lookup in per-request-dns mode (default 5s).
    #[arg(long, value_name = "DURATION")]
    dns_timeout: Option<String>,
    /// Limit for a TCP connect in both modes (default 30s).
    #[arg(long, value_name = "DURATION")]
    endpoint_connect_timeout: Option<String>,
}

fn millis(flag: &str, text: &str) -> Result<i32, String> {
    let nanos = duration(flag, text)?;
    let whole = nanos > 0 && nanos % 1_000_000 == 0;
    (i32::try_from(nanos / 1_000_000).ok().filter(|_| whole)).ok_or_else(|| {
        format!(
            "{flag} must be a whole number of milliseconds from 1 to {}",
            i32::MAX
        )
    })
}

impl SelectionFlags {
    /// What they say that an archived run can have said too.
    pub fn known(&self) -> Result<Selection, String> {
        let limit = |flag: &str, text: &Option<String>| {
            let text = text.as_deref().map(str::trim);
            text.map(|text| millis(flag, text)).transpose()
        };
        Ok(Selection {
            mode: self.endpoint_selection.clone(),
            dns_timeout: limit("--dns-timeout", &self.dns_timeout)?,
            connect_timeout: limit("--endpoint-connect-timeout", &self.endpoint_connect_timeout)?,
        })
    }

    /// Take what they do not say from an archived run.
    pub fn add(&mut self, more: Selection) {
        let limit = |limit: Option<i32>| limit.map(|millis| format!("{millis}ms"));
        for (flag, value) in [
            (&mut self.endpoint_selection, more.mode),
            (&mut self.dns_timeout, limit(more.dns_timeout)),
            (
                &mut self.endpoint_connect_timeout,
                limit(more.connect_timeout),
            ),
        ] {
            if flag.is_none() {
                *flag = value;
            }
        }
    }

    /// The settings that the flags stand for, if there is a selection. The
    /// engine checks them together with the endpoints.
    pub fn settings(&self) -> Result<Vec<String>, String> {
        let given = [
            ("--endpoint-hostname", "hostname", &self.endpoint_hostname),
            ("--dns-server", "dns-server", &self.dns_server),
            ("--dns-timeout", "dns-timeoutMilliSec", &self.dns_timeout),
            (
                "--endpoint-connect-timeout",
                "connect-timeoutMilliSec",
                &self.endpoint_connect_timeout,
            ),
        ];
        let given = given
            .into_iter()
            .filter_map(|(flag, name, value)| Some((flag, name, value.as_deref()?.trim())));
        let mode = self.endpoint_selection.as_deref().unwrap_or("").trim();
        if matches!(mode, "" | "default") {
            return match given.into_iter().next() {
                // It would have no effect.
                Some((flag, ..)) => Err(format!("{flag} requires {MODES}")),
                None => Ok(Vec::new()),
            };
        }
        let set = |name: &str, value: &str| format!("--storage-net-endpoint-{name}={value}");
        let mut settings = vec![set("selection", mode)];
        for (flag, name, value) in given {
            if name.ends_with("MilliSec") {
                if flag == "--dns-timeout" && mode == "round-robin" {
                    return Err(format!(
                        "{flag} requires --endpoint-selection per-request-dns"
                    ));
                }
                settings.push(set(name, &millis(flag, value)?.to_string()));
            } else if !value.is_empty() {
                settings.push(set(name, value));
            }
        }
        Ok(settings)
    }
}

#[test]
fn a_limit_is_in_whole_milliseconds() {
    assert_eq!(millis("--x", "1m2.5s"), Ok(62_500));
    assert_eq!(millis("--x", "2147483647ms"), Ok(i32::MAX));
    for bad in ["0", "0s", "-1s", "1500us", "2147483648ms", "5", "", "1y"] {
        let error = millis("--x", bad).unwrap_err();
        assert!(error.contains("--x"), "{bad}: {error}");
    }
}
