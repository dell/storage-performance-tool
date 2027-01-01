//! Read the nested, schema-merged storage tree. Errors identify settings,
//! never their values. The runtime owns driver routing and workload limits.

use super::{ClientConfig, Credentials, Target};
use crate::options::{Arguments, Checksum, Options as Extras, Users};
use crate::select::{Mode, Note, PER_REQUEST_DNS, ROUND_ROBIN, Selection};
use crate::signing::Secret;
use crate::special::{Document, Special};
use serde_json::Value;
use spt_http::{
    Endpoint, Idle, Options, Tls,
    dns::{self, Resolver},
};
use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};
use std::sync::Arc;
use std::time::Duration;

const SELECTION: &str = "storage.net.endpoint.selection (--endpoint-selection)";
const HOSTNAME: &str = "storage.net.endpoint.hostname (--endpoint-hostname)";
const DNS_SERVER: &str = "storage.net.endpoint.dns.server (--dns-server)";
const RESOLV_CONF: &str = "/etc/resolv.conf";

struct Storage<'a>(&'a Value);

impl<'a> Storage<'a> {
    fn get(&self, path: &str) -> Result<Option<&'a Value>, String> {
        let mut value = self.0;
        for part in path.split('.') {
            let Some(child) = value
                .as_object()
                .ok_or_else(|| format!("invalid storage.{path}"))?
                .get(part)
            else {
                return Ok(None);
            };
            value = child;
        }
        Ok(Some(value))
    }

    fn string(&self, path: &str, default: &'a str) -> Result<&'a str, String> {
        match self.get(path)? {
            None => Ok(default),
            Some(v) => v
                .as_str()
                .ok_or_else(|| format!("expected string at storage.{path}")),
        }
    }

    fn flag(&self, path: &str, default: bool) -> Result<bool, String> {
        match self.get(path)? {
            None => Ok(default),
            Some(v) => v
                .as_bool()
                .ok_or_else(|| format!("expected boolean at storage.{path}")),
        }
    }

    fn int(&self, path: &str, default: i32) -> Result<i32, String> {
        match self.get(path)? {
            None => Ok(default),
            Some(v) => v
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| format!("expected integer at storage.{path}")),
        }
    }

    fn names(&self, path: &str, default: &[&'a str]) -> Result<Vec<&'a str>, String> {
        match self.get(path)? {
            None => Ok(default.to_vec()),
            Some(Value::Array(v)) => v
                .iter()
                .map(|s| {
                    s.as_str()
                        .ok_or_else(|| format!("expected string list at storage.{path}"))
                })
                .collect(),
            _ => Err(format!("expected list at storage.{path}")),
        }
    }

    fn validate(&self) -> Result<(), String> {
        for path in ["net.interfaces", "net.nodeInterfaces", "net.ssl.ciphers"] {
            if self.get(path)?.is_some_and(|v| {
                !v.is_null()
                    && v.as_str() != Some("")
                    && !v.as_array().is_some_and(|a| {
                        if path == "net.interfaces" {
                            spt_core::empty_interface_list(a)
                        } else {
                            a.is_empty()
                        }
                    })
                    && !v.as_object().is_some_and(serde_json::Map::is_empty)
            }) {
                return Err(format!("unsupported storage.{path}"));
            }
        }
        if self.flag("net.interestOpQueued", false)? {
            return Err("unsupported storage.net.interestOpQueued".into());
        }
        if self.int("net.node.connAttemptsLimit", 0)? != 0 {
            return Err("connection retries are unsupported".into());
        }
        for (path, default) in [
            ("net.http.max.chunk.size", 65536),
            ("net.writeSpinCount", 1),
            ("net.bindBacklogSize", 0),
        ] {
            if self.int(path, default)? != default {
                return Err(format!("unsupported storage.{path} override"));
            }
        }
        if !matches!(
            self.string("net.transport", "epoll")?,
            "epoll" | "kqueue" | "nio"
        ) {
            return Err("unsupported storage.net.transport".into());
        }
        Ok(())
    }

    fn entries(&self, path: &str) -> Result<Vec<(&'a str, &'a str)>, String> {
        let wrong = || format!("expected texts by name at storage.{path}");
        match self.get(path)? {
            None | Some(Value::Null) => Ok(Vec::new()),
            Some(all) => (all.as_object().ok_or_else(wrong)?.iter())
                .map(|(name, value)| Ok((name.as_str(), value.as_str().ok_or_else(wrong)?)))
                .collect(),
        }
    }

    /// The lines that every request has. `extras` gets what else is to be
    /// known of them.
    fn headers(&self, version: i32, extras: &mut Extras) -> Result<String, String> {
        let mut agent = "spt-storage-driver-http/4.2.6";
        let mut lines = String::new();
        let mut names = Vec::new();
        for (name, value) in self.entries("net.http.headers")? {
            let lower = name.to_ascii_lowercase();
            let wrong = |what| format!("storage.net.http.headers.{name} {what}");
            if names.contains(&lower) {
                return Err(wrong("is there twice"));
            }
            let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
            if name.is_empty()
                || !name.bytes().all(token)
                || value.len() > 8192
                || !(value.bytes()).all(|b| b.is_ascii_graphic() || b" \t".contains(&b))
            {
                return Err(wrong("has characters that a header cannot have"));
            }
            let value = value.trim();
            let plain = || value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
            match lower.as_str() {
                "connection" if value.eq_ignore_ascii_case("keep-alive") => {}
                // The signer has the time of each request.
                "date" if is_date(value) => {}
                "user-agent" if value.len() > 512 => return Err(wrong("is too long")),
                "user-agent" => agent = value,
                // What is signed for it does not depend on further spaces.
                "content-type" => extras.content_type = Some(plain()),
                own if SET_BY_SPT.contains(&own)
                    || OWN.iter().any(|own| lower.starts_with(own)) =>
                {
                    return Err(wrong("is set by SPT itself"));
                }
                own if own.starts_with("x-amz-checksum-") && extras.checksum.is_some() => {
                    return Err(wrong("cannot be combined with storage.checksum.enabled"));
                }
                _ => {
                    lines.push_str(&format!("{name}: {value}\r\n"));
                    if lower.starts_with("x-amz-") {
                        let value = if version == 4 { plain() } else { value.into() };
                        extras.signed.push((lower.clone(), value));
                    }
                }
            }
            names.push(lower);
        }
        Ok(format!("User-Agent: {agent}\r\n{lines}"))
    }

    /// What only some steps add to their requests, and what their log says
    /// about that.
    fn extras(&self, version: i32) -> Result<(Extras, Vec<Note>), String> {
        let mut extras = Extras::default();
        let mut notes = Vec::new();
        for (path, hint) in [
            ("auth.token", ", a header x-amz-security-token is"),
            ("namespace", ""),
        ] {
            if self.text(path)?.is_some() {
                notes.push((
                    "WARN",
                    format!("storage.{path} is not sent by S3 drivers{hint}"),
                ));
            }
        }
        for path in ["object.fsAccess", "net.http.fsAccess"] {
            if self.flag(path, false)? {
                notes.push((
                    "WARN",
                    format!("storage.{path} has no effect on S3 drivers"),
                ));
            }
        }
        if self.flag("net.http.read.metadata.only", false)? {
            extras.head = true;
            notes.push(("INFO", "Reading metadata only (HEAD requests)".into()));
        }
        if self.flag("checksum.enabled", false)? {
            let name = self.string("checksum.algorithm", "")?;
            let all = Checksum::ALL.iter();
            let Some((_, kind)) = all.clone().find(|(known, _)| *known == name) else {
                let all: Vec<_> = all.map(|(known, _)| *known).collect();
                return Err(format!(
                    "Invalid checksum algorithm at storage.checksum.algorithm, expected one of {}",
                    all.join(", ")
                ));
            };
            extras.checksum = Some(*kind);
            notes.push(("INFO", format!("Checksum algorithm: {name}")));
        }
        let arguments = self.entries("net.http.uri.args")?;
        extras.arguments = Arguments::new(arguments.into_iter())
            .map_err(|what| format!("storage.net.http.uri.args {what}"))?;
        if let Some(file) = self.text("auth.file")? {
            let text = std::fs::read_to_string(file)
                .map_err(|error| format!("cannot read storage.auth.file: {error}"))?;
            let users = Users::parse(&text, version)
                .map_err(|reason| format!("storage.auth.file {reason}"))?;
            let about = format!(
                "Loaded {} credential pairs from the file \"{file}\"",
                users.len()
            );
            notes.push(("INFO", about));
            extras.users = Some(users);
        }
        Ok((extras, notes))
    }

    /// Whether the step is about tags or versions of objects, which its log
    /// has to say.
    fn special(&self, notes: &mut Vec<Note>) -> Result<Option<Arc<Special>>, String> {
        let mut special = Special::default();
        if self.flag("object.tagging.enabled", false)? {
            let wrong = || "expected texts by name at storage.object.tagging.tags".to_owned();
            let all = match self.get("object.tagging.tags")? {
                None | Some(Value::Null) => Vec::new(),
                Some(all) => (all.as_object().ok_or_else(wrong)?.iter())
                    .map(|(name, value)| match value {
                        Value::String(text) => Ok((name.as_str(), text.clone())),
                        Value::Number(_) | Value::Bool(_) => Ok((name.as_str(), value.to_string())),
                        _ => Err(wrong()),
                    })
                    .collect::<Result<_, _>>()?,
            };
            special.tags = Some(Document::tags(&all)?);
            notes.push(("INFO", "S3 Object Tagging Mode Enabled".into()));
        }
        let former = self.flag("net.http.versioning", false)?;
        if former {
            notes.push(("WARN", "The argument \"storage-net-http-versioning\" is the Mongoose name for S3 versioning, use \"storage-object-versioning\" instead".into()));
        }
        if self.flag("object.versioning", false)? || former {
            special.versions = true;
            notes.push(("INFO", "Versioning is enabled. Make sure that if you use input items list it has version ids".into()));
        }
        Ok((special.versions || special.tags.is_some()).then(|| Arc::new(special)))
    }

    fn options(&self) -> Result<Options, String> {
        let idle = self.int("net.timeoutMilliSec", 30000)?;
        let connect = self.int("net.endpoint.connect.timeoutMilliSec", 30000)?;
        let linger = self.int("net.linger", 0)?;
        if idle < 0 || connect <= 0 || !matches!(linger, -1 | 0) {
            return Err("invalid socket timeout or unsupported blocking linger".into());
        }
        let enabled = self.flag("net.ssl.enabled", false)?;
        let mode = self.string("net.ssl.pqcMode", "prefer")?;
        if !matches!(
            mode.trim().to_ascii_lowercase().as_str(),
            "off" | "prefer" | "require"
        ) || (!enabled && mode.trim().eq_ignore_ascii_case("require"))
        {
            return Err("invalid storage.net.ssl.pqcMode or TLS disabled with require".into());
        }
        let tls = if enabled {
            let groups = self.names(
                "net.ssl.namedGroups",
                &["X25519MLKEM768", "x25519", "secp256r1"],
            )?;
            let protocols = self.names("net.ssl.protocols", &["TLSv1.3", "TLSv1.2"])?;
            Some(Tls::native(mode, &groups, &protocols)?)
        } else {
            None
        };
        Ok(Options {
            idle: Duration::from_millis(if idle == 0 { i32::MAX } else { idle } as u64),
            connect: Duration::from_millis(connect as u64),
            nodelay: self.flag("net.tcpNoDelay", true)?,
            keepalive: self.flag("net.keepAlive", true)?,
            reuse_address: self.flag("net.reuseAddr", true)?,
            zero_linger: linger == 0,
            receive_buffer: self
                .int("net.rcvBuf", 0)?
                .try_into()
                .map_err(|_| "negative rcvBuf")?,
            send_buffer: self
                .int("net.sndBuf", 0)?
                .try_into()
                .map_err(|_| "negative sndBuf")?,
            tls,
        })
    }
}

/// In lower case, as those with one of the prefixes in [OWN].
const SET_BY_SPT: [&str; 11] = [
    "authorization",
    "connection",
    "content-length",
    "content-md5",
    "date",
    "expect",
    "host",
    "range",
    "transfer-encoding",
    "x-amz-content-sha256",
    "x-amz-date",
];
const OWN: [&str; 2] = ["x-amz-rdma-", "x-amz-meta-spt-integrity-"];

/// Whether it can be what the shipped value of this header becomes.
fn is_date(text: &str) -> bool {
    let parses = |text: &str| httpdate::parse_http_date(text).is_ok();
    text == "#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}"
        || parses(text)
        || (text.len() == 28
            && text.is_ascii()
            && text.as_bytes()[6] == b' '
            && parses(&format!("{}0{}", &text[..5], &text[5..])))
}

/// What a request can have as its user and as its secret.
pub(super) fn check_user(uid: &str, secret: &str) -> Result<(), &'static str> {
    let plain = |b: u8| b.is_ascii_graphic() && !b",:/".contains(&b);
    if (1..=256).contains(&uid.len())
        && uid.bytes().all(plain)
        && (1..=4096).contains(&secret.len())
    {
        return Ok(());
    }
    Err("S3 requires valid storage.auth.uid and storage.auth.secret")
}

/// The endpoints, and how a request selects its own.
struct Places {
    nodes: Vec<(String, u16)>,
    /// What the nodes are called, if that is not how they are reached.
    hostname: Option<String>,
    mode: Option<(Mode, Vec<Note>)>,
    /// What this host does not have for that.
    lacking: Option<Arc<str>>,
}

impl<'a> Storage<'a> {
    fn text(&self, path: &str) -> Result<Option<&'a str>, String> {
        if self.get(path)?.is_some_and(Value::is_null) {
            return Ok(None);
        }
        Ok(Some(self.string(path, "")?.trim()).filter(|text| !text.is_empty()))
    }

    fn nodes(&self) -> Result<Vec<(String, u16)>, String> {
        let node = |addr: &str| {
            let (host, port) = if addr.parse::<IpAddr>().is_err()
                && !addr.ends_with(']')
                && let Some((h, p)) = addr.rsplit_once(':')
            {
                (h, p.parse::<u16>().map_err(|_| "invalid S3 endpoint port")?)
            } else {
                let port = self.int("net.node.port", 7)?;
                let port = u16::try_from(port).map_err(|_| "invalid storage.net.node.port")?;
                (addr, port)
            };
            let host = host
                .strip_prefix('[')
                .and_then(|h| h.strip_suffix(']'))
                .unwrap_or(host);
            Ok((host.to_owned(), port))
        };
        let addrs = self.names("net.node.addrs", &["127.0.0.1"])?;
        if addrs.is_empty() {
            return Err("expected a storage.net.node.addrs entry".into());
        }
        addrs.into_iter().map(|addr| node(addr.trim())).collect()
    }

    fn places(&self) -> Result<Places, String> {
        let mode = self.text("net.endpoint.selection")?.unwrap_or("default");
        let hostname = self.text("net.endpoint.hostname")?;
        let server = self.text("net.endpoint.dns.server")?;
        let nodes = self.nodes()?;
        if !["default", ROUND_ROBIN, PER_REQUEST_DNS].contains(&mode) {
            return Err(format!(
                "{SELECTION} must be default, round-robin or per-request-dns"
            ));
        }
        if mode != PER_REQUEST_DNS && server.is_some() {
            return Err(format!("{DNS_SERVER} requires per-request-dns selection"));
        }
        if mode == "default" {
            if hostname.is_some() {
                return Err(format!("{HOSTNAME} requires round-robin selection"));
            }
            return Ok(Places {
                nodes,
                hostname: None,
                mode: None,
                lacking: None,
            });
        }
        if self.flag("net.node.slice", false)? {
            return Err(format!(
                "storage.net.node.slice (--slice-endpoints) cannot be combined with {mode} selection"
            ));
        }
        let mut lacking = None;
        let (mode, name, notes) = if mode == ROUND_ROBIN {
            let mut all = Vec::with_capacity(nodes.len());
            for (host, port) in &nodes {
                let address = host.parse::<Ipv4Addr>().map_err(
                    |_| "round-robin endpoints in storage.net.node.addrs must be IPv4 addresses",
                )?;
                let destination = SocketAddrV4::new(address, *port);
                if all.contains(&destination) {
                    return Err("duplicate round-robin endpoint in storage.net.node.addrs".into());
                }
                all.push(destination);
            }
            let name = hostname.map(|name| dns_name(name, HOSTNAME)).transpose()?;
            let about = format!(
                "endpoint selection round-robin over {} destination(s), logical hostname: {}",
                all.len(),
                name.as_deref()
                    .unwrap_or("none (Host is the selected address)")
            );
            let idle = Arc::new(Idle::new(all.len()));
            (Mode::RoundRobin(all, idle), name, vec![("INFO", about)])
        } else {
            if hostname.is_some() {
                return Err(format!(
                    "{HOSTNAME} applies only to round-robin selection, and per-request DNS uses the endpoint hostname"
                ));
            }
            let [(host, port)] = nodes.as_slice() else {
                return Err(format!(
                    "per-request DNS selection requires exactly one endpoint hostname, found {}",
                    nodes.len()
                ));
            };
            let name = dns_name(host, "the per-request DNS endpoint")?;
            let wait = self.int("net.endpoint.dns.timeoutMilliSec", 5000)?;
            let wait = u64::try_from(wait).ok().filter(|ms| *ms > 0).ok_or(
                "storage.net.endpoint.dns.timeoutMilliSec (--dns-timeout) must be positive",
            )?;
            let servers = match server {
                Some(server) => vec![dns_server(server)?],
                None => host_servers().unwrap_or_else(|reason| {
                    lacking = Some(reason.into());
                    Vec::new()
                }),
            };
            let source = ["explicit", "host-configured"][usize::from(server.is_none())];
            let list = servers.iter().map(ToString::to_string).collect::<Vec<_>>();
            let list = list.join(", ");
            let mut notes = vec![(
                "INFO",
                format!(
                    "endpoint selection per-request-dns for {name}:{port} using {source} DNS server(s) [{list}]"
                ),
            )];
            if server.is_none() {
                notes.push(("WARN", format!("Per-request DNS is using this worker's host DNS configuration [{list}]. Resolver caching may prevent each lookup from reaching the DNS load-balancing service; configure a DNS server for direct queries.")));
            }
            let resolver = Resolver::new(&name, servers, Duration::from_millis(wait));
            (Mode::Dns(resolver, *port), Some(name), notes)
        };
        Ok(Places {
            nodes,
            hostname: name,
            mode: Some((mode, notes)),
            lacking,
        })
    }
}

fn host_servers() -> Result<Vec<SocketAddrV4>, String> {
    let servers = match std::fs::read_to_string(RESOLV_CONF) {
        Ok(text) => dns::host_servers(&text),
        Err(_) => {
            return Err(format!(
                "per-request DNS cannot read {RESOLV_CONF}, configure an explicit DNS server"
            ));
        }
    };
    if servers.is_empty() {
        return Err(format!(
            "no usable IPv4 nameserver in {RESOLV_CONF}, configure an explicit DNS server"
        ));
    }
    Ok(servers)
}

fn dns_server(text: &str) -> Result<SocketAddrV4, String> {
    let (host, port) = text.split_once(':').unwrap_or((text, "53"));
    let address = host
        .parse()
        .map_err(|_| format!("{DNS_SERVER} must be an IPv4 address with an optional port"))?;
    let port = port.parse().ok().filter(|port| *port > 0);
    let port = port.ok_or_else(|| format!("{DNS_SERVER} has an invalid port"))?;
    Ok(SocketAddrV4::new(address, port))
}

/// `text` in lower case and without a dot at the end, if a DNS name can be so.
fn dns_name(text: &str, what: &str) -> Result<String, String> {
    let name = text.strip_suffix('.').unwrap_or(text).to_ascii_lowercase();
    if name.parse::<Ipv4Addr>().is_ok() {
        return Err(format!("{what} must be a hostname, not an IP address"));
    }
    let label = |label: &str| {
        (1..=63).contains(&label.len())
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    if name.len() > 253 || !name.split('.').all(label) {
        return Err(format!("{what} is not a valid hostname"));
    }
    Ok(name)
}

impl ClientConfig {
    /// Prepare the path-style S3 endpoints from the merged engine root.
    ///
    /// Supply `storage.auth.uid`, `secret` and `version` (2 or 4), and hosts
    /// in `storage.net.node.addrs` with `storage.net.node.port`. An inline
    /// host port takes precedence. SigV4 uses `storage.region`, then the region
    /// of the first endpoint if that is one of AWS, then us-east-1.
    ///
    /// Enabling `storage.net.ssl.enabled` synchronously loads trusted roots
    /// from the platform or SSL_CERT_FILE/SSL_CERT_DIR. Use `ssl.pqcMode` to
    /// disable, prefer (default), or require X25519MLKEM768 with TLS 1.3.
    /// No connection is opened until Client::connect or the first request.
    pub fn from_config(config: &Value) -> Result<Self, String> {
        let s = Storage(
            config
                .get("storage")
                .ok_or("missing storage configuration")?,
        );
        s.validate()?;
        let version = s.int("auth.version", 2)?;
        let (mut extras, mut notes) = s.extras(version)?;
        let special = s.special(&mut notes)?;
        let text = |path| Ok::<_, String>(s.text(path)?.is_some());
        let named = text("auth.uid")? || text("auth.secret")?;
        let (uid, key) = if let (Some(users), false) = (&extras.users, named) {
            let first = users.first();
            (first.uid.clone(), first.key.clone())
        } else {
            let uid = s.string("auth.uid", "")?;
            let secret = s.string("auth.secret", "")?;
            check_user(uid, secret)?;
            (uid.to_owned(), Secret::new(version, secret)?)
        };
        let places = s.places()?;
        let options = s.options()?;
        let name = places.hostname.as_deref();
        let first = name.unwrap_or(&places.nodes[0].0);
        let normalized = first.trim_end_matches('.').to_ascii_lowercase();
        let inferred = if normalized == "s3.amazonaws.com" {
            Some("us-east-1")
        } else {
            normalized
                .strip_prefix("s3.")
                .and_then(|h| h.strip_suffix(".amazonaws.com"))
                .filter(|r| !r.contains('.'))
        };
        let configured = s.string("region", "")?.trim();
        let region = if configured.is_empty() {
            inferred.unwrap_or("us-east-1")
        } else {
            configured
        };
        if region.is_empty()
            || region.len() > 128
            || !region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        {
            return Err("invalid storage.region".into());
        }
        let location = if inferred.is_some() && region != "us-east-1" {
            format!(
                r#"<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>"#
            )
        } else {
            String::new()
        };
        let mut fixed = s.headers(version, &mut extras)?;
        if matches!(places.mode, Some((Mode::Dns(..), _))) {
            fixed.push_str("Connection: close\r\n");
        }
        let extras = (!extras.is_empty()).then(|| Arc::new(extras));
        let targets = places.nodes.iter().map(|(host, port)| {
            let called = name.unwrap_or(host);
            let credentials = Credentials {
                uid: uid.clone(),
                region: region.into(),
                host: host_header(called, *port, options.tls.is_some(), version),
                fixed: fixed.clone(),
                key: key.clone(),
                options: extras.clone(),
            };
            let endpoint = Endpoint::new(host, *port, options.clone())?.named(called)?;
            Ok::<_, String>(Target {
                endpoint,
                credentials: credentials.into(),
            })
        });
        let targets = targets.collect::<Result<_, _>>()?;
        let selection = (places.mode).map(|(mode, notes)| Selection::new(mode, notes));
        let location = location.into_bytes().into();
        let mut config = Self::new(targets, location, selection);
        config.lacking = places.lacking;
        config.notes = notes.into();
        config.special = special;
        Ok(config)
    }
}

fn host_header(host: &str, port: u16, tls: bool, version: i32) -> String {
    let mut authority = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.into()
    };
    let default_port = if tls { 443 } else { 80 };
    if version != 4 || port != default_port {
        authority.push_str(&format!(":{port}"));
    }
    authority
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config() -> Value {
        json!({"storage": {"auth": {"uid": "example", "secret": "sample", "version": 4},
            "region": "", "net": {"node":{"addrs":["s3.eu-west-2.amazonaws.com"],"port":443},
            "ssl":{"enabled":false, "pqcMode":"prefer","ciphers":null},
            "endpoint":{"selection":"default","hostname":null,"dns":{"server":null}},
            "interfaces":[],"nodeInterfaces":{},
            "http":{"headers":{"Date":"#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}",
                "Connection":"Keep-Alive", "User-Agent":"spt-storage-driver-http/4.2.6"}}}}})
    }

    fn host(config: &ClientConfig) -> &str {
        &config.targets[0].credentials.host
    }

    #[test]
    fn sigv4_omits_only_the_scheme_default_port() {
        assert_eq!(host_header("localhost", 80, true, 4), "localhost:80");
        assert_eq!(host_header("localhost", 443, true, 4), "localhost");
        assert_eq!(host_header("::1", 443, false, 4), "[::1]:443");
        assert_eq!(host_header("::1", 80, false, 4), "[::1]");
        assert_eq!(host_header("localhost", 443, true, 2), "localhost:443");
    }

    #[test]
    fn defaults_and_region_rules() {
        let mut v = config();
        let c = ClientConfig::from_config(&v).unwrap();
        assert_eq!(c.targets[0].credentials.region, "eu-west-2");
        assert_eq!(host(&c), "s3.eu-west-2.amazonaws.com:443");
        v["storage"]["net"]["node"]["port"] = json!(80);
        let plain = ClientConfig::from_config(&v).unwrap();
        assert_eq!(host(&plain), "s3.eu-west-2.amazonaws.com");
        assert!(plain.tls_evidence().is_empty());
        assert!(
            std::str::from_utf8(&c.location)
                .unwrap()
                .contains("<LocationConstraint>eu-west-2</LocationConstraint>")
        );
        v["storage"]["net"]["node"]["addrs"] = json!(["localhost:9001"]);
        let c = ClientConfig::from_config(&v).unwrap();
        assert_eq!(host(&c), "localhost:9001");
        assert_eq!(c.targets[0].credentials.region, "us-east-1");
        assert!(c.location.is_empty());
        let s = Storage(&v["storage"]);
        let options = s.options().unwrap();
        assert!(
            options.nodelay && options.keepalive && options.zero_linger && options.reuse_address
        );
        assert_eq!(options.idle, Duration::from_secs(30));
        assert!(options.tls.is_none());
        v["storage"]["net"]["timeoutMilliSec"] = json!(0);
        assert_eq!(
            Storage(&v["storage"]).options().unwrap().idle.as_millis(),
            i32::MAX as u128
        );
    }

    #[test]
    fn a_content_type_is_sent_as_it_is_signed() {
        let mut v = config();
        let kind = json!("  text/plain;  charset=\tutf-8 ");
        v["storage"]["net"]["http"]["headers"]["content-Type"] = kind;
        let config = ClientConfig::from_config(&v).unwrap();
        let options = config.targets[0].credentials.options.as_ref().unwrap();
        let kind = options.content_type.as_deref();
        assert_eq!(kind, Some("text/plain; charset= utf-8"));
    }

    #[test]
    fn cleared_interfaces_use_the_default_route() {
        let mut v = config();
        for list in [json!([]), json!([""]), json!(["  "]), Value::Null] {
            v["storage"]["net"]["interfaces"] = list;
            ClientConfig::from_config(&v).unwrap();
        }
        for list in [json!(["", ""]), json!(["lo", ""]), json!([null])] {
            v["storage"]["net"]["interfaces"] = list;
            assert!(ClientConfig::from_config(&v).is_err());
        }
    }

    #[test]
    fn unsupported_or_mistyped_config_fails_without_echoing_values() {
        for (path, value) in [
            ("/auth/version", json!(3)),
            ("/auth/uid", json!("private\r\nInjected:")),
            ("/auth/secret", Value::Null),
            ("/auth/file", json!("/private/users")),
            ("/net/node/addrs", json!([])),
            ("/net/node/addrs", json!(["localhost", "private:0"])),
            ("/net/node/port", json!(0)),
            ("/net/node/addrs", json!(["http://private"])),
            ("/net/interfaces", json!(["private"])),
            ("/net/endpoint/selection", json!("private")),
            ("/net/endpoint/selection", json!("round-robin")),
            ("/net/endpoint/hostname", json!("private")),
            ("/net/endpoint/dns/server", json!("192.0.2.1")),
            ("/net/ssl", json!("private")),
            ("/net/ssl/enabled", json!("true")),
            ("/net/ssl/pqcMode", json!("require")),
            ("/net/ssl/pqcMode", json!("invalid")),
            ("/net/ssl/ciphers", json!(["private"])),
            ("/net/linger", json!(5)),
            ("/net/timeoutMilliSec", json!(-1)),
            ("/net/transport", json!("io_uring")),
            ("/net/http/max/chunk/size", json!(127)),
            (
                "/checksum",
                json!({"enabled": true, "algorithm": "private"}),
            ),
            (
                "/object/tagging",
                json!({"enabled": true, "tags": {"a": "<private"}}),
            ),
            (
                "/object/tagging",
                json!({"enabled": true, "tags": ["private"]}),
            ),
            ("/net/interestOpQueued", json!(true)),
            ("/region", json!("private\r\nInjected:")),
            ("/net/http/headers", json!({"Host":"private"})),
            ("/net/http/headers", json!({"Date":"private"})),
            ("/net/http/headers", json!({"X-A":"a\r\nprivate: b"})),
            ("/net/http/headers", json!({"X(A)":"private"})),
            ("/net/http/headers", json!({"":"private"})),
            (
                "/net/http/headers",
                json!({"User-Agent":"private".repeat(99)}),
            ),
            (
                "/net/http/headers",
                json!({"X-Amz-Meta-SPT-Integrity-Size":"private"}),
            ),
            (
                "/net/http/headers",
                json!({"X-A":"private", "x-a": "private"}),
            ),
            ("/net/http/uri", json!({"args": {"a": "not private"}})),
        ] {
            let mut v = config();
            let mut current = &mut v["storage"];
            for part in path[1..].split('/') {
                current = &mut current[part];
            }
            *current = value;
            let err = ClientConfig::from_config(&v)
                .err()
                .unwrap_or_else(|| panic!("accepted {path}"));
            assert!(!err.contains("private") && !err.contains("sample"));
        }
    }
}
