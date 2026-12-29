//! Read the nested, schema-merged storage tree. Errors identify settings,
//! never their values. The runtime owns driver routing and workload limits.

use super::{ClientConfig, Credentials};
use crate::signing::Secret;
use serde_json::Value;
use spt_http::{Endpoint, Options, Tls};
use std::net::IpAddr;
use std::time::Duration;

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
        if self.string("net.endpoint.selection", "default")? != "default" {
            return Err("only default S3 endpoint selection is supported".into());
        }
        for path in [
            "auth.file",
            "auth.token",
            "namespace",
            "net.endpoint.hostname",
            "net.endpoint.dns.server",
            "net.interfaces",
            "net.nodeInterfaces",
            "net.http.uri.args",
            "net.ssl.ciphers",
        ] {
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
        for path in [
            "checksum.enabled",
            "object.tagging.enabled",
            "object.versioning",
            "object.fsAccess",
            "net.http.read.metadata.only",
            "net.http.versioning",
            "net.http.fsAccess",
            "net.node.slice",
            "net.interestOpQueued",
        ] {
            if self.flag(path, false)? {
                return Err(format!("unsupported storage.{path}"));
            }
        }
        if self.int("net.node.connAttemptsLimit", 0)? != 0 {
            return Err("connection retries are unsupported".into());
        }
        for (path, default) in [
            ("net.http.max.chunk.size", 65536),
            ("net.writeSpinCount", 1),
            ("net.bindBacklogSize", 0),
            ("net.endpoint.dns.timeoutMilliSec", 5000),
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

    fn user_agent(&self) -> Result<String, String> {
        let mut agent = "spt-storage-driver-http/4.2.6";
        if let Some(headers) = self.get("net.http.headers")? {
            for (name, value) in headers.as_object().ok_or("invalid HTTP headers")? {
                match (name.as_str(), value.as_str()) {
                    ("Connection", Some(v)) if v.eq_ignore_ascii_case("keep-alive") => (),
                    ("Date", Some("#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}")) => (),
                    // spt-config resolves the shipped initializer. The signer
                    // refreshes the request timestamp independently.
                    ("Date", Some(v))
                        if httpdate::parse_http_date(v).is_ok()
                            || (v.len() == 28
                                && v.is_ascii()
                                && v.as_bytes()[6] == b' '
                                && httpdate::parse_http_date(&format!(
                                    "{}0{}",
                                    &v[..5],
                                    &v[5..]
                                ))
                                .is_ok()) => {}
                    ("User-Agent", Some(v))
                        if v.len() <= 512
                            && v.bytes().all(|b| b.is_ascii_graphic() || b == b' ') =>
                    {
                        agent = v
                    }
                    _ => return Err("unsupported storage.net.http.headers".into()),
                }
            }
        }
        Ok(agent.to_owned())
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

impl ClientConfig {
    /// Prepare a single path-style S3 endpoint from the merged engine root.
    ///
    /// Supply `storage.auth.uid`, `secret` and `version` (2 or 4), and a single
    /// host in `storage.net.node.addrs` with `storage.net.node.port`. An inline
    /// host port takes precedence. SigV4 uses `storage.region`, then the AWS
    /// endpoint region, then us-east-1.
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
        let uid = s.string("auth.uid", "")?;
        let secret = s.string("auth.secret", "")?;
        if uid.is_empty()
            || uid.len() > 256
            || !uid
                .bytes()
                .all(|b| b.is_ascii_graphic() && !b",:/".contains(&b))
            || secret.is_empty()
            || secret.len() > 4096
        {
            return Err("S3 requires valid storage.auth.uid and storage.auth.secret".into());
        }
        let version = s.int("auth.version", 2)?;
        let key = Secret::new(version, secret)?;
        let addrs = s.names("net.node.addrs", &["127.0.0.1"])?;
        let [addr] = addrs.as_slice() else {
            return Err("expected one storage.net.node.addrs entry".into());
        };
        let (host, port) = if addr.parse::<IpAddr>().is_err()
            && !addr.ends_with(']')
            && let Some((h, p)) = addr.rsplit_once(':')
        {
            (h, p.parse::<u16>().map_err(|_| "invalid S3 endpoint port")?)
        } else {
            (
                *addr,
                u16::try_from(s.int("net.node.port", 7)?)
                    .map_err(|_| "invalid storage.net.node.port")?,
            )
        };
        let host = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        let options = s.options()?;
        let authority = host_header(host, port, options.tls.is_some(), version);
        let endpoint = Endpoint::new(host, port, options)?;
        let normalized = host.trim_end_matches('.').to_ascii_lowercase();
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
        Ok(Self {
            endpoint,
            credentials: Credentials {
                uid: uid.into(),
                region: region.into(),
                host: authority,
                agent: s.user_agent()?,
                key,
            }
            .into(),
            location: location.into_bytes().into(),
        })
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
        assert_eq!(c.credentials.region, "eu-west-2");
        assert_eq!(c.credentials.host, "s3.eu-west-2.amazonaws.com:443");
        v["storage"]["net"]["node"]["port"] = json!(80);
        let plain = ClientConfig::from_config(&v).unwrap();
        assert_eq!(plain.credentials.host, "s3.eu-west-2.amazonaws.com");
        assert!(plain.tls_evidence().is_empty());
        assert!(
            std::str::from_utf8(&c.location)
                .unwrap()
                .contains("<LocationConstraint>eu-west-2</LocationConstraint>")
        );
        v["storage"]["net"]["node"]["addrs"] = json!(["localhost:9001"]);
        let c = ClientConfig::from_config(&v).unwrap();
        assert_eq!(c.credentials.host, "localhost:9001");
        assert_eq!(c.credentials.region, "us-east-1");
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
            ("/auth/token", json!("private")),
            ("/net/node/addrs", json!(["private", "other"])),
            ("/net/node/port", json!(0)),
            ("/net/node/addrs", json!(["http://private"])),
            ("/net/interfaces", json!(["private"])),
            ("/net/endpoint/selection", json!("round-robin")),
            ("/net/endpoint/selection", json!("per-request-dns")),
            ("/net/ssl", json!("private")),
            ("/net/ssl/enabled", json!("true")),
            ("/net/ssl/pqcMode", json!("require")),
            ("/net/ssl/pqcMode", json!("invalid")),
            ("/net/ssl/ciphers", json!(["private"])),
            ("/net/linger", json!(5)),
            ("/net/timeoutMilliSec", json!(-1)),
            ("/net/transport", json!("io_uring")),
            ("/net/http/max/chunk/size", json!(127)),
            ("/checksum/enabled", json!(true)),
            ("/object/versioning", json!(true)),
            ("/region", json!("private\r\nInjected:")),
            ("/net/http/headers", json!({"Host":"private"})),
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
