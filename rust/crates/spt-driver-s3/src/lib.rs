//! Single-endpoint path-style S3 requests for a Tokio current-thread shard.
//! Build a configuration once before starting workers to share TLS trust and
//! session state. Each client owns a single sequential HTTP connection.

mod config;
pub mod delete;
pub mod list;
pub mod range;
#[cfg(feature = "rdma")]
pub mod rdma;
mod signing;

use serde_json::Value;
use signing::{Credentials, Extended, Query, Signer};
pub use spt_http::{SharedTrust, Visitor};
use std::fmt;
use std::sync::Arc;
use std::time::SystemTime;

/// The longest object key that S3 allows, in bytes.
pub const MAX_KEY: usize = 1024;

#[derive(Clone)]
pub struct ClientConfig {
    endpoint: spt_http::Endpoint,
    credentials: Arc<Credentials>,
    location: Arc<[u8]>,
}

impl ClientConfig {
    pub fn port(&self) -> u16 {
        self.endpoint.port()
    }

    /// Use the resolved endpoint for administrative requests without selecting a NIC.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub fn control_ipv4(mut self, remote: std::net::Ipv4Addr) -> Self {
        self.endpoint = self.endpoint.control_ipv4(remote);
        self
    }

    /// Freeze the physical route without changing the signing authority or TLS name.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub fn bind_ipv4(
        mut self,
        device: &str,
        source: std::net::Ipv4Addr,
        remote: std::net::Ipv4Addr,
    ) -> Result<Self, String> {
        self.endpoint = self.endpoint.bind_ipv4(device, source, remote)?;
        Ok(self)
    }

    /// One line for each distinct TLS negotiation across all clients and
    /// reconnects using this configuration. Inspect after the step has ended.
    pub fn tls_evidence(&self) -> Vec<String> {
        self.endpoint.tls_evidence()
    }

    pub fn client(&self) -> Client {
        Client {
            config: self.clone(),
            connection: self.endpoint.connection(),
            signer: Signer::default(),
            latency_us: 0,
            ttfb_us: 0,
            path: String::with_capacity(256),
            query: String::new(),
            head: String::with_capacity(768),
        }
    }
}

pub struct Client {
    config: ClientConfig,
    connection: spt_http::Connection,
    signer: Signer,
    latency_us: u64,
    ttfb_us: u64,
    path: String,
    query: String,
    head: String,
}

/// An object request beyond a plain whole-object transfer.
#[derive(Clone, Copy)]
pub struct Object<'a> {
    /// Raw UTF-8 `/bucket/key`, with no pre-escaping.
    pub path: &'a str,
    /// Raw version ID. Empty means the latest version.
    pub version: &'a str,
    /// Lower-case names after `x-amz-date`, in alphabetical order.
    pub headers: &'a [(String, String)],
}

impl<'a> Object<'a> {
    /// The latest version, without additional headers.
    pub fn plain(path: &'a str) -> Self {
        Self {
            path,
            version: "",
            headers: &[],
        }
    }

    fn extend<'b>(&self, length: usize, encoded: &'b mut String) -> Extended<'b>
    where
        'a: 'b,
    {
        Extended {
            length,
            query: (!self.version.is_empty()).then(|| {
                encoded.clear();
                encoded.push_str("versionId=");
                encode::<false>(self.version, encoded);
                Query {
                    encoded,
                    resource: ("?versionId=", self.version),
                }
            }),
            headers: self.headers,
        }
    }
}

/// Safe to retain in step results, without a path, response body or credentials.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestError {
    /// A complete response with an unexpected status for this operation.
    Http(u16),
    /// No complete response, including local request validation failures.
    Transport,
    /// The server answered with another version than the requested one.
    WrongVersion,
    /// The object is intact, but it is not the one that was selected.
    WrongSize,
    /// A page of a listing that cannot be trusted, and why.
    Listing(&'static str),
    /// An answer to a ranged read that does not have exactly that range.
    Range(&'static str),
    /// The object has no such range, so nothing was requested.
    NoRange(&'static str),
    /// Objects that a request for several was not able to delete, and why.
    Delete(&'static str),
    /// The server ignored or refused the RDMA offer.
    RdmaDeclined,
    /// The server accepted the offer, but its reply breaks the contract.
    RdmaProtocol,
    RdmaTimeout,
    /// No registered buffer for the operation.
    RdmaPreparation,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status) => write!(f, "HTTP {status}"),
            Self::Transport => f.write_str("transport failure"),
            Self::WrongVersion => f.write_str("the server returned another object version"),
            Self::WrongSize => f.write_str("the object has another size than in its manifest"),
            Self::Listing(reason) => write!(f, "invalid object listing, {reason}"),
            Self::Range(reason) => write!(f, "invalid answer to a ranged read, {reason}"),
            Self::NoRange(reason) => write!(f, "no range to read, {reason}"),
            Self::Delete(reason) => f.write_str(reason),
            Self::RdmaDeclined => f.write_str("RDMA declined by the server"),
            Self::RdmaProtocol => f.write_str("invalid RDMA reply"),
            Self::RdmaTimeout => f.write_str("RDMA request timed out"),
            Self::RdmaPreparation => f.write_str("RDMA buffer preparation failed"),
        }
    }
}

impl std::error::Error for RequestError {}

impl Client {
    pub fn from_config(config: &Value) -> Result<Self, String> {
        Ok(ClientConfig::from_config(config)?.client())
    }

    pub fn try_reuse(&mut self) -> bool {
        self.connection.try_reuse()
    }

    pub async fn connect(&mut self) -> Result<(), String> {
        self.connection.connect().await
    }

    pub fn tls_evidence(&self) -> Option<&str> {
        self.connection.tls_evidence()
    }

    /// Time from request flush to the first byte of the last response.
    pub fn latency_us(&self) -> u64 {
        self.latency_us
    }

    /// Time from starting HTTP writes to the first byte of the last response.
    pub fn ttfb_us(&self) -> u64 {
        self.ttfb_us
    }

    /// Return false only for an explicit 404. Never turn access denial,
    /// redirects or an unavailable target into a provisioning attempt.
    pub async fn bucket_exists(&mut self, path: &str) -> Result<bool, String> {
        match self.send::<false>("HEAD", path, &[]).await?.status {
            200 => Ok(true),
            404 => Ok(false),
            status => Err(format!("S3 HEAD returned HTTP {status}")),
        }
    }

    /// Pass the raw UTF-8 path, including the bucket, with no pre-escaping.
    /// A PUT to /bucket with an empty body provisions it. Return object bytes
    /// only, excluding HTTP framing, error bodies and bucket setup XML.
    pub async fn request(&mut self, method: &str, path: &str, body: &[u8]) -> Result<u64, String> {
        let response = self.send::<false>(method, path, body).await?;
        Self::transferred(method, body, response)
            .map_err(|err| format!("S3 {method} returned {err}"))
    }

    /// Like [`Self::request`], with a bounded failure category for operation accounting.
    pub async fn request_typed(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        self.send_typed::<false>(method, path, body).await
    }

    /// Send on the connection acquired before the engine's dispatch claim.
    pub async fn request_connected(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        self.send_typed::<true>(method, path, body).await
    }

    /// Request one object and show the response to `visit`. `ACQUIRED` uses
    /// only the connection from before the engine's dispatch claim.
    pub async fn request_object<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        object: Object<'_>,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<u64, RequestError> {
        if self
            .prepare_path(method, object.path, body)
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        self.signer.headers(
            &self.config.credentials,
            method,
            &self.path,
            object.extend(body.len(), &mut self.query),
            SystemTime::now(),
            &mut self.head,
        );
        let response = self.exchange::<ACQUIRED>(body, visit).await?;
        Self::transferred(method, body, response)
    }

    /// Get one page of the objects in `/bucket`.
    pub async fn list<const ACQUIRED: bool>(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        // Like any request for a bucket itself.
        if !self
            .prepare_path("HEAD", bucket, &[])
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        let payload = Extended {
            length: 0,
            query: Some(request.query(&mut self.query)),
            headers: &[],
        };
        self.signer.headers(
            &self.config.credentials,
            "GET",
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        );
        let mut body = list::Body::default();
        match self.exchange::<ACQUIRED>(&[], &mut body).await?.status {
            200 => body.page(&request).map_err(RequestError::Listing),
            status => Err(RequestError::Http(status)),
        }
    }

    /// Send the finished head.
    async fn exchange<const ACQUIRED: bool>(
        &mut self,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<spt_http::Response, RequestError> {
        if !ACQUIRED {
            self.connection
                .connect()
                .await
                .map_err(|_| RequestError::Transport)?;
        }
        let response = self
            .connection
            .request_connected_visited(self.head.as_bytes(), body, visit)
            .await
            .map_err(|_| RequestError::Transport)?;
        self.latency_us = response.latency_us;
        self.ttfb_us = response.ttfb_us;
        Ok(response)
    }

    async fn send_typed<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        match self.send::<ACQUIRED>(method, path, body).await {
            Ok(response) => Self::transferred(method, body, response),
            Err(_) => Err(RequestError::Transport),
        }
    }

    #[inline(always)]
    fn transferred(
        method: &str,
        body: &[u8],
        response: spt_http::Response,
    ) -> Result<u64, RequestError> {
        match (method, response.status) {
            ("HEAD", 200) => Ok(0),
            ("GET", 200) => Ok(response.bytes),
            ("PUT", 200 | 201 | 204) => Ok(body.len() as u64),
            ("DELETE", 200 | 204) => Ok(0),
            _ => Err(RequestError::Http(response.status)),
        }
    }

    async fn send<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<spt_http::Response, String> {
        let bucket = self.prepare_path(method, path, body)?;
        let payload = if bucket && method == "PUT" {
            &self.config.location
        } else {
            body
        };
        self.signer.headers(
            &self.config.credentials,
            method,
            &self.path,
            payload.len(),
            SystemTime::now(),
            &mut self.head,
        );
        let response = if ACQUIRED {
            self.connection
                .request_connected(self.head.as_bytes(), payload)
                .await?
        } else {
            self.connection
                .request(self.head.as_bytes(), payload)
                .await?
        };
        self.latency_us = response.latency_us;
        self.ttfb_us = response.ttfb_us;
        Ok(response)
    }

    /// Validate and encode once, returning whether this names the bucket itself.
    #[inline]
    fn prepare_path(&mut self, method: &str, path: &str, body: &[u8]) -> Result<bool, String> {
        self.latency_us = 0;
        self.ttfb_us = 0;
        let (_, key) = split(path)?;
        let valid = match key {
            None => matches!(method, "PUT" | "HEAD") && body.is_empty(),
            Some(key) => {
                (1..=MAX_KEY).contains(&key.len())
                    && (method == "PUT"
                        || (matches!(method, "GET" | "HEAD" | "DELETE") && body.is_empty()))
            }
        };
        if !valid {
            return Err("expected an S3 object PUT, GET, HEAD, DELETE or bucket HEAD/PUT".into());
        }
        self.path.clear();
        encode::<true>(path, &mut self.path);
        Ok(key.is_none())
    }
}

/// The bucket of a request path, and the key if it has one.
#[inline]
fn split(path: &str) -> Result<(&str, Option<&str>), &'static str> {
    let target = path.strip_prefix('/').ok_or("expected /bucket/key")?;
    let (bucket, key) = target
        .split_once('/')
        .map_or((target, None), |(b, k)| (b, Some(k)));
    if bucket.is_empty()
        || bucket.len() > 255
        || !bucket
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
    {
        return Err("invalid S3 bucket name");
    }
    Ok((bucket, key))
}

/// Whether S3 can have an object at this request path.
pub fn is_object(path: &str) -> bool {
    matches!(split(path), Ok((_, Some(key))) if (1..=MAX_KEY).contains(&key.len()))
}

/// Append `text`, with everything percent-encoded except unreserved
/// characters and, in a path, slashes.
fn encode<const PATH: bool>(text: &str, out: &mut String) {
    const HEX: &[u8] = b"0123456789ABCDEF";
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) || (PATH && b == b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 15) as usize]));
        }
    }
}
