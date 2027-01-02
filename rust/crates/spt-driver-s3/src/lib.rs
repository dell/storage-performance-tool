//! Path-style S3 requests for a Tokio current-thread shard. Build a
//! configuration once before starting workers to share TLS trust and session
//! state. Each client owns a single sequential HTTP connection.

mod config;
pub mod delete;
pub mod list;
pub mod multipart;
mod options;
pub mod pieces;
pub mod range;
#[cfg(feature = "rdma")]
pub mod rdma;
pub mod sdk;
mod select;
pub mod service;
mod signing;
mod special;
mod trace;
pub use trace::status_of;

pub use options::Checksum;
use sdk::{Sdk, Sender, What};
pub use select::Note;
use select::Selection;
use serde_json::Value;
use signing::{Credentials, Extended, Query, Signer, Unmade};
use special::Special;
pub use special::{Named, Versioning};
pub use spt_http::{SharedTrust, Visitor};
use std::fmt;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::time::SystemTime;

/// The longest object key that S3 allows, in bytes.
pub const MAX_KEY: usize = 1024;
/// More than any storage system allows for the name of a bucket.
pub const MAX_BUCKET: usize = 255;

#[derive(Clone)]
struct Target {
    endpoint: spt_http::Endpoint,
    credentials: Arc<Credentials>,
}

/// Clones belong to the same step, whose clients share the endpoints.
#[derive(Clone)]
pub struct ClientConfig {
    targets: Arc<Vec<Target>>,
    location: Arc<[u8]>,
    /// The target of the next client, which stays there while it can connect.
    next: Arc<AtomicUsize>,
    /// How often that was not possible, for each target.
    missed: Arc<Mutex<Vec<u64>>>,
    /// Only if each request selects its target.
    selection: Option<Arc<Selection>>,
    /// What this host lacks for that.
    lacking: Option<Arc<str>>,
    /// What the settings mean for the requests.
    notes: Arc<[Note]>,
    /// Only for the steps about tags or versions of objects.
    special: Option<Arc<Special>>,
    /// Only if the requests leave rows in the trace of a step.
    tracing: Option<trace::Tracing>,
    /// What sends the requests about objects instead of the client itself.
    sdk: Option<Arc<dyn Sdk>>,
}

impl ClientConfig {
    fn new(targets: Vec<Target>, location: Arc<[u8]>, selection: Option<Selection>) -> Self {
        let config = Self {
            missed: Arc::new(Mutex::new(vec![0; targets.len()])),
            targets: Arc::new(targets),
            location,
            next: Arc::default(),
            selection: selection.map(Arc::new),
            lacking: None,
            notes: Arc::default(),
            special: None,
            tracing: None,
            sdk: None,
        };
        config.connecting()
    }

    /// With what the selection does with each connection.
    fn connecting(mut self) -> Self {
        if let Some(selection) = &self.selection {
            for (place, target) in Arc::make_mut(&mut self.targets).iter_mut().enumerate() {
                let after = selection.after(place);
                target.endpoint = target.endpoint.clone().after(after);
            }
        }
        self
    }

    /// Have an SDK send the requests about objects.
    pub fn with_sdk(mut self, sdk: Arc<dyn Sdk>) -> Self {
        self.sdk = Some(sdk);
        self
    }

    /// The URL of each endpoint, and its region.
    pub fn sites(&self) -> Vec<(String, String)> {
        let sites = self.targets.iter().map(|target| {
            let scheme = if target.endpoint.is_secure() {
                "https"
            } else {
                "http"
            };
            let Credentials { host, region, .. } = &*target.credentials;
            (format!("{scheme}://{host}"), region.clone())
        });
        sites.collect()
    }

    /// For the few requests beside the operations of a step. Neither their
    /// turns nor what they could not reach has anything to do with those, nor
    /// has an SDK or a trace.
    pub fn apart(&self) -> Self {
        let mut config = self.clone();
        config.sdk = None;
        config.tracing = None;
        config.selection = (config.selection).map(|selection| Arc::new(selection.aside()));
        config.next = Arc::default();
        config.missed = Arc::new(Mutex::new(vec![0; config.targets.len()]));
        config.connecting()
    }

    /// Whether this host can send the requests. Another one may be able to if
    /// this is not.
    pub fn ready(&self) -> Result<(), String> {
        self.lacking
            .as_ref()
            .map_or(Ok(()), |reason| Err(reason.to_string()))
    }

    /// Whether each request selects its endpoint, and so can need a lookup or
    /// another connection that does not belong to its time.
    pub fn selects(&self) -> bool {
        self.selection.is_some()
    }

    /// What the log of a step says about its requests before the first one.
    pub fn introduction(&self) -> Vec<Note> {
        let selection = self.selection.iter();
        let notes = selection.flat_map(|selection| selection.about.iter());
        let sdk = self.sdk.iter().flat_map(|sdk| sdk.introduction());
        notes.chain(&*self.notes).cloned().chain(sdk).collect()
    }

    /// Likewise after its last request.
    pub fn summary(&self) -> Vec<Note> {
        if let Some(selection) = &self.selection {
            return vec![("INFO", selection.summary())];
        }
        if let Some(sdk) = &self.sdk {
            return sdk.summary();
        }
        let missed = self.missed.lock().unwrap();
        let missed = missed.iter().zip(&*self.targets);
        let missed = missed.filter(|(n, _)| **n > 0);
        missed
            .map(|(n, target)| {
                let host = &target.credentials.host;
                let text = format!("{n} attempt(s) to connect to {host} failed, and its clients went on to the next endpoint");
                ("WARN", text)
            })
            .collect()
    }

    /// Whether the objects have versions, and their names can have these.
    pub fn versions(&self) -> bool {
        (self.special.as_ref()).is_some_and(|special| special.versions)
    }

    /// Whether the requests are for the tags of the objects.
    pub fn tags(&self) -> bool {
        (self.special.as_ref()).is_some_and(|special| special.tags.is_some())
    }

    /// Of the first endpoint.
    pub fn port(&self) -> u16 {
        self.targets[0].endpoint.port()
    }

    fn change(
        &mut self,
        change: impl Fn(spt_http::Endpoint) -> Result<spt_http::Endpoint, String>,
    ) -> Result<(), String> {
        for target in Arc::make_mut(&mut self.targets) {
            target.endpoint = change(target.endpoint.clone())?;
        }
        Ok(())
    }

    /// Use the resolved endpoint for administrative requests without selecting a NIC.
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub fn control_ipv4(mut self, remote: std::net::Ipv4Addr) -> Self {
        let _ = self.change(|endpoint| Ok(endpoint.control_ipv4(remote)));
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
        self.change(|endpoint| endpoint.bind_ipv4(device, source, remote))?;
        Ok(self)
    }

    /// One line for each distinct TLS negotiation across all clients and
    /// reconnects using this configuration. Inspect after the step has ended.
    pub fn tls_evidence(&self) -> Vec<String> {
        let all = self.targets.iter().flat_map(|t| t.endpoint.tls_evidence());
        let distinct: std::collections::BTreeSet<_> = all.collect();
        distinct.into_iter().collect()
    }

    pub fn client(&self) -> Client {
        let place = match &self.selection {
            None => self.next.fetch_add(1, Relaxed) % self.targets.len(),
            Some(selection) => {
                selection.join();
                0
            }
        };
        let target = &self.targets[place];
        Client {
            sender: self.sdk.as_ref().map(|sdk| sdk.sender()),
            config: self.clone(),
            place,
            refused: false,
            credentials: target.credentials.clone(),
            connection: target.endpoint.connection(),
            signer: Signer::default(),
            latency_us: 0,
            ttfb_us: 0,
            path: String::with_capacity(256),
            query: String::new(),
            head: String::with_capacity(768),
            unmade: None,
            tracer: self.tracer(),
        }
    }
}

pub struct Client {
    config: ClientConfig,
    place: usize,
    /// [Self::prepare] was not able to connect.
    refused: bool,
    /// Of the target at that place, like the connection.
    credentials: Arc<Credentials>,
    connection: spt_http::Connection,
    signer: Signer,
    latency_us: u64,
    ttfb_us: u64,
    path: String,
    query: String,
    head: String,
    /// Why [Self::send] did not send the last request.
    unmade: Option<Unmade>,
    /// What sends the requests about objects instead. It has connections of
    /// its own.
    sender: Option<Box<dyn Sender>>,
    tracer: Option<Box<trace::Tracer>>,
}

/// The query for a version of an object, which the latest one does not need.
fn named<'a>(version: &'a str, encoded: &'a mut String) -> Option<Query<'a>> {
    if version.is_empty() {
        return None;
    }
    encoded.clear();
    encoded.push_str("versionId=");
    encode::<false>(version, encoded);
    Some(Query {
        encoded,
        resource: ("?versionId=", version),
    })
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
    /// The digest of its content if that is known.
    pub sha256: Option<&'a [u8; 32]>,
    /// Only a part of it, for a PUT. That names no version.
    pub part: Option<multipart::Part<'a>>,
}

impl<'a> Object<'a> {
    /// The latest version, without additional headers.
    pub fn plain(path: &'a str) -> Self {
        Self {
            path,
            version: "",
            headers: &[],
            sha256: None,
            part: None,
        }
    }

    fn extend<'b>(&self, body: &'b [u8], encoded: &'b mut String) -> Extended<'b>
    where
        'a: 'b,
    {
        Extended {
            body,
            sha256: self.sha256,
            query: match &self.part {
                Some(part) => Some(part.query(encoded)),
                None => named(self.version, encoded),
            },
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
    /// The request of an SDK, which never had a connection.
    Unsent,
    /// The server answered with another version than the requested one.
    WrongVersion,
    /// All of an answer is there, whose content has another checksum than it
    /// says.
    Checksum,
    /// The server named a version that an item list cannot have.
    Unnamed,
    /// The answer is about another version than the one that was asked for.
    OtherVersion,
    /// The object is intact, but it is not the one that was selected.
    WrongSize,
    /// A page of a listing that cannot be trusted, and why.
    Listing(&'static str),
    /// An answer to a ranged read that does not have exactly that range.
    Range(&'static str),
    /// The content of an object is not what it should be, from this byte on.
    Differs(u64),
    /// The object has no such range, so nothing was requested.
    NoRange(&'static str),
    /// Objects that a request for several was not able to delete, and why.
    Delete(&'static str),
    /// An upload was started without an ID.
    NoUpload,
    /// A part was stored without the ETag that completing the upload needs.
    NoETag,
    /// The upload was not completed, although the status said so.
    Refused {
        passes: bool,
    },
    /// The same for a copy.
    NotCopied {
        passes: bool,
    },
    /// A copy that would only replace its source, so nothing was requested.
    OntoItself,
    /// The server ignored or refused the RDMA offer.
    RdmaDeclined,
    /// The server accepted the offer, but its reply breaks the contract.
    RdmaProtocol,
    RdmaTimeout,
    /// No registered buffer for the operation.
    RdmaPreparation,
    /// What an expression in the settings gave for the request. It was not
    /// sent.
    Expression(&'static str),
}

impl RequestError {
    /// The target has never seen the request.
    pub fn is_unsent(&self) -> bool {
        matches!(self, Self::Unsent | Self::Expression(_))
    }
}

impl From<Unmade> for RequestError {
    fn from(Unmade(what): Unmade) -> Self {
        Self::Expression(what)
    }
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Http(status) => write!(f, "HTTP {status}"),
            Self::Transport => f.write_str("transport failure"),
            Self::Unsent => f.write_str("no connection to the service"),
            Self::WrongVersion => f.write_str("the server returned another object version"),
            Self::Checksum => {
                f.write_str("the content of the object has another checksum than its answer says")
            }
            Self::Unnamed => f.write_str("the version of the object has an unusable name"),
            Self::OtherVersion => {
                f.write_str("the answer is about another version of the object than the request")
            }
            Self::WrongSize => f.write_str("the object has another size than in its manifest"),
            Self::Listing(reason) => write!(f, "invalid object listing, {reason}"),
            Self::Range(reason) => write!(f, "invalid answer to a ranged read, {reason}"),
            Self::Differs(at) => {
                write!(
                    f,
                    "the object has other content than it should from byte {at} on"
                )
            }
            Self::NoRange(reason) => write!(f, "no proper range, {reason}"),
            Self::Delete(reason) => f.write_str(reason),
            Self::NoUpload => f.write_str("the answer does not name the upload that it started"),
            Self::NoETag => f.write_str("the answer has no ETag for the part"),
            Self::NotCopied { .. } => {
                f.write_str("the target did not copy the object, although its status said so")
            }
            Self::OntoItself => f.write_str(
                "the copy would have the same name as its source, so it was not requested",
            ),
            Self::Refused { .. } => {
                f.write_str("the target did not complete the upload, although its status said so")
            }
            Self::RdmaDeclined => f.write_str("RDMA declined by the server"),
            Self::RdmaProtocol => f.write_str("invalid RDMA reply"),
            Self::RdmaTimeout => f.write_str("RDMA request timed out"),
            Self::RdmaPreparation => f.write_str("RDMA buffer preparation failed"),
            Self::Expression(what) => write!(f, "a header or argument with an expression {what}"),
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

    /// Before the request is signed, as its signature depends on the target.
    #[inline]
    pub async fn connect(&mut self) -> Result<(), String> {
        if !self.try_reuse() {
            Box::pin(self.reconnect()).await?;
        }
        Ok(())
    }

    /// Connect for the next request. The last one can have left the connection
    /// that it had selected, if there was nothing to send. That is not for this
    /// one.
    pub async fn open(&mut self) -> Result<(), String> {
        if self.config.selection.is_some() {
            self.refused = false;
            self.connection.close();
        }
        self.connect().await
    }

    /// The same, but it is the request that fails if this is not possible.
    pub async fn prepare(&mut self) {
        self.refused = self.open().await.is_err();
    }

    #[cold]
    async fn reconnect(&mut self) -> Result<(), String> {
        const REFUSED: &str = "no connection to the selected endpoint";
        if self.sender.is_some() {
            return Ok(());
        }
        if std::mem::take(&mut self.refused) {
            return Err(REFUSED.into());
        }
        if let Some(selection) = self.config.selection.clone() {
            if let Some(tracer) = &mut self.tracer {
                tracer.lead_to(trace::Place::Nowhere);
            }
            let next = selection.next().await;
            let (place, address, attempt) = next.map_err(|_| "endpoint resolution failed")?;
            self.turn(place);
            if let Some(tracer) = &mut self.tracer {
                tracer.lead_to(address.map_or(trace::Place::Named, trace::Place::At));
            }
            let opened = self.connection.open(address).await;
            attempt.end(opened.as_ref().ok().copied());
            return opened.map(drop);
        }
        let all = self.config.targets.len();
        let mut result = self.connection.open(None).await;
        // Nothing was sent, so any other endpoint can have the request.
        for _ in 1..all {
            if result.is_ok() {
                break;
            }
            self.config.missed.lock().unwrap()[self.place] += 1;
            self.turn((self.place + 1) % all);
            result = self.connection.open(None).await;
        }
        result.map(drop)
    }

    /// Go to another target.
    fn turn(&mut self, place: usize) {
        if place != self.place {
            let target = &self.config.targets[place];
            self.place = place;
            self.credentials = target.credentials.clone();
            self.connection.redirect(&target.endpoint);
        }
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
    pub async fn bucket_exists(&mut self, path: &str) -> Result<bool, RequestError> {
        let response = self.send::<false>("HEAD", path, &[]).await;
        match response.map_err(|_| self.trouble())?.status {
            200..300 => Ok(true),
            404 => Ok(false),
            status => Err(RequestError::Http(status)),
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
        let sent = self.transfer::<ACQUIRED>(method, object, body, visit).await;
        self.traced(sent, |bytes| *bytes)
    }

    async fn transfer<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        object: Object<'_>,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<u64, RequestError> {
        self.prepare_object(method, object.path, object.version, body)?;
        if self.sender.is_some() {
            let what = What::of(method, object, body);
            let response = self.delegate(object.path, what, visit).await?;
            return Self::transferred(method, body, response);
        }
        self.acquire::<ACQUIRED>().await?;
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            object.extend(body, &mut self.query),
            SystemTime::now(),
            &mut self.head,
        )?;
        let response = self.exchange(body, visit).await?;
        Self::transferred(method, body, response)
    }

    /// Get one page of the objects in `/bucket`.
    pub async fn list<const ACQUIRED: bool>(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        let page = self.page::<ACQUIRED>(bucket, request).await;
        self.traced(page, |_| 0)
    }

    async fn page<const ACQUIRED: bool>(
        &mut self,
        bucket: &str,
        request: list::Request<'_>,
    ) -> Result<list::Page, RequestError> {
        self.prepare_page(bucket, request.prefix)?;
        let mut body = list::Body::default();
        let response = if self.sender.is_some() {
            let what = Some(What::List(request));
            self.delegate(bucket, what, &mut body).await?
        } else {
            self.acquire::<ACQUIRED>().await?;
            let payload = Extended {
                body: &[],
                sha256: None,
                query: Some(request.query(&mut self.query)),
                headers: &[],
            };
            self.signer.headers(
                &self.credentials,
                "GET",
                &self.path,
                payload,
                SystemTime::now(),
                &mut self.head,
            )?;
            self.exchange(&[], &mut body).await?
        };
        match response.status {
            200 => body.page(&request).map_err(RequestError::Listing),
            status => Err(RequestError::Http(status)),
        }
    }

    /// Have a connection, which is there already if it was `ACQUIRED`.
    async fn acquire<const ACQUIRED: bool>(&mut self) -> Result<(), RequestError> {
        if !ACQUIRED {
            self.connect().await.map_err(|_| RequestError::Transport)?;
        }
        Ok(())
    }

    /// Send the finished head.
    async fn exchange(
        &mut self,
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<spt_http::Response, RequestError> {
        let sent = self.converse(body, visit).await;
        sent.map_err(|_| RequestError::Transport)
    }

    async fn send_typed<const ACQUIRED: bool>(
        &mut self,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<u64, RequestError> {
        match self.send::<ACQUIRED>(method, path, body).await {
            Ok(response) => Self::transferred(method, body, response),
            Err(_) => Err(self.trouble()),
        }
    }

    /// Why [Self::send] has failed.
    fn trouble(&mut self) -> RequestError {
        let unmade = self.unmade.take();
        unmade.map_or(RequestError::Transport, Into::into)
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
        debug_assert!(self.sender.is_none(), "the SDK sends these");
        let bucket = self.prepare_path(method, path, body)?;
        if !ACQUIRED {
            self.connect().await?;
        }
        let payload: &[u8] = if bucket && method == "PUT" {
            &self.config.location
        } else {
            body
        };
        let made = self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            payload,
            SystemTime::now(),
            &mut self.head,
        );
        if let Err(Unmade(what)) = made {
            self.unmade = Some(Unmade(what));
            return Err(what.into());
        }
        let response = self
            .connection
            .request_connected(self.head.as_bytes(), payload)
            .await?;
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
    // The storage decides about the characters. They are all encoded.
    if !(1..=MAX_BUCKET).contains(&bucket.len()) {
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
    encode_bytes::<PATH>(text.as_bytes(), out);
}

/// A path as it is in a request.
fn encoded(path: &str) -> String {
    let mut out = String::new();
    encode::<true>(path, &mut out);
    out
}

#[inline]
fn encode_bytes<const PATH: bool>(text: &[u8], out: &mut String) {
    const HEX: &[u8] = b"0123456789ABCDEF";
    for &b in text {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) || (PATH && b == b'/') {
            out.push(char::from(b));
        } else {
            out.push('%');
            out.push(char::from(HEX[(b >> 4) as usize]));
            out.push(char::from(HEX[(b & 15) as usize]));
        }
    }
}
