//! Downloads of whole files over HTTP/1.1, with and without TLS. Storage
//! traffic never goes this way. Nothing in an error can be a secret, such as
//! the signature in the URL of a redirect.
use http_body_util::{BodyExt, Empty};
use hyper::{
    Request,
    body::{Body, Bytes, Incoming},
    client::conn::http1,
    header::{self, HeaderMap, HeaderName, HeaderValue},
    http::uri::Uri,
};
use hyper_util::{client::proxy::matcher::Matcher, rt::TokioIo};
use rustls::{ClientConfig, RootCertStore, pki_types::ServerName};
use std::{fmt, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::OnceCell,
    task::{JoinSet, spawn_blocking},
};
use tokio_rustls::TlsConnector;
use url::Host;

pub use hyper::{StatusCode, header as headers};
pub use url::Url;

/// How much of an answer that is no success anybody needs.
const MOST_OF_A_REASON: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Error {
    /// The URL, or one that it leads to, is not where SPT may ask.
    Redirect,
    NoCertificates,
    Connect,
    /// It does not want to, or is of a kind that SPT does not know.
    Proxy,
    Tls,
    Protocol,
    Incomplete,
    /// More bytes than this.
    TooLarge(usize),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Redirect => "SPT does not follow the URL or its redirect",
            Self::NoCertificates => "no trusted TLS certificates",
            Self::Connect => "cannot connect",
            Self::Proxy => {
                "the proxy of the environment did not connect, and it has to be an HTTP proxy"
            }
            Self::Tls => "TLS handshake failed",
            Self::Protocol => "no HTTP answer",
            Self::Incomplete => "the answer is incomplete",
            Self::TooLarge(most) => return write!(f, "exceeds max size {most} bytes"),
        })
    }
}

impl std::error::Error for Error {}

/// What to get, and where it may be.
pub struct Get<'a> {
    pub url: &'a Url,
    pub headers: &'a [(HeaderName, &'a str)],
    /// The size of the largest file in bytes.
    pub most: usize,
    pub redirects: usize,
    /// Whether anybody may ask there. Redirects cannot leave TLS in any case.
    pub allowed: &'a dyn Fn(&Url) -> bool,
}

#[derive(Debug)]
pub struct Answer {
    pub status: StatusCode,
    pub headers: HeaderMap,
    /// Only its begin if the status is no success.
    pub body: Vec<u8>,
}

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

pub struct Client {
    agent: String,
    proxies: Matcher,
    direct: Direct,
    roots: Option<RootCertStore>,
    tls: OnceCell<TlsConnector>,
    address: Option<SocketAddr>,
}

impl Client {
    /// Uses the proxies of the environment and the certificates of the system.
    pub fn new(agent: impl Into<String>) -> Self {
        Self {
            agent: agent.into(),
            proxies: Matcher::from_env(),
            direct: Direct::from_env(),
            roots: None,
            tls: OnceCell::new(),
            address: None,
        }
    }

    /// Trusts only these certificates, and connects to this address for every
    /// host. Only tests need that.
    pub fn local(agent: &str, roots: RootCertStore, address: SocketAddr) -> Self {
        Self {
            proxies: Matcher::builder().build(),
            direct: Direct::default(),
            roots: Some(roots),
            address: Some(address),
            ..Self::new(agent)
        }
    }

    async fn tls(&self) -> Result<&TlsConnector, Error> {
        let make = || async {
            let roots = self.roots.clone();
            let connector = spawn_blocking(|| connector(roots)).await;
            connector.map_err(|_| Error::NoCertificates)?
        };
        self.tls.get_or_try_init(make).await
    }

    /// There is no time limit, and whoever drops this stops it.
    pub async fn get(&self, get: &Get<'_>) -> Result<Answer, Error> {
        let mut url = get.url.clone();
        let mut trusted = true;
        for _ in 0..=get.redirects {
            let known = matches!(url.scheme(), "http" | "https") && url.has_host();
            let plain = url.username().is_empty() && url.password().is_none();
            if !known || !plain || !(get.allowed)(&url) {
                return Err(Error::Redirect);
            }
            let (answer, _connections) = self.ask(get, &url, trusted).await?;
            let (parts, body) = answer.into_parts();
            if !is_redirect(parts.status) {
                let success = parts.status.is_success();
                return Ok(Answer {
                    status: parts.status,
                    headers: parts.headers,
                    body: read(body, get.most, success).await?,
                });
            }
            let mut places = parts.headers.get_all(header::LOCATION).iter();
            let (place, more) = (places.next(), places.next());
            let place = place.filter(|_| more.is_none());
            let place = place.and_then(|place| std::str::from_utf8(place.as_bytes()).ok());
            let next = place.and_then(|place| url.join(place).ok());
            // What was asked over TLS has to be.
            let next = next.filter(|next| next.scheme() == "https" || url.scheme() == "http");
            let next = next.ok_or(Error::Redirect)?;
            trusted &= next.origin() == url.origin();
            url = next;
        }
        Err(Error::Redirect)
    }

    async fn ask(
        &self,
        get: &Get<'_>,
        url: &Url,
        trusted: bool,
    ) -> Result<(hyper::Response<Incoming>, JoinSet<()>), Error> {
        let uri: Uri = url[..url::Position::AfterQuery]
            .parse()
            .map_err(|_| Error::Protocol)?;
        let host = url.host().ok_or(Error::Protocol)?;
        let port = url.port_or_known_default().ok_or(Error::Protocol)?;
        let proxy = match host {
            Host::Domain("localhost") => None,
            Host::Ipv4(ip) if ip.is_loopback() => None,
            Host::Ipv6(ip) if ip.is_loopback() => None,
            _ if self.direct.has(&host, port) => None,
            _ => self.proxies.intercept(&uri),
        };
        let secure = url.scheme() == "https";
        // Without brackets, and the same for a name and for TLS.
        let host = match host {
            Host::Domain(name) => name.to_owned(),
            Host::Ipv4(ip) => ip.to_string(),
            Host::Ipv6(ip) => ip.to_string(),
        };
        let authority = uri.authority().ok_or(Error::Protocol)?;
        let mut connections = JoinSet::new();
        let mut login = None;
        let mut target = uri.path_and_query().map_or("/", |path| path.as_str());
        let mut stream: Box<dyn Stream> = match &proxy {
            None => self.connect(&host, port).await?,
            Some(proxy) => {
                let stream = self.reach(proxy.uri()).await?;
                let auth = proxy.basic_auth();
                if secure {
                    tunnel(stream, &host, port, auth, &mut connections).await?
                } else {
                    login = auth;
                    target = &url[..url::Position::AfterQuery];
                    stream
                }
            }
        };
        if secure {
            stream = self.encrypt(stream, &host).await?;
        }
        let mut request = Request::get(target)
            .header(header::HOST, authority.as_str())
            .header(header::USER_AGENT, &self.agent)
            .header(header::CONNECTION, "close");
        for (name, value) in get.headers {
            if trusted || name != header::AUTHORIZATION {
                let mut value = HeaderValue::from_str(value).map_err(|_| Error::Protocol)?;
                value.set_sensitive(name == header::AUTHORIZATION);
                request = request.header(name, value);
            }
        }
        if let Some(login) = login {
            request = request.header(header::PROXY_AUTHORIZATION, login);
        }
        let request = request.body(Empty::new()).map_err(|_| Error::Protocol)?;
        let mut sender = converse(stream, &mut connections).await?;
        let answer = sender.send_request(request).await;
        // The body needs the connection.
        Ok((answer.map_err(|_| Error::Protocol)?, connections))
    }

    async fn connect(&self, host: &str, port: u16) -> Result<Box<dyn Stream>, Error> {
        let stream = match self.address {
            Some(address) => TcpStream::connect(address).await,
            None => TcpStream::connect((host, port)).await,
        };
        Ok(Box::new(stream.map_err(|_| Error::Connect)?))
    }

    async fn encrypt(&self, stream: Box<dyn Stream>, host: &str) -> Result<Box<dyn Stream>, Error> {
        let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::Tls)?;
        let stream = self.tls().await?.connect(name, stream).await;
        Ok(Box::new(stream.map_err(|_| Error::Tls)?))
    }

    /// A connection to a proxy.
    async fn reach(&self, proxy: &Uri) -> Result<Box<dyn Stream>, Error> {
        let secure = match proxy.scheme_str() {
            Some("http") | None => false,
            Some("https") => true,
            Some(_) => return Err(Error::Proxy),
        };
        let host = proxy.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = proxy.port_u16().unwrap_or(if secure { 443 } else { 80 });
        let stream = self.connect(host, port).await.map_err(|_| Error::Proxy)?;
        match secure {
            true => self.encrypt(stream, host).await,
            false => Ok(stream),
        }
    }
}

/// What of `NO_PROXY` the matcher does not know: a star for all hosts, also
/// those without a name, and entries with a port.
#[derive(Default)]
struct Direct {
    all: bool,
    ports: Vec<(String, u16)>,
}

impl Direct {
    fn from_env() -> Self {
        let list = ["NO_PROXY", "no_proxy"].map(|name| std::env::var(name).ok());
        let mut list = list.into_iter().flatten().filter(|list| !list.is_empty());
        list.next().map(|list| Self::new(&list)).unwrap_or_default()
    }

    fn new(list: &str) -> Self {
        let entries = list.split(',').map(str::trim);
        let ports = entries.clone().filter_map(|entry| {
            let (host, port) = entry.rsplit_once(':')?;
            // The other colons of an IPv6 address are in brackets.
            let host = match host.strip_prefix('[') {
                Some(host) => host.strip_suffix(']')?,
                None if host.contains(':') => return None,
                None => host.trim_start_matches("*.").trim_start_matches('.'),
            };
            Some((host.to_ascii_lowercase(), port.parse().ok()?))
        });
        Self {
            all: entries.clone().any(|entry| entry == "*"),
            ports: ports.filter(|(host, _)| !host.is_empty()).collect(),
        }
    }

    fn has(&self, host: &Host<&str>, port: u16) -> bool {
        let is = |entry: &str| match host {
            Host::Domain(name) => {
                let parent = name.strip_suffix(entry);
                parent.is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
            }
            Host::Ipv4(ip) => entry.parse() == Ok(*ip),
            Host::Ipv6(ip) => entry.parse() == Ok(*ip),
        };
        self.all || (self.ports.iter()).any(|(entry, known)| *known == port && is(entry))
    }
}

/// Trust these certificates, or those of the system.
fn connector(roots: Option<RootCertStore>) -> Result<TlsConnector, Error> {
    let roots = roots.unwrap_or_else(|| {
        let mut roots = RootCertStore::empty();
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        roots
    });
    if roots.is_empty() {
        return Err(Error::NoCertificates);
    }
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let config = ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .map_err(|_| Error::Tls)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Ask a proxy for a connection to this host.
async fn tunnel(
    stream: Box<dyn Stream>,
    host: &str,
    port: u16,
    login: Option<&HeaderValue>,
    connections: &mut JoinSet<()>,
) -> Result<Box<dyn Stream>, Error> {
    let target = match host.contains(':') {
        true => format!("[{host}]:{port}"),
        false => format!("{host}:{port}"),
    };
    let mut request = Request::connect(&target).header(header::HOST, &target);
    if let Some(login) = login {
        request = request.header(header::PROXY_AUTHORIZATION, login);
    }
    let request = request.body(Empty::new()).map_err(|_| Error::Proxy)?;
    let mut sender = converse(stream, connections).await?;
    let answer = sender.send_request(request).await;
    let answer = answer.map_err(|_| Error::Proxy)?;
    if !answer.status().is_success() {
        return Err(Error::Proxy);
    }
    let stream = hyper::upgrade::on(answer).await;
    Ok(Box::new(TokioIo::new(stream.map_err(|_| Error::Proxy)?)))
}

async fn converse(
    stream: Box<dyn Stream>,
    connections: &mut JoinSet<()>,
) -> Result<http1::SendRequest<Empty<Bytes>>, Error> {
    let (sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|_| Error::Protocol)?;
    connections.spawn(async {
        // The request tells of every error.
        let _ = connection.with_upgrades().await;
    });
    Ok(sender)
}

fn is_redirect(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::MOVED_PERMANENTLY
            | StatusCode::FOUND
            | StatusCode::SEE_OTHER
            | StatusCode::TEMPORARY_REDIRECT
            | StatusCode::PERMANENT_REDIRECT
    )
}

/// A file has to be whole, a reason not.
async fn read(mut body: Incoming, most: usize, whole: bool) -> Result<Vec<u8>, Error> {
    let most = if whole { most } else { MOST_OF_A_REASON };
    let length = body.size_hint().lower();
    if whole && length > most as u64 {
        return Err(Error::TooLarge(most));
    }
    let mut bytes = Vec::with_capacity(most.min(length as usize));
    while let Some(frame) = body.frame().await {
        let Ok(frame) = frame else {
            if whole {
                return Err(Error::Incomplete);
            }
            break;
        };
        let chunk = frame.into_data().unwrap_or_default();
        let left = most - bytes.len();
        bytes.extend_from_slice(&chunk[..chunk.len().min(left)]);
        if chunk.len() > left {
            if whole {
                return Err(Error::TooLarge(most));
            }
            break;
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
