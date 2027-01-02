//! One sequential HTTP/1.1 connection per shard task, without retries. A
//! failed or cancelled exchange always drops its socket before another
//! request. Only an endpoint with [After] gives its connections away.

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod binding;
pub mod dns;
mod lend;
mod response;
mod tls;

pub use lend::{After, Idle};
use rustls::pki_types::ServerName;
use std::collections::BTreeSet;
use std::io::{self, IoSlice};
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Waker};
use std::time::{Duration, Instant};
pub use tls::{SharedTrust, Tls};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpSocket, TcpStream, lookup_host};
use tokio::time::timeout;

#[derive(Clone)]
pub struct Options {
    pub connect: Duration,
    pub idle: Duration,
    pub nodelay: bool,
    pub keepalive: bool,
    pub reuse_address: bool,
    pub zero_linger: bool,
    pub receive_buffer: u32,
    pub send_buffer: u32,
    pub tls: Option<Tls>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(30),
            idle: Duration::from_secs(30),
            nodelay: true,
            keepalive: true,
            reuse_address: true,
            zero_linger: true,
            receive_buffer: 0,
            send_buffer: 0,
            tls: None,
        }
    }
}

/// Logical host and port stay fixed across DNS answers and reconnects.
#[derive(Clone)]
pub struct Endpoint {
    host: String,
    port: u16,
    name: ServerName<'static>,
    options: Options,
    after: After,
    negotiations: Arc<Mutex<BTreeSet<String>>>,
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    binding: Option<Arc<binding::Binding>>,
}

impl Endpoint {
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The host and port that its connections lead to, whatever name it has in
    /// TLS.
    pub fn authority(&self) -> String {
        match self.host.contains(':') {
            true => format!("[{}]:{}", self.host, self.port),
            false => format!("{}:{}", self.host, self.port),
        }
    }

    /// Whether its connections use TLS.
    pub fn is_secure(&self) -> bool {
        self.options.tls.is_some()
    }

    pub fn new(host: &str, port: u16, options: Options) -> Result<Self, String> {
        let name = ServerName::try_from(host.to_owned()).map_err(|_| "invalid endpoint host")?;
        if port == 0 || options.idle.is_zero() || options.connect.is_zero() {
            return Err("expected a nonzero port and positive timeouts".into());
        }
        Ok(Self {
            host: host.into(),
            port,
            name,
            options,
            after: After::Keep,
            negotiations: Arc::default(),
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            binding: None,
        })
    }

    /// Identify the server by `name` in TLS, whatever its address is.
    pub fn named(mut self, name: &str) -> Result<Self, String> {
        self.name = ServerName::try_from(name.to_owned()).map_err(|_| "invalid endpoint name")?;
        Ok(self)
    }

    /// Do something else with connections than to keep them.
    pub fn after(mut self, after: After) -> Self {
        // Only a connection without a reset has an orderly end.
        self.options.zero_linger &= !matches!(after, After::Leave);
        self.after = after;
        self
    }

    /// Distinct negotiated parameters across all clones and reconnects.
    /// The set grows only with the finite combinations supported by rustls.
    pub fn tls_evidence(&self) -> Vec<String> {
        self.negotiations.lock().unwrap().iter().cloned().collect()
    }

    async fn tcp(&self, addr: SocketAddr) -> io::Result<TcpStream> {
        let socket = if addr.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        let opts = &self.options;
        socket.set_nodelay(opts.nodelay)?;
        socket.set_keepalive(opts.keepalive)?;
        socket.set_reuseaddr(opts.reuse_address)?;
        if opts.zero_linger {
            socket.set_zero_linger()?;
        }
        if opts.receive_buffer != 0 {
            socket.set_recv_buffer_size(opts.receive_buffer)?;
        }
        if opts.send_buffer != 0 {
            socket.set_send_buffer_size(opts.send_buffer)?;
        }
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        if let Some(binding) = &self.binding {
            binding.apply(&socket)?;
        }
        socket.connect(addr).await
    }

    async fn open(&self, remote: Option<Ipv4Addr>) -> Result<Stream, &'static str> {
        let tcp = timeout(self.options.connect, async {
            #[cfg(all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))]
            if let Some(binding) = &self.binding {
                return self
                    .tcp((binding.remote, self.port).into())
                    .await
                    .map_err(|_| "bound TCP connection failed");
            }
            if let Some(remote) = remote {
                let opened = self.tcp((remote, self.port).into()).await;
                return opened.map_err(|_| "TCP connection failed");
            }
            let addresses = lookup_host((self.host.as_str(), self.port))
                .await
                .map_err(|_| "endpoint resolution failed")?;
            for addr in addresses {
                if let Ok(socket) = self.tcp(addr).await {
                    return Ok(socket);
                }
            }
            Err("TCP connection failed")
        })
        .await
        .map_err(|_| "TCP connection timed out")??;
        match &self.options.tls {
            None => Ok(Stream::Plain(tcp)),
            Some(tls) => {
                let stream = timeout(self.options.connect, tls.connect(self.name.clone(), tcp))
                    .await
                    .map_err(|_| "TLS handshake timed out")??;
                Ok(Stream::Tls(Box::new(stream)))
            }
        }
    }

    pub fn connection(&self) -> Connection {
        Connection {
            endpoint: self.clone(),
            stream: None,
            idle_since: Instant::now(),
            evidence: None,
            buffer: vec![0; 64 * 1024],
        }
    }
}

enum Stream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    /// For one request. This is one of the others.
    Lent(Box<Stream>),
}

impl Stream {
    // No pipelining. Before a request, EOF, errors and unsolicited application
    // data all retire the connection. Poll through TLS to honor close_notify
    // and process session tickets without mistaking them for an HTTP reply.
    fn retired(&mut self) -> bool {
        let mut cx = Context::from_waker(Waker::noop());
        let mut byte = [0];
        let mut buf = ReadBuf::new(&mut byte);
        match self {
            Self::Plain(s) => Pin::new(s).poll_read(&mut cx, &mut buf).is_ready(),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(&mut cx, &mut buf).is_ready(),
            // It goes with the request that it is for.
            Self::Lent(_) => false,
        }
    }
}

pub struct Connection {
    endpoint: Endpoint,
    stream: Option<Stream>,
    idle_since: Instant,
    evidence: Option<String>,
    buffer: Vec<u8>,
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub bytes: u64,
    pub latency_us: u64,
    pub ttfb_us: u64,
    close: bool,
}

/// Sees the final response while it arrives. An I/O or framing error can
/// still follow, so use the results only after the request has succeeded.
pub trait Visitor {
    /// The whole request was out at `sent`, and its answer began at `came`.
    #[inline(always)]
    fn answered(&mut self, _sent: Instant, _came: Instant) {}
    /// Comes before the headers.
    #[inline(always)]
    fn status(&mut self, _status: u16) {}
    fn header(&mut self, name: &str, value: &[u8]);
    /// Part of the payload, without transfer framing.
    #[inline(always)]
    fn body(&mut self, _part: &[u8]) {}
    /// Whether the rest of the response is of no use. Asked after the headers
    /// and after each part of the payload. It ends the connection.
    #[inline(always)]
    fn refuses(&self) -> bool {
        false
    }
}

/// Why a request has no complete response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    /// The network, the peer or the time limit.
    Io,
    /// What came is not valid HTTP.
    Framing,
    /// The visitor did not want the rest.
    Refused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fault {
    pub cause: Cause,
    pub text: &'static str,
}

impl Response {
    /// What somebody else has received, apart from the payload.
    pub fn of(status: u16, bytes: u64, latency_us: u64, ttfb_us: u64) -> Self {
        Self {
            status,
            bytes,
            latency_us,
            ttfb_us,
            close: true,
        }
    }
}

impl Fault {
    const fn io(text: &'static str) -> Self {
        Self {
            cause: Cause::Io,
            text,
        }
    }
}

/// What the parser says.
impl From<&'static str> for Fault {
    fn from(text: &'static str) -> Self {
        Self {
            cause: Cause::Framing,
            text,
        }
    }
}

impl From<Fault> for String {
    fn from(fault: Fault) -> Self {
        fault.text.into()
    }
}

impl Visitor for () {
    #[inline(always)]
    fn header(&mut self, _: &str, _: &[u8]) {}
}

impl Connection {
    /// Check the existing stream without starting a new connect.
    #[inline]
    pub fn try_reuse(&mut self) -> bool {
        // Probe once after an idle gap, e.g. while waiting for a rate permit.
        // Back-to-back operations avoid an extra recv syscall. A close racing
        // the write is still a failure: a sent request must never be replayed.
        if self.idle_since.elapsed() >= Duration::from_millis(1)
            && self.stream.as_mut().is_some_and(Stream::retired)
        {
            self.stream = None;
        }
        self.stream.is_some()
    }

    /// Optional pre-connect outside the measurement window.
    pub async fn connect(&mut self) -> Result<(), String> {
        if !self.try_reuse() {
            self.open(None).await?;
        }
        Ok(())
    }

    /// Get another stream, to `remote` if the host is not to be looked up.
    /// Returns whether it is a new one, and not one that was shared.
    pub async fn open(&mut self, remote: Option<Ipv4Addr>) -> Result<bool, String> {
        (self.stream, self.evidence) = (None, None);
        if let After::Share(idle, place) = &self.endpoint.after
            && let Some(parked) = idle.take(*place)
        {
            self.stream = Some(Stream::Lent(parked.stream));
            (self.idle_since, self.evidence) = (parked.since, parked.evidence);
            return Ok(false);
        }
        let stream = self.endpoint.open(remote).await?;
        if let Stream::Tls(s) = &stream {
            let line = tls::evidence(s.get_ref().1);
            self.endpoint
                .negotiations
                .lock()
                .unwrap()
                .insert(line.clone());
            self.evidence = Some(line);
        }
        self.idle_since = Instant::now();
        self.stream = Some(match &self.endpoint.after {
            After::Keep => stream,
            _ => Stream::Lent(Box::new(stream)),
        });
        Ok(true)
    }

    /// Send the next requests to `endpoint`.
    pub fn redirect(&mut self, endpoint: &Endpoint) {
        (self.stream, self.evidence) = (None, None);
        self.endpoint = endpoint.clone();
    }

    /// The next request needs another stream.
    pub fn close(&mut self) {
        self.stream = None;
    }

    /// Negotiated parameters remain available after Connection: close.
    pub fn tls_evidence(&self) -> Option<&str> {
        self.evidence.as_deref()
    }

    /// Send one complete, caller-framed request (except CONNECT), then
    /// consume the full response, including error bodies and chunk trailers.
    pub async fn request(&mut self, head: &[u8], body: &[u8]) -> Result<Response, String> {
        self.connect().await?;
        self.request_connected(head, body).await
    }

    /// Use only the already acquired stream. Once a driver has claimed a
    /// queued attempt, no second connection wait or retry is permitted.
    pub async fn request_connected(
        &mut self,
        head: &[u8],
        body: &[u8],
    ) -> Result<Response, String> {
        Ok(self.request_connected_visited(head, body, &mut ()).await?)
    }

    /// Like [`Self::request_connected`], and show the response to a visitor
    /// without copying it.
    pub async fn request_connected_visited(
        &mut self,
        head: &[u8],
        body: &[u8],
        visit: &mut impl Visitor,
    ) -> Result<Response, Fault> {
        let mut stream = (self.stream.take()).ok_or(Fault::io("no acquired HTTP connection"))?;
        let idle = self.endpoint.options.idle;
        let result = match &mut stream {
            Stream::Plain(s) => exchange(s, idle, head, body, &mut self.buffer, visit).await,
            Stream::Tls(s) => exchange(s.as_mut(), idle, head, body, &mut self.buffer, visit).await,
            Stream::Lent(_) => {
                let Stream::Lent(lent) = stream else {
                    return Err(Fault::io("no acquired HTTP connection"));
                };
                return Box::pin(self.request_lent(lent, head, body, visit)).await;
            }
        }?;
        if !result.close {
            self.idle_since = Instant::now();
            self.stream = Some(stream);
        }
        Ok(result)
    }
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    idle: Duration,
    head: &[u8],
    body: &[u8],
    buffer: &mut [u8],
    visit: &mut impl Visitor,
) -> Result<Response, Fault> {
    if head.is_empty() || head.len() > 64 * 1024 {
        return Err(Fault::io("invalid HTTP request header size"));
    }
    let is_head = head.starts_with(b"HEAD ");
    let start = Instant::now();
    // Cap each slice for Windows WSABUF and yield to Tokio on large transfers.
    let mut head = head;
    let mut body = body;
    while !head.is_empty() || !body.is_empty() {
        let chunk = &body[..body.len().min(1024 * 1024)];
        let slices = [IoSlice::new(head), IoSlice::new(chunk)];
        let written = timeout(
            idle,
            stream.write_vectored(&slices[usize::from(head.is_empty())..]),
        )
        .await
        .map_err(|_| Fault::io("HTTP write timed out"))?
        .map_err(|_| Fault::io("HTTP write failed"))?;
        if written == 0 {
            return Err(Fault::io("HTTP write made no progress"));
        }
        body = &body[written.saturating_sub(head.len())..];
        head = &head[written.min(head.len())..];
    }
    timeout(idle, stream.flush())
        .await
        .map_err(|_| Fault::io("HTTP flush timed out"))?
        .map_err(|_| Fault::io("HTTP flush failed"))?;
    response::read(stream, buffer, idle, start, is_head, visit).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, duplex};
    const IDLE: Duration = Duration::from_secs(1);

    #[tokio::test]
    async fn single_byte_short_writes_and_reads_preserve_boundaries() {
        let (mut client, mut server) = duplex(1);
        let peer = tokio::spawn(async move {
            let mut data = [0; 8];
            server.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"headbody");
            server.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nHTTP\r\n0\r\nX-Trailer: a\r\n\r\n").await.unwrap();
        });
        let result = exchange(&mut client, IDLE, b"head", b"body", &mut [0; 64], &mut ())
            .await
            .unwrap();
        assert_eq!(result.bytes, 4);
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn a_visitor_sees_the_payload_without_framing() {
        #[derive(Default)]
        struct Seen(Vec<(String, Vec<u8>)>, Vec<u8>);
        impl Visitor for Seen {
            fn header(&mut self, name: &str, value: &[u8]) {
                self.0.push((name.into(), value.into()));
            }
            fn body(&mut self, part: &[u8]) {
                self.1.extend_from_slice(part);
            }
        }
        for (fields, header) in [
            (
                "Content-Length: 26\r\n\r\nabcdefghijklmnopqrstuvwxyz",
                "Content-Length",
            ),
            (
                "Transfer-Encoding: chunked\r\n\r\n1\r\na\r\n19\r\nbcdefghijklmnopqrstuvwxyz\r\n0\r\nX-T: a\r\n\r\n",
                "Transfer-Encoding",
            ),
            (
                "Connection: close\r\n\r\nabcdefghijklmnopqrstuvwxyz",
                "Connection",
            ),
        ] {
            // The payload needs several fills of a small receive buffer.
            for size in [48, 64, 256] {
                let raw = format!("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\n{fields}");
                let mut seen = Seen::default();
                let result = response::read(
                    &mut raw.as_bytes(),
                    &mut vec![0; size],
                    IDLE,
                    Instant::now(),
                    false,
                    &mut seen,
                )
                .await
                .unwrap();
                assert_eq!(seen.0.len(), 1);
                assert_eq!(seen.0[0].0, header);
                assert_eq!(seen.1, b"abcdefghijklmnopqrstuvwxyz");
                assert_eq!(result.bytes, 26);
            }
        }
    }

    #[tokio::test]
    async fn fast_responses_never_emit_the_missing_timing_sentinel() {
        let mut raw = &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"[..];
        let result = response::read(&mut raw, &mut [0; 64], IDLE, Instant::now(), false, &mut ())
            .await
            .unwrap();
        assert!(result.ttfb_us >= result.latency_us && result.latency_us >= 1);
    }

    #[tokio::test]
    async fn write_failure_and_idle_write() {
        let (mut client, server) = duplex(1);
        assert_eq!(
            exchange(
                &mut client,
                Duration::from_millis(10),
                b"head",
                b"body",
                &mut [0; 64],
                &mut ()
            )
            .await
            .unwrap_err(),
            Fault::io("HTTP write timed out")
        );
        drop(server);
        assert_eq!(
            exchange(&mut client, IDLE, b"head", b"body", &mut [0; 64], &mut ())
                .await
                .unwrap_err(),
            Fault::io("HTTP write failed")
        );
    }

    #[tokio::test]
    async fn refuse_ambiguous_truncated_or_oversized_framing() {
        for fields in [
            "Content-Length: 2\r\nContent-Length: 4\r\n\r\n1234",
            "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "Content-Length: +2\r\n\r\n12",
            "Content-Length: 1\r\n\r\n12",
            "Transfer-Encoding: not-chunked\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\n1\r\n1xx0\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\n0\r\nX-T: unfinished",
            "Transfer-Encoding: chunked\r\n\r\n\r\n\r\n",
            "Transfer-Encoding: chunked\r\n\r\nfffffffffffffffff\r\n",
            "Transfer-Encoding: chunked\r\n\r\n0\r\nConnection: close\r\n\r\n",
            "Content-Length: 18446744073709551616\r\n\r\n",
            "Content-Length: 12\r\n",
            "\r\n",
            &format!(
                "X-Header: {}\r\nContent-Length: 0\r\n\r\n",
                "a".repeat(1024)
            ),
        ] {
            let raw = format!("HTTP/1.1 200 OK\r\n{fields}");
            let result = response::read(
                &mut raw.as_bytes(),
                &mut [0; 128],
                IDLE,
                Instant::now(),
                false,
                &mut (),
            )
            .await;
            assert!(result.is_err(), "accepted {fields}");
        }
    }
}
