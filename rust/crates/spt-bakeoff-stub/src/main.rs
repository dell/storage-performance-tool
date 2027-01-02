//! Self-contained multi-threaded in-memory HTTP & TLS 1.3 (x25519 / X25519MLKEM768) S3 target stub
//! for comparisons of load generators. Besides whole objects it answers ranges, uploads in parts,
//! deletes of many objects and listings, in `other.rs`. It stores nothing.
//!
//! Invariants enforced (per `bakeoff-spec.md` §3 & §4.1):
//! - Zero disk I/O (fixed deterministic in-memory payload for GET; drains and discards PUT bodies)
//! - TLS 1.3 only, ECDSA P-256 leaf cert, session tickets & session resumption DISABLED
//! - Per-cell allowed server key-exchange group enforcement (`x25519` or `X25519MLKEM768`)
//! - Optional server-initiated `Connection: close` for handshake cells (`tls-*-hs-4k-c16-paced`)
//! - Local admin endpoint `/admin/stats` exporting full/resumed/per-group handshake counts

mod other;

use axum::{Json, Router, routing::get};
use clap::{Parser, ValueEnum};
use rustls::server::NoServerSessionStorage;
use rustls::{NamedGroup, ServerConfig};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use serde::Serialize;
use spt_data::SeedRingBuffer;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum AllowedGroup {
    X25519,
    X25519Mlkem768,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum PinnedCipher {
    Aes128,
    Aes256,
}

#[derive(Parser, Debug)]
#[command(
    name = "spt-bakeoff-stub",
    about = "In-memory HTTP/TLS S3 target stub for wrk2"
)]
struct Args {
    /// Listen addresses for S3 HTTP/HTTPS traffic, separated by commas.
    #[arg(long, default_value = "0.0.0.0:18333", value_delimiter = ',')]
    listen: Vec<String>,

    /// Admin HTTP listen address for `/admin/stats` and `/health`.
    #[arg(long, default_value = "127.0.0.1:18334")]
    admin_listen: String,

    /// Tokio worker threads (defaults to 6 matching wrk2 dedicated cores).
    #[arg(long, default_value_t = 6)]
    worker_threads: usize,

    /// Payload size in bytes returned for GET requests.
    #[arg(long, default_value_t = 4096)]
    get_object_size: usize,

    /// Objects in each listing. Without it a listing never ends.
    #[arg(long, default_value_t = u64::MAX)]
    list_keys: u64,

    /// Enable TLS 1.3 using the provided ECDSA P-256 cert & key PEM files.
    #[arg(long)]
    tls_cert: Option<PathBuf>,

    /// Private key PEM file matching `--tls-cert`.
    #[arg(long)]
    tls_key: Option<PathBuf>,

    /// Allowed server TLS 1.3 key-exchange group(s) for strict per-cell enforcement.
    #[arg(long, value_enum, default_value_t = AllowedGroup::Both)]
    tls_group: AllowedGroup,

    /// Pinned TLS 1.3 AEAD cipher suite across all arms for cryptographic work-equivalence (Blocker #5).
    #[arg(long, value_enum, default_value_t = PinnedCipher::Aes128)]
    tls_cipher: PinnedCipher,

    /// Send `Connection: close` and close TCP connection after every response (for handshake cells).
    #[arg(long)]
    connection_close: bool,
}

#[derive(Default)]
struct StubCounters {
    /// All requests at each address to listen on.
    doors: Vec<AtomicU64>,
    put_requests: AtomicU64,
    get_requests: AtomicU64,
    head_requests: AtomicU64,
    delete_requests: AtomicU64,
    other_requests: AtomicU64,
    full_handshakes: AtomicU64,
    resumed_handshakes: AtomicU64,
    group_x25519: AtomicU64,
    group_x25519_mlkem768: AtomicU64,
    group_other: AtomicU64,
    handshake_errors: AtomicU64,
}

#[derive(Serialize)]
struct ThreadCpuStat {
    tid: u64,
    name: String,
    utime_ticks: u64,
    stime_ticks: u64,
}

#[derive(Serialize)]
struct StatsSnapshot {
    requests_total: u64,
    doors: Vec<u64>,
    put_requests: u64,
    /// Of whole objects.
    get_requests: u64,
    head_requests: u64,
    /// Each of one object, or of an upload that is given up.
    delete_requests: u64,
    /// Ranges, listings, and the steps of uploads in parts and of deletes of many objects.
    other_requests: u64,
    full_handshakes: u64,
    resumed_handshakes: u64,
    group_x25519: u64,
    group_x25519_mlkem768: u64,
    group_other: u64,
    handshake_errors: u64,
    clk_tck: i64,
    threads: Vec<ThreadCpuStat>,
}

fn read_thread_cpu_stats() -> Vec<ThreadCpuStat> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir("/proc/self/task") else {
        return out;
    };
    for entry in entries.flatten() {
        let Ok(tid) = entry.file_name().to_string_lossy().parse::<u64>() else {
            continue;
        };
        let Ok(stat) = std::fs::read_to_string(entry.path().join("stat")) else {
            continue;
        };
        // Format: `pid (comm) state ppid ... utime(14) stime(15) ...`
        let Some(open) = stat.find('(') else {
            continue;
        };
        let Some(close) = stat.rfind(')') else {
            continue;
        };
        let name = stat[open + 1..close].to_string();
        let rest: Vec<&str> = stat[close + 2..].split_whitespace().collect();
        // After `(comm) `, index 0 is field 3 (`state`), so field 14 (`utime`) is index 11, field 15 (`stime`) is index 12.
        if rest.len() > 12
            && let (Ok(u), Ok(s)) = (rest[11].parse::<u64>(), rest[12].parse::<u64>())
        {
            out.push(ThreadCpuStat {
                tid,
                name,
                utime_ticks: u,
                stime_ticks: s,
            });
        }
    }
    out.sort_by_key(|t| t.tid);
    out
}

fn build_tls_acceptor(
    cert_path: &PathBuf,
    key_path: &PathBuf,
    group: AllowedGroup,
    cipher: PinnedCipher,
) -> Result<TlsAcceptor, String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("read cert {}: {e}", cert_path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse cert: {e}"))?;
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("read key {}: {e}", key_path.display()))?;

    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.cipher_suites = match cipher {
        PinnedCipher::Aes128 => {
            vec![rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256]
        }
        PinnedCipher::Aes256 => {
            vec![rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384]
        }
    };
    provider.kx_groups = match group {
        AllowedGroup::X25519 => vec![rustls::crypto::aws_lc_rs::kx_group::X25519],
        AllowedGroup::X25519Mlkem768 => vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768],
        AllowedGroup::Both => vec![
            rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768,
            rustls::crypto::aws_lc_rs::kx_group::X25519,
        ],
    };

    let mut cfg = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| format!("server TLS13 config: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("server cert/key: {e}"))?;

    // Explicitly disable TLS session tickets and session resumption (bakeoff-spec.md invariant 11).
    cfg.send_tls13_tickets = 0;
    cfg.session_storage = Arc::new(NoServerSessionStorage {});

    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

fn main() {
    let args = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.worker_threads.max(1))
        .enable_all()
        .build()
        .expect("tokio runtime");

    if let Err(e) = rt.block_on(run_stub(args)) {
        eprintln!("stub error: {e}");
        std::process::exit(1);
    }
}

async fn run_stub(args: Args) -> Result<(), String> {
    let acceptor = match (&args.tls_cert, &args.tls_key) {
        (Some(c), Some(k)) => Some(build_tls_acceptor(c, k, args.tls_group, args.tls_cipher)?),
        (None, None) => None,
        _ => return Err("both --tls-cert and --tls-key must be specified together".to_string()),
    };

    let ring = SeedRingBuffer::default_ring();
    let mut get_body = Vec::with_capacity(args.get_object_size);
    let mut copied = 0usize;
    while copied < args.get_object_size {
        let s = ring.slice_at(copied, args.get_object_size - copied);
        get_body.extend_from_slice(s);
        copied += s.len();
    }
    let get_body = Arc::new(get_body);
    let counters = Arc::new(StubCounters {
        doors: args.listen.iter().map(|_| AtomicU64::new(0)).collect(),
        ..StubCounters::default()
    });

    // Admin HTTP server (/admin/stats, /health)
    let counters_admin = Arc::clone(&counters);
    let admin_addr = args.admin_listen.clone();
    tokio::spawn(async move {
        let app = Router::new()
            .route(
                "/admin/stats",
                get(move || {
                    let c = Arc::clone(&counters_admin);
                    async move {
                        let doors: Vec<u64> =
                            c.doors.iter().map(|n| n.load(Ordering::Relaxed)).collect();
                        Json(StatsSnapshot {
                            requests_total: doors.iter().sum(),
                            doors,
                            put_requests: c.put_requests.load(Ordering::Relaxed),
                            get_requests: c.get_requests.load(Ordering::Relaxed),
                            head_requests: c.head_requests.load(Ordering::Relaxed),
                            delete_requests: c.delete_requests.load(Ordering::Relaxed),
                            other_requests: c.other_requests.load(Ordering::Relaxed),
                            full_handshakes: c.full_handshakes.load(Ordering::Relaxed),
                            resumed_handshakes: c.resumed_handshakes.load(Ordering::Relaxed),
                            group_x25519: c.group_x25519.load(Ordering::Relaxed),
                            group_x25519_mlkem768: c.group_x25519_mlkem768.load(Ordering::Relaxed),
                            group_other: c.group_other.load(Ordering::Relaxed),
                            handshake_errors: c.handshake_errors.load(Ordering::Relaxed),
                            clk_tck: unsafe { libc::sysconf(libc::_SC_CLK_TCK) },
                            threads: read_thread_cpu_stats(),
                        })
                    }
                }),
            )
            .route(
                "/health",
                get(|| async { Json(serde_json::json!({"status": "ok"})) }),
            );
        if let Ok(l) = TcpListener::bind(&admin_addr).await {
            let _ = axum::serve(l, app).await;
        }
    });

    let mut doors = tokio::task::JoinSet::new();
    for (door, address) in args.listen.into_iter().enumerate() {
        let listener = TcpListener::bind(&address)
            .await
            .map_err(|e| format!("bind {address}: {e}"))?;
        let (acceptor, get_body, counters) = (acceptor.clone(), get_body.clone(), counters.clone());
        doors.spawn(accept(
            listener,
            door,
            acceptor,
            get_body,
            counters,
            args.connection_close,
            args.list_keys,
        ));
    }
    // Each of them only ends with an error.
    match doors.join_next().await {
        Some(Ok(ended)) => ended,
        Some(Err(e)) => Err(e.to_string()),
        None => Err("nowhere to listen".to_string()),
    }
}

async fn accept(
    listener: TcpListener,
    door: usize,
    acceptor: Option<TlsAcceptor>,
    get_body: Arc<Vec<u8>>,
    counters: Arc<StubCounters>,
    close_after: bool,
    list_keys: u64,
) -> Result<(), String> {
    loop {
        let (tcp, _) = listener
            .accept()
            .await
            .map_err(|e| format!("accept failed: {e}"))?;
        let _ = tcp.set_nodelay(true);
        let acc = acceptor.clone();
        let body = Arc::clone(&get_body);
        let cnt = Arc::clone(&counters);

        tokio::spawn(async move {
            match acc {
                Some(tls) => match tls.accept(tcp).await {
                    Ok(stream) => {
                        let (_, info) = stream.get_ref();
                        if info.handshake_kind() == Some(rustls::HandshakeKind::Resumed) {
                            cnt.resumed_handshakes.fetch_add(1, Ordering::Relaxed);
                        } else {
                            cnt.full_handshakes.fetch_add(1, Ordering::Relaxed);
                        }
                        match info.negotiated_key_exchange_group().map(|g| g.name()) {
                            Some(NamedGroup::X25519) => {
                                cnt.group_x25519.fetch_add(1, Ordering::Relaxed);
                            }
                            Some(NamedGroup::X25519MLKEM768) => {
                                cnt.group_x25519_mlkem768.fetch_add(1, Ordering::Relaxed);
                            }
                            _ => {
                                cnt.group_other.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        let _ =
                            serve_http1(stream, door, &body, &cnt, close_after, list_keys).await;
                    }
                    Err(_) => {
                        cnt.handshake_errors.fetch_add(1, Ordering::Relaxed);
                    }
                },
                None => {
                    let _ = serve_http1(tcp, door, &body, &cnt, close_after, list_keys).await;
                }
            }
        });
    }
}

async fn serve_http1<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    door: usize,
    get_body: &[u8],
    counters: &StubCounters,
    close_after: bool,
    list_keys: u64,
) -> io::Result<()> {
    let mut answer = String::new();
    let mut read_buf = vec![0u8; 64 * 1024];
    let mut accum = Vec::with_capacity(64 * 1024);
    let conn_hdr = if close_after {
        "Connection: close\r\n"
    } else {
        ""
    };
    let put_resp = format!(
        "HTTP/1.1 200 OK\r\nETag: \"00000000000000000000000000000000\"\r\nContent-Length: 0\r\n{conn_hdr}\r\n"
    );
    let get_resp_head = format!(
        "HTTP/1.1 200 OK\r\nETag: \"00000000000000000000000000000000\"\r\nContent-Length: {}\r\n{conn_hdr}\r\n",
        get_body.len()
    );
    let get_resp_coalesced: Option<Vec<u8>> = if get_body.len() <= 64 * 1024 {
        let mut combined = Vec::with_capacity(get_resp_head.len() + get_body.len());
        combined.extend_from_slice(get_resp_head.as_bytes());
        combined.extend_from_slice(get_body);
        Some(combined)
    } else {
        None
    };

    let head_resp = format!(
        "HTTP/1.1 200 OK\r\nETag: \"00000000000000000000000000000000\"\r\nContent-Length: 0\r\n{conn_hdr}\r\n"
    );
    let delete_resp = format!("HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n{conn_hdr}\r\n");

    loop {
        accum.clear();
        let (method_kind, head_len, content_len, other) = loop {
            let n = stream.read(&mut read_buf).await?;
            if n == 0 {
                return Ok(());
            }
            accum.extend_from_slice(&read_buf[..n]);
            let mut headers = [httparse::EMPTY_HEADER; 32];
            let mut req = httparse::Request::new(&mut headers);
            match req.parse(&accum) {
                Ok(httparse::Status::Complete(hl)) => {
                    let kind = match req.method {
                        Some(m) if m.eq_ignore_ascii_case("PUT") => 0u8,
                        Some(m) if m.eq_ignore_ascii_case("HEAD") => 1u8,
                        Some(m) if m.eq_ignore_ascii_case("DELETE") => 2u8,
                        _ => 3u8,
                    };
                    let mut cl = 0usize;
                    let mut range = None;
                    for h in req.headers.iter() {
                        if h.name.eq_ignore_ascii_case("content-length")
                            && let Ok(s) = std::str::from_utf8(h.value)
                            && let Ok(v) = s.trim().parse::<usize>()
                        {
                            cl = v;
                        } else if h.name.eq_ignore_ascii_case("range") {
                            range = other::range(h.value, get_body.len());
                        }
                    }
                    let other = other::kind(
                        req.method.unwrap_or_default(),
                        req.path.unwrap_or_default(),
                        range,
                        list_keys,
                    );
                    break (kind, hl, cl, other);
                }
                Ok(httparse::Status::Partial) => {
                    if accum.len() > 64 * 1024 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "oversized header",
                        ));
                    }
                }
                Err(e) => {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string()));
                }
            }
        };

        // Drain request body
        let mut received = accum.len() - head_len;
        let keeps_body = matches!(other, Some(other::Other::DeleteMany));
        if keeps_body && content_len > other::MOST_BODY {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "a list that is too long",
            ));
        }
        while received < content_len {
            let need = (content_len - received).min(read_buf.len());
            let n = stream.read(&mut read_buf[..need]).await?;
            if n == 0 {
                return Ok(());
            }
            received += n;
            if keeps_body {
                accum.extend_from_slice(&read_buf[..n]);
            }
        }

        counters.doors[door].fetch_add(1, Ordering::Relaxed);
        if let Some(other) = other {
            let counter = match other {
                other::Other::Head => &counters.head_requests,
                _ => &counters.other_requests,
            };
            counter.fetch_add(1, Ordering::Relaxed);
            let span = other.answer(&accum[head_len..], get_body.len(), conn_hdr, &mut answer);
            stream.write_all(answer.as_bytes()).await?;
            stream.write_all(&get_body[span]).await?;
            stream.flush().await?;
            if close_after {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            continue;
        }
        match method_kind {
            0 => {
                counters.put_requests.fetch_add(1, Ordering::Relaxed);
                stream.write_all(put_resp.as_bytes()).await?;
            }
            1 => {
                counters.head_requests.fetch_add(1, Ordering::Relaxed);
                stream.write_all(head_resp.as_bytes()).await?;
            }
            2 => {
                counters.delete_requests.fetch_add(1, Ordering::Relaxed);
                stream.write_all(delete_resp.as_bytes()).await?;
            }
            _ => {
                counters.get_requests.fetch_add(1, Ordering::Relaxed);
                if let Some(ref combined) = get_resp_coalesced {
                    stream.write_all(combined).await?;
                } else {
                    stream.write_all(get_resp_head.as_bytes()).await?;
                    stream.write_all(get_body).await?;
                }
            }
        }
        stream.flush().await?;

        if close_after {
            let _ = stream.shutdown().await;
            return Ok(());
        }
    }
}
