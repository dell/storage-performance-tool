//! Arm R1 (pinned sharded Tokio `current_thread` + custom zero-alloc `httparse` HTTP/1.1),
//! R1-knownbad (calibrated +3-4% CPU/op regression control), and Part B TLS arms (T1, T2, T3).

use crate::http1_parse::{parse_response_head, scan_chunked_progress};
use crate::pacing::{KeySource, PacedRateThrottle};
use crate::sigv4::{SigV4Credentials, SigV4Signer};
use crate::sockopts::{allowed_cpus, connect_configured_tcp_async, pin_current_thread};
use crate::tls::{BakeoffStream, TlsClientState};
use aws_lc_rs::digest;
use spt_core::{AccountedState, OpType};
use spt_data::SeedRingBuffer;
use spt_lifecycle::{CustodyTotals, ShardCustodySlab};
use spt_metrics::{ShardMetrics, StepMetricsRegistry};
use std::cell::RefCell;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

pub struct R1Config {
    pub addr: SocketAddr,
    pub op_type: OpType,
    pub object_size: usize,
    pub concurrency: usize,
    pub io_threads: usize,
    pub creds: SigV4Credentials,
    pub ring: Arc<SeedRingBuffer>,
    pub keys: Arc<KeySource>,
    pub throttle: Option<Arc<PacedRateThrottle>>,
    pub tls: Arc<TlsClientState>,
    pub knownbad_iters: u32,
    pub stop_flag: Arc<AtomicBool>,
    pub registry: Arc<StepMetricsRegistry>,
}

/// Runs Arm R1 across `io_threads` pinned `current_thread` Tokio runtimes and returns
/// exact reconciled `CustodyTotals` across all shards.
pub fn run_r1(cfg: Arc<R1Config>) -> io::Result<CustodyTotals> {
    let shards = cfg.io_threads.max(1);
    let cpus = allowed_cpus();
    let mut handles = Vec::with_capacity(shards);

    for shard_idx in 0..shards {
        let base_c = cfg.concurrency / shards;
        let rem = cfg.concurrency % shards;
        let shard_c = base_c + usize::from(shard_idx < rem);
        if shard_c == 0 {
            continue;
        }
        let pin_cpu = if !cpus.is_empty() {
            Some(cpus[shard_idx % cpus.len()])
        } else {
            None
        };
        let cfg_clone = Arc::clone(&cfg);
        let shard_metrics = Arc::clone(&cfg.registry.shards[shard_idx]);

        let handle = std::thread::Builder::new()
            .name(format!("spt-r1-shard-{shard_idx}"))
            .spawn(move || -> io::Result<CustodyTotals> {
                if let Some(cpu) = pin_cpu {
                    let _ = pin_current_thread(cpu);
                }
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()?;
                let local = tokio::task::LocalSet::new();
                rt.block_on(local.run_until(run_shard(cfg_clone, shard_c, shard_metrics)))
            })?;
        handles.push(handle);
    }

    let mut total = CustodyTotals::default();
    for h in handles {
        let shard_totals = h
            .join()
            .map_err(|_| io::Error::other("r1 shard thread panicked"))??;
        total.add_assign(shard_totals);
    }
    Ok(total)
}

async fn run_shard(
    cfg: Arc<R1Config>,
    shard_concurrency: usize,
    metrics: Arc<ShardMetrics>,
) -> io::Result<CustodyTotals> {
    let slab = Rc::new(RefCell::new(ShardCustodySlab::with_capacity(
        shard_concurrency.saturating_mul(2).max(16),
    )));

    // Pre-connect `shard_concurrency` connections before timed load begins (Netty parity).
    let mut preconnected = Vec::with_capacity(shard_concurrency);
    for _ in 0..shard_concurrency {
        let stream = open_connection(&cfg).await?;
        preconnected.push(Some(stream));
    }

    let mut tasks = Vec::with_capacity(shard_concurrency);
    for conn in preconnected {
        let cfg_c = Arc::clone(&cfg);
        let metrics_c = Arc::clone(&metrics);
        let slab_c = Rc::clone(&slab);
        tasks.push(tokio::task::spawn_local(async move {
            connection_loop(cfg_c, conn, metrics_c, slab_c).await;
        }));
    }

    for t in tasks {
        let _ = t.await;
    }

    let totals = slab.borrow_mut().finalize_stop();
    Ok(totals)
}

async fn open_connection(cfg: &R1Config) -> io::Result<BakeoffStream> {
    let tokio_tcp =
        connect_configured_tcp_async(cfg.addr, cfg.op_type, cfg.object_size, CONNECT_TIMEOUT)
            .await?;
    cfg.tls.wrap(tokio_tcp).await
}

async fn connection_loop(
    cfg: Arc<R1Config>,
    mut conn: Option<BakeoffStream>,
    metrics: Arc<ShardMetrics>,
    slab: Rc<RefCell<ShardCustodySlab>>,
) {
    let mut signer = SigV4Signer::new(cfg.creds.clone());
    let mut uri_buf = String::with_capacity(128);
    let mut req_head = Vec::with_capacity(512);
    let mut read_buf = vec![0u8; 64 * 1024];
    let mut extra_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut ring_offset = 0usize;

    while !cfg.stop_flag.load(Ordering::Relaxed) {
        if let Some(ref throttle) = cfg.throttle
            && let Some(delay) = throttle.reserve_delay()
        {
            tokio::time::sleep(delay).await;
            if cfg.stop_flag.load(Ordering::Relaxed) {
                break;
            }
        }

        let Some(handle) = slab.borrow_mut().admit_generated() else {
            tokio::task::yield_now().await;
            continue;
        };
        let _ = slab.borrow_mut().mark_driver_queued(handle);

        let op_start = Instant::now();

        // Ensure connected (non-blocking async connect + TLS handshake timed inside op_start)
        let stream = match conn.as_mut() {
            Some(s) => s,
            None => match open_connection(&cfg).await {
                Ok(s) => {
                    conn = Some(s);
                    conn.as_mut().expect("just set")
                }
                Err(_) => {
                    let _ = slab.borrow_mut().complete(handle, AccountedState::Failed);
                    metrics.record_failure();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            },
        };

        // Optional known-bad calibrated per-op CPU regression work (+3-4% CPU/op).
        if cfg.knownbad_iters > 0 {
            let mut acc = [0u8; 32];
            for iter in 0..cfg.knownbad_iters {
                let mut ctx = digest::Context::new(&digest::SHA256);
                ctx.update(&acc);
                ctx.update(&iter.to_le_bytes());
                let d = ctx.finish();
                acc.copy_from_slice(d.as_ref());
            }
            std::hint::black_box(acc);
        }

        cfg.keys.next_uri(&mut uri_buf);
        let content_len = if cfg.op_type == OpType::Create {
            cfg.object_size
        } else {
            0
        };
        signer.write_http1_request_headers(cfg.op_type, &uri_buf, content_len, &mut req_head);

        let _ = slab.borrow_mut().mark_dispatched(handle);
        metrics.inc_in_flight();

        let res = execute_one_http1(
            stream,
            &req_head,
            &cfg.ring,
            ring_offset,
            content_len,
            &mut read_buf,
            &mut extra_buf,
        )
        .await;

        metrics.dec_in_flight();
        ring_offset = ring_offset.wrapping_add(content_len) % cfg.ring.len();

        match res {
            Ok((status, bytes_xferred, ttfb_us, latency_us, close_after)) => {
                let dur_us = op_start.elapsed().as_micros() as u64;
                if (200..300).contains(&status) {
                    let _ = slab.borrow_mut().complete(handle, AccountedState::Accepted);
                    metrics.record_success(bytes_xferred as u64, dur_us, latency_us, ttfb_us);
                } else {
                    let _ = slab.borrow_mut().complete(handle, AccountedState::Failed);
                    metrics.record_failure();
                    conn = None;
                    continue;
                }
                if close_after {
                    conn = None;
                }
            }
            Err(_) => {
                let _ = slab.borrow_mut().complete(handle, AccountedState::Failed);
                metrics.record_failure();
                conn = None;
            }
        }
    }
}

/// Sends one HTTP/1.1 request (vectored `write_vectored` for zero-copy PUT payload) and drains
/// the full response body within `IDLE_TIMEOUT`.
async fn execute_one_http1(
    stream: &mut BakeoffStream,
    req_head: &[u8],
    ring: &SeedRingBuffer,
    ring_offset: usize,
    put_len: usize,
    read_buf: &mut [u8],
    extra_buf: &mut Vec<u8>,
) -> io::Result<(u16, usize, u64, u64, bool)> {
    let req_start = Instant::now();

    // Write headers + optional PUT payload via zero-copy slices from the 4 MiB PRNG ring.
    if put_len == 0 {
        tokio::time::timeout(IDLE_TIMEOUT, stream.write_all(req_head))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "write timeout"))??;
    } else {
        // First vectored write combines HTTP headers + first ring slice.
        let first_slice = ring.slice_at(ring_offset, put_len);
        let mut head_pos = 0usize;
        let mut body_sent = 0usize;

        while head_pos < req_head.len() {
            let bufs = [
                IoSlice::new(&req_head[head_pos..]),
                IoSlice::new(first_slice),
            ];
            let n = tokio::time::timeout(IDLE_TIMEOUT, stream.write_vectored(&bufs))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "writev timeout"))??;
            if n == 0 {
                return Err(io::Error::new(io::ErrorKind::WriteZero, "eof on writev"));
            }
            let head_rem = req_head.len() - head_pos;
            if n <= head_rem {
                head_pos += n;
            } else {
                head_pos = req_head.len();
                body_sent = n - head_rem;
            }
        }
        while body_sent < put_len {
            let slice = ring.slice_at(ring_offset + body_sent, put_len - body_sent);
            let n = tokio::time::timeout(IDLE_TIMEOUT, stream.write(slice))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "body write timeout"))??;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "eof on body write",
                ));
            }
            body_sent += n;
        }
    }

    // Flush buffered TLS ciphertext (C2: tokio-rustls poll_write may buffer tail records until flush).
    tokio::time::timeout(IDLE_TIMEOUT, stream.flush())
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "flush timeout"))??;

    let req_done = Instant::now();

    // Read response headers
    extra_buf.clear();
    let mut first_byte_at: Option<Instant> = None;
    let head = loop {
        let n = tokio::time::timeout(IDLE_TIMEOUT, stream.read(read_buf))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "read head timeout"))??;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "eof before response headers",
            ));
        }
        if first_byte_at.is_none() {
            first_byte_at = Some(Instant::now());
        }
        extra_buf.extend_from_slice(&read_buf[..n]);
        if let Some(parsed) = parse_response_head(extra_buf)? {
            break parsed;
        }
        if extra_buf.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "response headers exceed 64 KiB",
            ));
        }
    };

    let ttfb_us = first_byte_at
        .unwrap_or_else(Instant::now)
        .saturating_duration_since(req_start)
        .as_micros() as u64;
    let latency_us = first_byte_at
        .unwrap_or_else(Instant::now)
        .saturating_duration_since(req_done)
        .as_micros() as u64;

    // Drain full response body (work-equivalence invariant #6)
    let mut body_bytes = extra_buf.len() - head.head_len;
    if head.chunked {
        let mut chunk_buf = extra_buf[head.head_len..].to_vec();
        let mut total_chunk_wire = 0usize;
        loop {
            let (consumed, done) = scan_chunked_progress(&chunk_buf)?;
            total_chunk_wire += consumed;
            if done {
                break;
            }
            if consumed > 0 {
                chunk_buf.drain(..consumed);
            }
            let n = tokio::time::timeout(IDLE_TIMEOUT, stream.read(read_buf))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "chunk read timeout"))??;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "eof mid-chunked body",
                ));
            }
            chunk_buf.extend_from_slice(&read_buf[..n]);
        }
        body_bytes = total_chunk_wire;
    } else if let Some(expected_len) = head.content_length {
        while body_bytes < expected_len {
            let remaining = expected_len - body_bytes;
            let to_read = remaining.min(read_buf.len());
            let n = tokio::time::timeout(IDLE_TIMEOUT, stream.read(&mut read_buf[..to_read]))
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "body read timeout"))??;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "eof before Content-Length satisfied",
                ));
            }
            body_bytes += n;
        }
    }

    let bytes_xferred = if put_len > 0 { put_len } else { body_bytes };
    Ok((
        head.status,
        bytes_xferred,
        ttfb_us,
        latency_us,
        head.connection_close,
    ))
}
