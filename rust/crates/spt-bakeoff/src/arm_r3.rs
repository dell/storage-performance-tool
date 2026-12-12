//! Arm R3 (Standard multi-threaded Tokio work-stealing + low-level `hyper::client::conn::http1`).
//!
//! Parity improvements (M4 / M10):
//! - Zero-copy PUT body via `Bytes::from_owner` backed directly by the shared 4 MiB `SeedRingBuffer`
//! - Streaming GET response body frame counting (zero full-body concatenation)
//! - Non-blocking async TCP connect (`connect_configured_tcp_async`)
//! - Clean `Connection: close` handling so server-initiated closes never fail the next op

use crate::pacing::{KeySource, PacedRateThrottle};
use crate::sigv4::{DEFAULT_USER_AGENT, SigV4Credentials, SigV4Signer};
use crate::sockopts::connect_configured_tcp_async;
use bytes::Bytes;
use http::header::CONNECTION;
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1::{self, SendRequest};
use hyper_util::rt::TokioIo;
use spt_core::{AccountedState, OpType};
use spt_data::SeedRingBuffer;
use spt_lifecycle::{CustodyTotals, ShardCustodySlab};
use spt_metrics::{ShardMetrics, StepMetricsRegistry};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Zero-copy `Bytes` owner pointing directly into the immutable 4 MiB `SeedRingBuffer`.
struct RingSliceOwner {
    ring: Arc<SeedRingBuffer>,
    offset: usize,
    len: usize,
}

impl AsRef<[u8]> for RingSliceOwner {
    fn as_ref(&self) -> &[u8] {
        self.ring.slice_at(self.offset, self.len)
    }
}

fn zero_copy_put_bytes(ring: &Arc<SeedRingBuffer>, ring_offset: usize, put_len: usize) -> Bytes {
    if put_len == 0 {
        return Bytes::new();
    }
    let slice = ring.slice_at(ring_offset, put_len);
    if slice.len() == put_len {
        return Bytes::from_owner(RingSliceOwner {
            ring: Arc::clone(ring),
            offset: ring_offset,
            len: put_len,
        });
    }
    // Non-power-of-two size wrapping across the 4 MiB ring boundary: stitch two slices.
    let mut v = Vec::with_capacity(put_len);
    let mut copied = 0usize;
    while copied < put_len {
        let s = ring.slice_at(ring_offset + copied, put_len - copied);
        v.extend_from_slice(s);
        copied += s.len();
    }
    Bytes::from(v)
}

pub struct R3Config {
    pub addr: SocketAddr,
    pub op_type: OpType,
    pub object_size: usize,
    pub concurrency: usize,
    pub worker_threads: usize,
    pub creds: SigV4Credentials,
    pub ring: Arc<SeedRingBuffer>,
    pub keys: Arc<KeySource>,
    pub throttle: Option<Arc<PacedRateThrottle>>,
    pub stop_flag: Arc<AtomicBool>,
    pub registry: Arc<StepMetricsRegistry>,
}

pub fn run_r3(cfg: Arc<R3Config>) -> io::Result<CustodyTotals> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.worker_threads.max(1))
        .enable_all()
        .build()?;

    rt.block_on(async move {
        // Pre-connect `concurrency` hyper HTTP/1.1 connections before timed load begins.
        let mut senders = Vec::with_capacity(cfg.concurrency);
        for _ in 0..cfg.concurrency {
            senders.push(Some(open_hyper_conn(&cfg).await?));
        }

        let shard_count = cfg.registry.shards.len();
        let mut tasks = Vec::with_capacity(cfg.concurrency);
        for (idx, sender) in senders.into_iter().enumerate() {
            let cfg_c = Arc::clone(&cfg);
            let metrics_c = Arc::clone(&cfg.registry.shards[idx % shard_count]);
            tasks.push(tokio::spawn(async move {
                hyper_conn_loop(cfg_c, sender, metrics_c).await
            }));
        }

        let mut total = CustodyTotals::default();
        for t in tasks {
            if let Ok(t_tot) = t.await {
                total.add_assign(t_tot);
            }
        }
        Ok(total)
    })
}

async fn open_hyper_conn(cfg: &R3Config) -> io::Result<SendRequest<Full<Bytes>>> {
    let tokio_tcp =
        connect_configured_tcp_async(cfg.addr, cfg.op_type, cfg.object_size, CONNECT_TIMEOUT)
            .await?;
    let io = TokioIo::new(tokio_tcp);
    let (sender, conn) = http1::handshake(io)
        .await
        .map_err(|e| io::Error::other(format!("hyper handshake failed: {e}")))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(sender)
}

async fn hyper_conn_loop(
    cfg: Arc<R3Config>,
    mut sender: Option<SendRequest<Full<Bytes>>>,
    metrics: Arc<ShardMetrics>,
) -> CustodyTotals {
    let mut slab = ShardCustodySlab::with_capacity(4);
    let mut signer = SigV4Signer::new(cfg.creds.clone());
    let mut uri_buf = String::with_capacity(128);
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

        let Some(handle) = slab.admit_generated() else {
            tokio::task::yield_now().await;
            continue;
        };
        let _ = slab.mark_driver_queued(handle);

        let op_start = Instant::now();
        let conn = match sender.as_mut() {
            Some(s) if !s.is_closed() => s,
            _ => match open_hyper_conn(&cfg).await {
                Ok(s) => {
                    sender = Some(s);
                    sender.as_mut().expect("just set")
                }
                Err(_) => {
                    sender = None;
                    let _ = slab.complete(handle, AccountedState::Failed);
                    metrics.record_failure();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
            },
        };

        cfg.keys.next_uri(&mut uri_buf);
        let put_len = if cfg.op_type == OpType::Create {
            cfg.object_size
        } else {
            0
        };
        let (amz_date, payload_hash, auth) =
            signer.build_hyper_headers(cfg.op_type, &uri_buf, put_len);

        let method = if cfg.op_type == OpType::Create {
            Method::PUT
        } else {
            Method::GET
        };
        let body_bytes = zero_copy_put_bytes(&cfg.ring, ring_offset, put_len);

        let req = match Request::builder()
            .method(method)
            .uri(&uri_buf)
            .header("host", &cfg.creds.host_header)
            .header("content-length", put_len.to_string())
            .header("user-agent", DEFAULT_USER_AGENT)
            .header("x-amz-date", amz_date)
            .header("x-amz-content-sha256", payload_hash)
            .header("authorization", auth)
            .body(Full::new(body_bytes))
        {
            Ok(r) => r,
            Err(_) => {
                let _ = slab.complete(handle, AccountedState::Failed);
                metrics.record_failure();
                continue;
            }
        };

        let _ = slab.mark_dispatched(handle);
        metrics.inc_in_flight();

        let res = tokio::time::timeout(IDLE_TIMEOUT, async {
            conn.ready().await?;
            let resp = conn.send_request(req).await?;
            let first_byte = Instant::now();
            let status = resp.status().as_u16();
            let close_after = resp
                .headers()
                .get(CONNECTION)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| s.to_ascii_lowercase().contains("close"));
            let mut body = resp.into_body();
            let mut resp_len = 0usize;
            while let Some(frame_res) = body.frame().await {
                let frame = frame_res?;
                if let Some(data) = frame.data_ref() {
                    resp_len += data.len();
                }
            }
            Ok::<_, hyper::Error>((status, resp_len, first_byte, close_after))
        })
        .await;

        metrics.dec_in_flight();
        ring_offset = ring_offset.wrapping_add(put_len) % cfg.ring.len();

        match res {
            Ok(Ok((status, resp_len, first_byte, close_after))) if (200..300).contains(&status) => {
                let dur_us = op_start.elapsed().as_micros() as u64;
                let ttfb_us = first_byte.saturating_duration_since(op_start).as_micros() as u64;
                let xferred = if put_len > 0 { put_len } else { resp_len };
                let _ = slab.complete(handle, AccountedState::Accepted);
                metrics.record_success(xferred as u64, dur_us, ttfb_us, ttfb_us);
                if close_after {
                    sender = None;
                }
            }
            _ => {
                let _ = slab.complete(handle, AccountedState::Failed);
                metrics.record_failure();
                sender = None;
            }
        }
    }

    slab.finalize_stop()
}
