//! Arm R2 (Linux `monoio` `io_uring` thread-per-core + custom `httparse` HTTP/1.1).

#[cfg(all(target_os = "linux", feature = "io_uring"))]
use crate::http1_parse::{parse_response_head, scan_chunked_progress};
#[cfg(all(target_os = "linux", feature = "io_uring"))]
use crate::sigv4::SigV4Signer;
#[cfg(all(target_os = "linux", feature = "io_uring"))]
use crate::sockopts::{allowed_cpus, connect_configured_tcp, pin_current_thread};
use spt_core::OpType;
use spt_data::SeedRingBuffer;
use spt_lifecycle::CustodyTotals;
use spt_metrics::StepMetricsRegistry;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

#[cfg_attr(not(all(target_os = "linux", feature = "io_uring")), allow(dead_code))]
pub struct R2Config {
    pub addr: SocketAddr,
    pub op_type: OpType,
    pub object_size: usize,
    pub concurrency: usize,
    pub io_threads: usize,
    pub creds: crate::sigv4::SigV4Credentials,
    pub ring: Arc<SeedRingBuffer>,
    pub keys: Arc<crate::pacing::KeySource>,
    pub throttle: Option<Arc<crate::pacing::PacedRateThrottle>>,
    pub stop_flag: Arc<AtomicBool>,
    pub registry: Arc<StepMetricsRegistry>,
}

#[cfg(not(all(target_os = "linux", feature = "io_uring")))]
pub fn run_r2(_cfg: Arc<R2Config>) -> io::Result<CustodyTotals> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "R2 requires Linux with --features io_uring",
    ))
}

/// Zero-copy `monoio::buf::IoBuf` view directly into the immutable `SeedRingBuffer`.
#[cfg(all(target_os = "linux", feature = "io_uring"))]
struct RingChunk {
    _ring: Arc<SeedRingBuffer>,
    ptr: *const u8,
    len: usize,
}

#[cfg(all(target_os = "linux", feature = "io_uring"))]
unsafe impl monoio::buf::IoBuf for RingChunk {
    fn read_ptr(&self) -> *const u8 {
        self.ptr
    }

    fn bytes_init(&self) -> usize {
        self.len
    }
}

#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub fn run_r2(cfg: Arc<R2Config>) -> io::Result<CustodyTotals> {
    use spt_core::AccountedState;
    use spt_lifecycle::ShardCustodySlab;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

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
            .name(format!("spt-r2-shard-{shard_idx}"))
            .spawn(move || -> io::Result<CustodyTotals> {
                if let Some(cpu) = pin_cpu {
                    let _ = pin_current_thread(cpu);
                }
                let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
                    .enable_timer()
                    .build()
                    .map_err(|e| io::Error::other(format!("monoio io_uring init failed: {e}")))?;

                rt.block_on(async move {
                    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};
                    use monoio::net::TcpStream;

                    let slab = Rc::new(RefCell::new(ShardCustodySlab::with_capacity(
                        shard_c.saturating_mul(2).max(16),
                    )));

                    // Pre-connect `shard_c` TCP sockets configured identically to Netty.
                    let mut preconnected = Vec::with_capacity(shard_c);
                    for _ in 0..shard_c {
                        let std_tcp = connect_configured_tcp(
                            cfg_clone.addr,
                            cfg_clone.op_type,
                            cfg_clone.object_size,
                            CONNECT_TIMEOUT,
                        )?;
                        let stream = TcpStream::from_std(std_tcp)?;
                        preconnected.push(Some(stream));
                    }

                    let mut tasks = Vec::with_capacity(shard_c);
                    for mut conn in preconnected {
                        let cfg_c = Arc::clone(&cfg_clone);
                        let metrics_c = Arc::clone(&shard_metrics);
                        let slab_c = Rc::clone(&slab);
                        tasks.push(monoio::spawn(async move {
                            let mut signer = SigV4Signer::new(cfg_c.creds.clone());
                            let mut uri_buf = String::with_capacity(128);
                            let mut req_head = Vec::with_capacity(
                                if cfg_c.op_type == OpType::Create && cfg_c.object_size <= 16 * 1024
                                {
                                    512 + cfg_c.object_size
                                } else {
                                    512
                                },
                            );
                            let mut read_buf = vec![0u8; 64 * 1024];
                            let mut extra_buf = Vec::with_capacity(64 * 1024);
                            let mut ring_offset = 0usize;

                            while !cfg_c.stop_flag.load(Ordering::Relaxed) {
                                if let Some(ref throttle) = cfg_c.throttle
                                    && let Some(delay) = throttle.reserve_delay()
                                {
                                    monoio::time::sleep(delay).await;
                                    if cfg_c.stop_flag.load(Ordering::Relaxed) {
                                        break;
                                    }
                                }

                                let Some(handle) = slab_c.borrow_mut().admit_generated() else {
                                    monoio::time::sleep(Duration::from_micros(50)).await;
                                    continue;
                                };
                                let _ = slab_c.borrow_mut().mark_driver_queued(handle);

                                let stream = match conn.as_mut() {
                                    Some(s) => s,
                                    None => match connect_configured_tcp(
                                        cfg_c.addr,
                                        cfg_c.op_type,
                                        cfg_c.object_size,
                                        CONNECT_TIMEOUT,
                                    )
                                    .and_then(TcpStream::from_std)
                                    {
                                        Ok(s) => {
                                            conn = Some(s);
                                            conn.as_mut().expect("just set")
                                        }
                                        Err(_) => {
                                            let _ = slab_c
                                                .borrow_mut()
                                                .complete(handle, AccountedState::Failed);
                                            metrics_c.record_failure();
                                            continue;
                                        }
                                    },
                                };

                                cfg_c.keys.next_uri(&mut uri_buf);
                                let put_len = if cfg_c.op_type == OpType::Create {
                                    cfg_c.object_size
                                } else {
                                    0
                                };
                                signer.write_http1_request_headers(
                                    cfg_c.op_type,
                                    &uri_buf,
                                    put_len,
                                    &mut req_head,
                                );

                                let _ = slab_c.borrow_mut().mark_dispatched(handle);
                                metrics_c.inc_in_flight();
                                let op_start = Instant::now();

                                // Coalesce small PUT payloads (<= 16 KiB) with headers into a single
                                // io_uring write submission (matching R1's single writev syscall).
                                let inline_body = put_len > 0 && put_len <= 16 * 1024;
                                if inline_body {
                                    let mut copied = 0usize;
                                    while copied < put_len {
                                        let s = cfg_c
                                            .ring
                                            .slice_at(ring_offset + copied, put_len - copied);
                                        req_head.extend_from_slice(s);
                                        copied += s.len();
                                    }
                                }

                                // Write headers (plus inline small body if applicable)
                                let head_owned = std::mem::take(&mut req_head);
                                let (w_res, head_back) = match monoio::time::timeout(
                                    IDLE_TIMEOUT,
                                    stream.write_all(head_owned),
                                )
                                .await
                                {
                                    Ok(pair) => pair,
                                    Err(_) => {
                                        metrics_c.dec_in_flight();
                                        let _ = slab_c
                                            .borrow_mut()
                                            .complete(handle, AccountedState::Failed);
                                        metrics_c.record_failure();
                                        conn = None;
                                        req_head = Vec::with_capacity(512);
                                        continue;
                                    }
                                };
                                req_head = head_back;
                                if w_res.is_err() {
                                    metrics_c.dec_in_flight();
                                    let _ = slab_c
                                        .borrow_mut()
                                        .complete(handle, AccountedState::Failed);
                                    metrics_c.record_failure();
                                    conn = None;
                                    continue;
                                }

                                // Write remaining large PUT body from deterministic ring buffer (zero-copy via RingChunk)
                                let mut body_ok = true;
                                if put_len > 0 && !inline_body {
                                    let mut sent = 0usize;
                                    while sent < put_len {
                                        let slice = cfg_c.ring.slice_at(
                                            ring_offset + sent,
                                            (put_len - sent).min(256 * 1024),
                                        );
                                        let chunk_len = slice.len();
                                        let chunk = RingChunk {
                                            _ring: Arc::clone(&cfg_c.ring),
                                            ptr: slice.as_ptr(),
                                            len: chunk_len,
                                        };
                                        let res = monoio::time::timeout(
                                            IDLE_TIMEOUT,
                                            stream.write_all(chunk),
                                        )
                                        .await;
                                        match res {
                                            Ok((Ok(_), _)) => sent += chunk_len,
                                            _ => {
                                                body_ok = false;
                                                break;
                                            }
                                        }
                                    }
                                }
                                if !body_ok {
                                    metrics_c.dec_in_flight();
                                    let _ = slab_c
                                        .borrow_mut()
                                        .complete(handle, AccountedState::Failed);
                                    metrics_c.record_failure();
                                    conn = None;
                                    continue;
                                }

                                let req_done = Instant::now();
                                extra_buf.clear();
                                let mut first_byte_at: Option<Instant> = None;
                                let mut parsed_head = None;

                                while parsed_head.is_none() {
                                    let buf_owned = std::mem::take(&mut read_buf);
                                    let res =
                                        monoio::time::timeout(IDLE_TIMEOUT, stream.read(buf_owned))
                                            .await;
                                    match res {
                                        Ok((Ok(0), back)) => {
                                            read_buf = back;
                                            break;
                                        }
                                        Ok((Ok(n), back)) => {
                                            if first_byte_at.is_none() {
                                                first_byte_at = Some(Instant::now());
                                            }
                                            extra_buf.extend_from_slice(&back[..n]);
                                            read_buf = back;
                                            match parse_response_head(&extra_buf) {
                                                Ok(Some(h)) => parsed_head = Some(h),
                                                Ok(None) => {}
                                                Err(_) => break,
                                            }
                                        }
                                        Ok((Err(_), back)) => {
                                            read_buf = back;
                                            break;
                                        }
                                        Err(_) => {
                                            read_buf = vec![0u8; 64 * 1024];
                                            break;
                                        }
                                    }
                                }

                                let Some(head) = parsed_head else {
                                    metrics_c.dec_in_flight();
                                    let _ = slab_c
                                        .borrow_mut()
                                        .complete(handle, AccountedState::Failed);
                                    metrics_c.record_failure();
                                    conn = None;
                                    continue;
                                };

                                let ttfb_us = first_byte_at
                                    .unwrap_or_else(Instant::now)
                                    .saturating_duration_since(op_start)
                                    .as_micros()
                                    as u64;
                                let latency_us = first_byte_at
                                    .unwrap_or_else(Instant::now)
                                    .saturating_duration_since(req_done)
                                    .as_micros()
                                    as u64;

                                let mut body_bytes = extra_buf.len() - head.head_len;
                                let mut drain_ok = true;
                                if head.chunked {
                                    let mut chunk_buf = extra_buf[head.head_len..].to_vec();
                                    let mut total_wire = 0usize;
                                    loop {
                                        match scan_chunked_progress(&chunk_buf) {
                                            Ok((consumed, true)) => {
                                                total_wire += consumed;
                                                break;
                                            }
                                            Ok((consumed, false)) => {
                                                total_wire += consumed;
                                                if consumed > 0 {
                                                    chunk_buf.drain(..consumed);
                                                }
                                            }
                                            Err(_) => {
                                                drain_ok = false;
                                                break;
                                            }
                                        }
                                        let buf_owned = std::mem::take(&mut read_buf);
                                        match monoio::time::timeout(
                                            IDLE_TIMEOUT,
                                            stream.read(buf_owned),
                                        )
                                        .await
                                        {
                                            Ok((Ok(n), back)) if n > 0 => {
                                                chunk_buf.extend_from_slice(&back[..n]);
                                                read_buf = back;
                                            }
                                            Ok((_, back)) => {
                                                read_buf = back;
                                                drain_ok = false;
                                                break;
                                            }
                                            Err(_) => {
                                                read_buf = vec![0u8; 64 * 1024];
                                                drain_ok = false;
                                                break;
                                            }
                                        }
                                    }
                                    body_bytes = total_wire;
                                } else if let Some(expected_len) = head.content_length {
                                    while body_bytes < expected_len {
                                        let buf_owned = std::mem::take(&mut read_buf);
                                        match monoio::time::timeout(
                                            IDLE_TIMEOUT,
                                            stream.read(buf_owned),
                                        )
                                        .await
                                        {
                                            Ok((Ok(n), back)) if n > 0 => {
                                                body_bytes += n;
                                                read_buf = back;
                                            }
                                            Ok((_, back)) => {
                                                read_buf = back;
                                                drain_ok = false;
                                                break;
                                            }
                                            Err(_) => {
                                                read_buf = vec![0u8; 64 * 1024];
                                                drain_ok = false;
                                                break;
                                            }
                                        }
                                    }
                                }

                                metrics_c.dec_in_flight();
                                ring_offset = ring_offset.wrapping_add(put_len) % cfg_c.ring.len();
                                let dur_us = op_start.elapsed().as_micros() as u64;

                                if drain_ok && (200..300).contains(&head.status) {
                                    let xferred = if put_len > 0 { put_len } else { body_bytes };
                                    let _ = slab_c
                                        .borrow_mut()
                                        .complete(handle, AccountedState::Accepted);
                                    metrics_c.record_success(
                                        xferred as u64,
                                        dur_us,
                                        latency_us,
                                        ttfb_us,
                                    );
                                    if head.connection_close {
                                        conn = None;
                                    }
                                } else {
                                    let _ = slab_c
                                        .borrow_mut()
                                        .complete(handle, AccountedState::Failed);
                                    metrics_c.record_failure();
                                    conn = None;
                                }
                            }
                        }));
                    }

                    for t in tasks {
                        t.await;
                    }
                    Ok(slab.borrow_mut().finalize_stop())
                })
            })?;
        handles.push(handle);
    }

    let mut total = CustodyTotals::default();
    for h in handles {
        let shard_totals = h
            .join()
            .map_err(|_| io::Error::other("r2 shard thread panicked"))??;
        total.add_assign(shard_totals);
    }
    Ok(total)
}
