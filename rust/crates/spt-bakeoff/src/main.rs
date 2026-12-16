mod arm_r1;
mod arm_r2;
mod arm_r3;
mod http1_parse;
mod pacing;
mod sigv4;
mod sockopts;
mod tls;

use arm_r1::{R1Config, run_r1};
use arm_r2::{R2Config, run_r2};
use arm_r3::{R3Config, run_r3};
use clap::{Parser, ValueEnum};
use pacing::{KeySource, PacedRateThrottle};
use serde::Serialize;
use sigv4::SigV4Credentials;
use sockopts::{probe_io_uring, process_voluntary_ctxt_switches};
use spt_build_info::EngineBuildInfo;
use spt_core::OpType;
use spt_data::SeedRingBuffer;
use spt_metrics::{CsvMetricsWriter, StepMetricsRegistry, control_router};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tls::{PqcMode, TlsArm, TlsClientState};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum BakeoffArm {
    R1,
    R1Knownbad,
    R2,
    R3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum CliOp {
    Write,
    Read,
}

#[derive(Parser, Debug)]
#[command(
    name = "spt-bakeoff",
    about = "SPT v6 Milestone 0 Hot-Path Bake-Off Engine"
)]
struct Args {
    /// Print immutable EngineBuildIdentity JSON and exit.
    #[arg(long)]
    version: bool,

    /// Probe io_uring_setup() inside this environment and exit (0 = supported, 1 = blocked).
    #[arg(long)]
    io_uring_probe: bool,

    /// Hot-path I/O arm under test.
    #[arg(long, value_enum, default_value_t = BakeoffArm::R1)]
    arm: BakeoffArm,

    /// TLS stack arm (Part B; always runs on frozen base I/O R1).
    #[arg(long, value_enum, default_value_t = TlsArm::None)]
    tls: TlsArm,

    /// TLS PQC mode (`off`, `prefer`, `require`).
    #[arg(long, value_enum, default_value_t = PqcMode::Off)]
    pqc_mode: PqcMode,

    /// Workload operation (`write` or `read`).
    #[arg(long, value_enum, default_value_t = CliOp::Write)]
    op: CliOp,

    /// Object payload size in bytes.
    #[arg(long, default_value_t = 4096)]
    object_size: usize,

    /// Concurrency limit.
    #[arg(long, default_value_t = 64)]
    concurrency: usize,

    /// I/O shard / event-loop thread count (default 4 matching Java EventLoopDefaults on 6 cores).
    #[arg(long, default_value_t = 4)]
    io_threads: usize,

    /// Optional paced rate limit in ops/sec (0 = unthrottled).
    #[arg(long, default_value_t = 0.0)]
    rate: f64,

    /// Timed step duration in seconds (220s for swfs, 120s for wrk2).
    #[arg(long, default_value_t = 220)]
    duration_secs: u64,

    /// Harness steady-window start second for `getrusage` VCS snapshot (30s for swfs, 20s for wrk2).
    #[arg(long, default_value_t = 30)]
    steady_start_secs: u64,

    /// Harness steady-window end second for `getrusage` VCS snapshot (210s for swfs, 110s for wrk2).
    #[arg(long, default_value_t = 210)]
    steady_end_secs: u64,

    /// Target endpoint (`http://host:port` or `https://host:port`).
    #[arg(long, default_value = "http://127.0.0.1:8333")]
    endpoint: String,

    /// Target bucket name.
    #[arg(long, default_value = "spt-bakeoff")]
    bucket: String,

    /// Optional object key prefix for WRITE operations.
    #[arg(long, default_value = "rust-bakeoff")]
    prefix: String,

    /// S3 access key (or env S3_ACCESS_KEY).
    #[arg(long, env = "S3_ACCESS_KEY", hide_env_values = true)]
    access_key: Option<String>,

    /// S3 secret key (or env S3_SECRET_KEY).
    #[arg(long, env = "S3_SECRET_KEY", hide_env_values = true)]
    secret_key: Option<String>,

    /// S3 region.
    #[arg(long, default_value = "us-east-1")]
    region: String,

    /// Optional SPT items.csv file for READ hot set (if omitted, uses synthetic `object-0000..4095`).
    #[arg(long)]
    items_file: Option<PathBuf>,

    /// Base log directory (`<log-dir>/log/<step-id>/...`).
    #[arg(long, env = "SPT_LOG_DIR", default_value = ".")]
    log_dir: PathBuf,

    /// Step identifier.
    #[arg(long, default_value = "rust-bakeoff-step")]
    step_id: String,

    /// Local HTTP control/metrics API bind host (use 0.0.0.0 on wrk1 for controller polling).
    #[arg(long, default_value = "127.0.0.1")]
    api_bind: String,

    /// Local HTTP control/metrics API bind port (0 disables listener).
    #[arg(long, default_value_t = 9999)]
    api_port: u16,

    /// Extra SHA-256 iterations per op for `r1-knownbad` calibrated regression control.
    #[arg(long, default_value_t = 40)]
    knownbad_iters: u32,
}

#[derive(Serialize)]
struct BakeoffRusageSummary {
    arm: String,
    tls_arm: String,
    pqc_mode: String,
    steady_start_secs: u64,
    steady_end_secs: u64,
    steady_captured_start: bool,
    steady_captured_end: bool,
    steady_elapsed_start_s: f64,
    steady_elapsed_end_s: f64,
    steady_elapsed_delta_s: f64,
    nvcsw_start: u64,
    nvcsw_end: u64,
    nvcsw_steady_delta: u64,
    count_succ_start: u64,
    count_succ_end: u64,
    count_succ_steady_delta: u64,
    selected: u64,
    accepted: u64,
    failed: u64,
    unattempted: u64,
    unresolved: u64,
    in_custody: u64,
    terminally_reconciled: bool,
}

#[derive(Default, Clone, Copy, Debug, PartialEq)]
struct SteadyWindowCapture {
    nvcsw_start: u64,
    nvcsw_end: u64,
    count_succ_start: u64,
    count_succ_end: u64,
    elapsed_start_s: f64,
    elapsed_end_s: f64,
    captured_start: bool,
    captured_end: bool,
}

impl SteadyWindowCapture {
    fn observe_edges(
        &mut self,
        elapsed: Duration,
        steady_start_secs: u64,
        steady_end_secs: u64,
        mut sample: impl FnMut() -> (u64, u64, f64),
    ) {
        if !self.captured_start && elapsed >= Duration::from_secs(steady_start_secs) {
            let (nvcsw, succ, elapsed_s) = sample();
            self.nvcsw_start = nvcsw;
            self.count_succ_start = succ;
            self.elapsed_start_s = elapsed_s;
            self.captured_start = true;
        }
        if !self.captured_end && elapsed >= Duration::from_secs(steady_end_secs) {
            let (nvcsw, succ, elapsed_s) = sample();
            self.nvcsw_end = nvcsw;
            self.count_succ_end = succ;
            self.elapsed_end_s = elapsed_s;
            self.captured_end = true;
        }
    }
}

#[allow(unused_mut)]
fn compiled_features() -> Vec<String> {
    let mut f = vec![
        "s3".to_string(),
        "r1".to_string(),
        "r3".to_string(),
        "t1".to_string(),
    ];
    #[cfg(feature = "io_uring")]
    f.push("io_uring".to_string());
    #[cfg(feature = "openssl_tls")]
    f.push("openssl_tls".to_string());
    #[cfg(feature = "pure_rust_tls")]
    f.push("pure_rust_tls".to_string());
    f
}

fn parse_endpoint(ep: &str) -> Result<(SocketAddr, String, String, bool), String> {
    let (is_https, rest) = if let Some(r) = ep.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = ep.strip_prefix("http://") {
        (false, r)
    } else {
        (false, ep)
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let default_port = if is_https { 443 } else { 80 };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (
            h.to_string(),
            p.parse::<u16>()
                .map_err(|_| format!("invalid port in endpoint {ep}"))?,
        ),
        None => (authority.to_string(), default_port),
    };
    let addr = (host.as_str(), port)
        .to_socket_addrs()
        .map_err(|e| format!("failed to resolve {host}:{port}: {e}"))?
        .find(|a| a.is_ipv4())
        .or_else(|| (host.as_str(), port).to_socket_addrs().ok()?.next())
        .ok_or_else(|| format!("no socket address resolved for {host}:{port}"))?;
    let host_header = if (is_https && port == 443) || (!is_https && port == 80) {
        host.clone()
    } else {
        format!("{host}:{port}")
    };
    Ok((addr, host, host_header, is_https))
}

fn main() {
    let args = Args::parse();
    let build_info = EngineBuildInfo::current(compiled_features()).legacy_record();

    if args.version {
        println!(
            "{}",
            serde_json::to_string_pretty(&build_info).expect("json")
        );
        return;
    }

    if args.io_uring_probe {
        match probe_io_uring() {
            Ok(()) => {
                println!("{{\"io_uring_supported\":true}}");
                std::process::exit(0);
            }
            Err(reason) => {
                eprintln!("{{\"io_uring_supported\":false,\"reason\":{reason:?}}}");
                std::process::exit(1);
            }
        }
    }

    if let Err(err) = run(args, build_info) {
        eprintln!("ERROR: {err}");
        std::process::exit(1);
    }
}

fn run(args: Args, build_info: EngineBuildInfo) -> Result<(), String> {
    let access_key = args
        .access_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing S3 credentials: set S3_ACCESS_KEY or --access-key".to_string())?
        .to_string();
    let secret_key = args
        .secret_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing S3 credentials: set S3_SECRET_KEY or --secret-key".to_string())?
        .to_string();

    let (addr, sni, host_header, is_https) = parse_endpoint(&args.endpoint)?;
    if is_https && args.tls == TlsArm::None {
        return Err("https endpoint requires --tls t1|t2|t3".to_string());
    }
    if args.tls != TlsArm::None && !matches!(args.arm, BakeoffArm::R1 | BakeoffArm::R1Knownbad) {
        return Err("Part B TLS arms require frozen base I/O --arm r1".to_string());
    }

    let op_type = match args.op {
        CliOp::Write => OpType::Create,
        CliOp::Read => OpType::Read,
    };

    let step_dir = args.log_dir.join("log").join(&args.step_id);
    std::fs::create_dir_all(&step_dir).map_err(|e| format!("create step_dir: {e}"))?;
    std::fs::write(
        step_dir.join("engine.build.json"),
        serde_json::to_string_pretty(&build_info).expect("json"),
    )
    .map_err(|e| format!("write engine.build.json: {e}"))?;

    let messages_log = step_dir.join(format!("{}.messages.log", args.step_id));
    std::fs::write(&messages_log, "").map_err(|e| format!("init messages.log: {e}"))?;
    let ssl_enabled = args.tls != TlsArm::None;
    let config_yaml = format!(
        "storage:\n  driver:\n    type: s3\n    limit:\n      concurrency: {}\n  net:\n    ssl:\n      enabled: {}\n      pqcMode: {}\n",
        args.concurrency,
        if ssl_enabled { "true" } else { "false" },
        args.pqc_mode.as_str(),
    );
    std::fs::write(
        step_dir.join(format!("{}.config.yaml", args.step_id)),
        config_yaml,
    )
    .map_err(|e| format!("write config.yaml: {e}"))?;

    let tls_state = Arc::new(TlsClientState::new(
        args.tls,
        args.pqc_mode,
        sni,
        args.step_id.clone(),
        messages_log,
    )?);
    let ring = Arc::new(SeedRingBuffer::default_ring());
    let keys = Arc::new(match op_type {
        OpType::Create => KeySource::unique_write(&args.bucket, &args.prefix),
        OpType::Read => match &args.items_file {
            Some(path) => KeySource::from_items_file(&args.bucket, path)
                .map_err(|e| format!("load items_file: {e}"))?,
            None => KeySource::synthetic_hot_set(&args.bucket, 4096),
        },
        _ => KeySource::unique_write(&args.bucket, &args.prefix),
    });
    let throttle = PacedRateThrottle::new(args.rate).map(Arc::new);
    let creds = SigV4Credentials {
        access_key,
        secret_key,
        region: args.region.clone(),
        host_header,
    };

    let registry = StepMetricsRegistry::new(
        args.step_id.clone(),
        op_type,
        args.concurrency,
        args.io_threads.max(1),
        build_info,
    );
    let stop_flag = Arc::new(AtomicBool::new(false));

    // Control plane thread: runs 10 ms metrics-manager observation sweep (ADR 0007),
    // 1 s `metrics.csv` emitter, `getrusage` steady-window VCS snapshot, and 2 Hz HTTP API.
    let reg_ctrl = Arc::clone(&registry);
    let stop_ctrl = Arc::clone(&stop_flag);
    let step_dir_ctrl = step_dir.clone();
    let duration_secs = args.duration_secs;
    let steady_start_secs = args.steady_start_secs;
    let steady_end_secs = args.steady_end_secs;
    let api_bind = args.api_bind.clone();
    let api_port = args.api_port;

    let steady_capture = Arc::new(std::sync::Mutex::new(SteadyWindowCapture::default()));
    let steady_ctrl = Arc::clone(&steady_capture);
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);

    let ctrl_handle = std::thread::Builder::new()
        .name("spt-control-sweeper".into())
        .spawn(move || -> Result<(), String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("control runtime: {e}"))?;

            rt.block_on(async move {
                let api_shutdown = Arc::new(AtomicBool::new(false));
                if api_port > 0 {
                    let app = control_router(Arc::clone(&reg_ctrl));
                    match tokio::net::TcpListener::bind((api_bind.as_str(), api_port)).await {
                        Ok(listener) => {
                            let shut = Arc::clone(&api_shutdown);
                            tokio::spawn(async move {
                                let _ = axum::serve(listener, app)
                                    .with_graceful_shutdown(async move {
                                        while !shut.load(Ordering::Relaxed) {
                                            tokio::time::sleep(Duration::from_millis(25)).await;
                                        }
                                    })
                                    .await;
                            });
                        }
                        Err(e) => {
                            let msg = format!("failed to bind API {api_bind}:{api_port}: {e}");
                            let _ = ready_tx.send(Err(msg.clone()));
                            return Err(msg);
                        }
                    }
                }
                let _ = ready_tx.send(Ok(()));

                let mut csv = CsvMetricsWriter::create(&step_dir_ctrl)
                    .map_err(|e| format!("create metrics.csv: {e}"))?;
                let started = Instant::now();
                let mut tick = tokio::time::interval(Duration::from_millis(10));
                let mut tick_count: u64 = 0;

                loop {
                    tick.tick().await;
                    tick_count += 1;
                    let elapsed = started.elapsed();

                    // 10 ms observation sweep (ADR 0007 start rule)
                    let (succ, fail, _, in_flight, _) = reg_ctrl.raw_totals();
                    if let Ok(mut st) = reg_ctrl.steady.lock() {
                        st.observe(succ, fail, in_flight, || reg_ctrl.snapshot());
                    }

                    // 100 ms gauge sample
                    if tick_count.is_multiple_of(10) {
                        reg_ctrl.sample_in_flight_gauge();
                        reg_ctrl.update_live_json("RUNNING");
                    }

                    // Capture getrusage(RUSAGE_SELF).ru_nvcsw and cumulative count_succ
                    // together at exact harness steady-window edges so VCS/op numerator
                    // and denominator cover the identical interval (Audit A3).
                    if let Ok(mut c) = steady_ctrl.lock() {
                        c.observe_edges(elapsed, steady_start_secs, steady_end_secs, || {
                            let nvcsw_now = process_voluntary_ctxt_switches();
                            let (succ_now, _, _, _, _) = reg_ctrl.raw_totals();
                            let elapsed_now = started.elapsed().as_secs_f64();
                            (nvcsw_now, succ_now, elapsed_now)
                        });
                    }

                    // 1 s periodic metrics.csv emission
                    if tick_count.is_multiple_of(100) {
                        let snap = reg_ctrl.snapshot();
                        csv.write_periodic_row(&reg_ctrl, &snap)
                            .map_err(|e| format!("write metrics.csv row: {e}"))?;
                    }

                    if elapsed >= Duration::from_secs(duration_secs) {
                        // Event-driven Steady-State End Cut taken BEFORE admission closes (ADR 0007)
                        let end_snap = reg_ctrl.snapshot();
                        if let Ok(mut st) = reg_ctrl.steady.lock() {
                            st.close_window(end_snap);
                        }
                        // Only capture steady_end if steady_end_secs was actually reached;
                        // never falsely mark captured_end=true on truncated/misconfigured runs.
                        let final_elapsed = started.elapsed();
                        if let Ok(mut c) = steady_ctrl.lock() {
                            c.observe_edges(
                                final_elapsed,
                                steady_start_secs,
                                steady_end_secs,
                                || {
                                    let nvcsw_now = process_voluntary_ctxt_switches();
                                    let (succ_now, _, _, _, _) = reg_ctrl.raw_totals();
                                    let elapsed_now = started.elapsed().as_secs_f64();
                                    (nvcsw_now, succ_now, elapsed_now)
                                },
                            );
                        }
                        stop_ctrl.store(true, Ordering::Release);
                        break;
                    }
                }

                reg_ctrl.running.store(false, Ordering::Relaxed);
                reg_ctrl.update_live_json("COMPLETED");
                api_shutdown.store(true, Ordering::Relaxed);
                Ok(())
            })
        })
        .map_err(|e| format!("spawn control thread: {e}"))?;

    ready_rx
        .recv()
        .map_err(|_| "control thread exited before readiness".to_string())??;

    // Execute selected hot-path arm
    let custody = match args.arm {
        BakeoffArm::R1 | BakeoffArm::R1Knownbad => {
            let extra = if args.arm == BakeoffArm::R1Knownbad {
                args.knownbad_iters
            } else {
                0
            };
            run_r1(Arc::new(R1Config {
                addr,
                op_type,
                object_size: args.object_size,
                concurrency: args.concurrency,
                io_threads: args.io_threads,
                creds,
                ring,
                keys,
                throttle,
                tls: tls_state,
                knownbad_iters: extra,
                stop_flag: Arc::clone(&stop_flag),
                registry: Arc::clone(&registry),
            }))
            .map_err(|e| format!("run_r1 failed: {e}"))?
        }
        BakeoffArm::R2 => run_r2(Arc::new(R2Config {
            addr,
            op_type,
            object_size: args.object_size,
            concurrency: args.concurrency,
            io_threads: args.io_threads,
            creds,
            ring,
            keys,
            throttle,
            stop_flag: Arc::clone(&stop_flag),
            registry: Arc::clone(&registry),
        }))
        .map_err(|e| format!("run_r2 failed: {e}"))?,
        BakeoffArm::R3 => run_r3(Arc::new(R3Config {
            addr,
            op_type,
            object_size: args.object_size,
            concurrency: args.concurrency,
            worker_threads: args.io_threads,
            creds,
            ring,
            keys,
            throttle,
            stop_flag: Arc::clone(&stop_flag),
            registry: Arc::clone(&registry),
        }))
        .map_err(|e| format!("run_r3 failed: {e}"))?,
    };

    ctrl_handle
        .join()
        .map_err(|_| "control thread panicked".to_string())??;

    // Write terminal metrics CSVs and rusage/custody summary
    let final_snap = registry.snapshot();
    CsvMetricsWriter::write_terminal_files(&step_dir, &registry, &final_snap)
        .map_err(|e| format!("write terminal CSVs: {e}"))?;

    let cap = *steady_capture.lock().expect("steady capture lock");
    let summary = BakeoffRusageSummary {
        arm: format!("{:?}", args.arm).to_lowercase(),
        tls_arm: format!("{:?}", args.tls).to_lowercase(),
        pqc_mode: args.pqc_mode.as_str().to_string(),
        steady_start_secs: args.steady_start_secs,
        steady_end_secs: args.steady_end_secs,
        steady_captured_start: cap.captured_start,
        steady_captured_end: cap.captured_end,
        steady_elapsed_start_s: cap.elapsed_start_s,
        steady_elapsed_end_s: cap.elapsed_end_s,
        steady_elapsed_delta_s: (cap.elapsed_end_s - cap.elapsed_start_s).max(0.0),
        nvcsw_start: cap.nvcsw_start,
        nvcsw_end: cap.nvcsw_end,
        nvcsw_steady_delta: cap.nvcsw_end.saturating_sub(cap.nvcsw_start),
        count_succ_start: cap.count_succ_start,
        count_succ_end: cap.count_succ_end,
        count_succ_steady_delta: cap.count_succ_end.saturating_sub(cap.count_succ_start),
        selected: custody.selected,
        accepted: custody.accepted,
        failed: custody.failed,
        unattempted: custody.unattempted,
        unresolved: custody.unresolved,
        in_custody: custody.in_custody,
        terminally_reconciled: custody.is_terminally_reconciled(),
    };
    std::fs::write(
        step_dir.join("bakeoff.rusage.json"),
        serde_json::to_string_pretty(&summary).expect("json"),
    )
    .map_err(|e| format!("write bakeoff.rusage.json: {e}"))?;

    if !custody.is_terminally_reconciled() {
        return Err(format!("custody reconciliation failed: {custody:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steady_window_capture_records_both_edges_once_and_rejects_early_end() {
        let mut cap = SteadyWindowCapture::default();
        // Before start: nothing captured
        cap.observe_edges(Duration::from_secs(19), 20, 110, || (100, 1000, 19.0));
        assert!(!cap.captured_start);
        assert!(!cap.captured_end);

        // At start edge: captures start only
        cap.observe_edges(Duration::from_secs(20), 20, 110, || (200, 2000, 20.001));
        assert!(cap.captured_start);
        assert!(!cap.captured_end);
        assert_eq!(cap.nvcsw_start, 200);
        assert_eq!(cap.count_succ_start, 2000);

        // Mid-window: neither overwritten nor end falsely marked
        cap.observe_edges(Duration::from_secs(60), 20, 110, || (600, 6000, 60.0));
        assert_eq!(cap.nvcsw_start, 200);
        assert!(!cap.captured_end);

        // At end edge: captures end
        cap.observe_edges(Duration::from_secs(110), 20, 110, || (1100, 11000, 110.002));
        assert!(cap.captured_end);
        assert_eq!(cap.nvcsw_end.saturating_sub(cap.nvcsw_start), 900);
        assert_eq!(
            cap.count_succ_end.saturating_sub(cap.count_succ_start),
            9000
        );

        // Subsequent ticks do not overwrite end
        cap.observe_edges(Duration::from_secs(120), 20, 110, || (9999, 99999, 120.0));
        assert_eq!(cap.nvcsw_end, 1100);
        assert_eq!(cap.count_succ_end, 11000);
    }
}
