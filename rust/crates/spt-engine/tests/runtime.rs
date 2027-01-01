use spt_engine::{Connection, Failure, Limits, Sample, Stop, Workload, run};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Probe {
    seen: Arc<Mutex<Vec<u64>>>,
    stop: Mutex<Vec<Stop>>,
    stall: bool,
    slow: bool,
    fail: bool,
    reject: bool,
    byte_limit: Option<u64>,
    bytes: AtomicU64,
    /// What goes on for so long after the window, and the operations by then.
    measures: Option<Duration>,
    closed: Mutex<Option<(Instant, u64)>>,
}

struct Lane {
    seen: Arc<Mutex<Vec<u64>>>,
    stall: bool,
    slow: bool,
    fail: bool,
}

impl Connection for Lane {
    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        self.seen.lock().unwrap().push(index);
        if self.slow {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if self.stall {
            std::future::pending::<()>().await;
        }
        if self.fail {
            return Err(Failure::Storage);
        }
        Ok(Sample {
            bytes: 4096,
            latency_us: 1,
            first_byte_us: None,
        })
    }
}

impl Workload for Probe {
    type Client = Lane;
    fn connect(&self, _: usize, _: usize) -> Result<Lane, String> {
        if self.reject {
            return Err("startup failure".into());
        }
        Ok(Lane {
            seen: self.seen.clone(),
            stall: self.stall,
            slow: self.slow,
            fail: self.fail,
        })
    }
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        let limit = self.byte_limit?;
        let bytes = self.bytes.load(Relaxed);
        Some(spt_engine::ByteProgress {
            limit,
            bytes,
            completed: bytes / 4096,
        })
    }
    fn record(&self, _: usize, duration: u64, sample: Option<&Sample>) {
        if let Some(s) = sample {
            self.bytes.fetch_add(s.bytes, Relaxed);
        }
        assert!(duration >= 1);
    }
    fn tick(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
    fn close_window(&self, s: Stop, _: u64) {
        self.stop.lock().unwrap().push(s);
        *self.closed.lock().unwrap() = Some((Instant::now(), self.bytes.load(Relaxed)));
    }
    fn is_measuring(&self) -> bool {
        let closed = self.closed.lock().unwrap().unwrap().0;
        self.measures.is_some_and(|time| closed.elapsed() < time)
    }
}

fn limits() -> Limits {
    Limits {
        concurrency: 7,
        shards: 3,
        count: Some(1013),
        duration: Some(Duration::from_secs(5)),
        rate: 0.,
        fail_limit: None,
        drain: Duration::from_millis(250),
    }
}

#[test]
fn exact_count_and_exhaustion_on_uneven_shards() {
    for count in [1, 6, 7, 1013, 10001] {
        let probe = Arc::new(Probe::default());
        let report = run(
            probe.clone(),
            Limits {
                count: Some(count),
                ..limits()
            },
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(report.stop, Stop::Exhausted);
        assert!(report.totals.is_terminally_reconciled());
        assert_eq!(report.totals.accepted, count);
        let mut ids = probe.seen.lock().unwrap().clone();
        ids.sort_unstable();
        assert_eq!(ids, (0..count).collect::<Vec<_>>());
        assert_eq!(*probe.stop.lock().unwrap(), [Stop::Exhausted]);
    }
}

#[test]
fn the_load_goes_on_while_a_part_of_it_is_measured() {
    let unlimited = Limits {
        count: None,
        duration: Some(Duration::from_millis(50)),
        ..limits()
    };
    for (cancelled, slow) in [(false, false), (false, true), (true, false)] {
        let probe = Arc::new(Probe {
            slow,
            measures: Some(Duration::from_millis(400)),
            ..Probe::default()
        });
        let report = run(probe.clone(), unlimited, &AtomicBool::new(cancelled)).unwrap();
        let (closed, before) = probe.closed.lock().unwrap().unwrap();
        let after = probe.bytes.load(Relaxed) - before;
        assert!(report.totals.is_terminally_reconciled());
        if cancelled {
            assert_eq!(report.stop, Stop::Cancelled);
            assert!(closed.elapsed() < Duration::from_millis(350));
        } else {
            assert_eq!(report.stop, Stop::Deadline);
            assert!(closed.elapsed() >= Duration::from_millis(400));
            // Each lane takes 100 ms for one if it is slow.
            assert!(after >= 2 * 7 * 4096, "{after}");
        }
    }
}

#[test]
fn stuck_requests_are_unresolved_not_invented_failures() {
    let probe = Arc::new(Probe {
        stall: true,
        byte_limit: Some(4096),
        ..Probe::default()
    });
    let cancel = Arc::new(AtomicBool::new(false));
    let event = cancel.clone();
    let seen = probe.seen.clone();
    let handle = std::thread::spawn(move || {
        let bound = Instant::now() + Duration::from_secs(3);
        while seen.lock().unwrap().len() < 7 && Instant::now() < bound {
            std::thread::sleep(Duration::from_millis(1));
        }
        event.store(true, Relaxed);
    });
    let start = Instant::now();
    let report = run(probe, limits(), &cancel).unwrap();
    handle.join().unwrap();
    assert!(start.elapsed() < Duration::from_secs(4));
    assert_eq!(report.stop, Stop::Cancelled);
    assert_eq!(report.totals.unresolved, 7);
    assert_eq!(report.totals.failed, 0);
    assert!(report.totals.is_losslessly_accounted());
    assert!(!report.totals.is_terminally_reconciled());
}

#[test]
fn stops_are_bounded_and_do_not_poison_next_run() {
    let cancel = AtomicBool::new(true);
    for _ in 0..3 {
        let work = Arc::new(Probe::default());
        let report = run(work.clone(), limits(), &cancel).unwrap();
        assert_eq!(report.stop, Stop::Cancelled);
        assert_eq!(report.totals.selected, 0);
        let report = run(
            work,
            Limits {
                rate: 0.01,
                duration: Some(Duration::from_millis(130)),
                ..limits()
            },
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(report.stop, Stop::Deadline);
        assert_eq!(report.totals.accepted, 1);
        assert!(report.totals.is_terminally_reconciled());
    }
}

#[test]
fn rejects_startup_errors_and_stops_on_failure_limit() {
    let cancel = AtomicBool::new(false);
    let rejected = Arc::new(Probe {
        reject: true,
        ..Probe::default()
    });
    let report = run(rejected, limits(), &cancel).unwrap();
    assert_eq!(report.stop, Stop::Error);
    assert!(report.error.is_some());
    assert_eq!(report.totals.selected, 0);
    let fail = Arc::new(Probe {
        fail: true,
        ..Probe::default()
    });
    let report = run(
        fail,
        Limits {
            fail_limit: Some(4),
            ..limits()
        },
        &cancel,
    )
    .unwrap();
    assert_eq!(report.stop, Stop::FailureLimit);
    assert!(report.totals.is_terminally_reconciled());
    assert!((5..=11).contains(&report.totals.failed));
}

#[test]
fn failure_budget_allows_the_last_failure_and_stops_on_the_next() {
    // A single lane removes in-flight overshoot from the threshold check.
    for (count, limit, failed, stop) in [
        (4, Some(4), 4, Stop::Exhausted),
        (5, Some(4), 5, Stop::FailureLimit),
        (9, Some(4), 5, Stop::FailureLimit),
        (9, Some(u64::MAX), 9, Stop::Exhausted),
        (9, None, 9, Stop::Exhausted),
    ] {
        let probe = Arc::new(Probe {
            fail: true,
            ..Probe::default()
        });
        let report = run(
            probe,
            Limits {
                concurrency: 1,
                shards: 1,
                count: Some(count),
                fail_limit: limit,
                ..limits()
            },
            &AtomicBool::new(false),
        )
        .unwrap();
        assert_eq!(report.stop, stop, "limit {limit:?}, count {count}");
        assert_eq!(report.totals.selected, failed);
        assert_eq!(report.totals.accepted, 0);
        assert_eq!(report.totals.failed, failed);
        assert!(report.totals.is_terminally_reconciled());
    }
}

#[test]
fn count_limit_waits_for_healthy_requests_even_with_zero_stop_drain() {
    let probe = Arc::new(Probe {
        slow: true,
        ..Probe::default()
    });
    let report = run(
        probe,
        Limits {
            count: Some(3),
            drain: Duration::ZERO,
            ..limits()
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(report.stop, Stop::Exhausted);
    assert_eq!(report.totals.accepted, 3);
    assert!(report.totals.is_terminally_reconciled());
}

#[test]
fn preflight_and_runtime_share_limit_checks() {
    let defaults = limits();
    for mut invalid in [
        Limits {
            count: Some(0),
            ..defaults
        },
        Limits {
            rate: f64::NAN,
            ..defaults
        },
        Limits {
            shards: 257,
            ..defaults
        },
        Limits {
            concurrency: 0,
            ..defaults
        },
        Limits {
            drain: Duration::from_secs(86401),
            ..defaults
        },
    ] {
        assert_eq!(
            invalid.validate().unwrap_err(),
            run(Arc::new(Probe::default()), invalid, &AtomicBool::new(false)).unwrap_err()
        );
    }
    let mut one = Limits {
        concurrency: 1,
        ..defaults
    };
    one.validate().unwrap();
    assert_eq!(one.shards, 1);
}

#[test]
fn threshold_closes_admission_and_reconciles_in_flight_work() {
    let probe = Arc::new(Probe {
        byte_limit: Some(4096),
        slow: true,
        ..Probe::default()
    });
    let report = run(
        probe.clone(),
        Limits {
            count: None,
            ..limits()
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(report.stop, Stop::ByteLimit);
    assert_eq!(*probe.stop.lock().unwrap(), [Stop::ByteLimit]);
    assert!(report.totals.is_terminally_reconciled());
    assert!(report.totals.accepted >= 1);
    assert_eq!(report.totals.accepted * 4096, probe.bytes.load(Relaxed));
    assert_eq!(
        report.totals.accepted,
        probe.seen.lock().unwrap().len() as u64
    );
}
