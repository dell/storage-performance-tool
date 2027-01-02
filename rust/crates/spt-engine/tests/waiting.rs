//! Sub-loads of a step, whose operations wait for those of another one.
use spt_engine::{Connection, Control, Failure, Limits, Report, Sample, Stop, Workload, run};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use tokio::sync::{Semaphore, watch};

/// Every permit admits one operation. Once it is closed, the lanes end.
struct Work {
    turns: Semaphore,
    ended: watch::Sender<bool>,
    waiting: AtomicUsize,
    issued: Mutex<Vec<Instant>>,
    active: AtomicUsize,
}

struct Client(Arc<Work>);

impl Connection for Client {
    const WAITS: bool = true;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        self.0.waiting.fetch_add(1, SeqCst);
        match self.0.turns.acquire().await {
            Ok(turn) => {
                turn.forget();
                Some(index)
            }
            Err(_) => None,
        }
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        self.0.issued.lock().unwrap().push(Instant::now());
        Ok(Sample {
            bytes: 1,
            latency_us: 1,
            first_byte_us: None,
        })
    }
}

struct Load(Arc<Work>);

impl Workload for Load {
    type Client = Client;
    fn connect(&self, _: usize, _: usize) -> Result<Client, String> {
        Ok(Client(self.0.clone()))
    }
    fn record(&self, _: usize, _: u64, _: Option<&Sample>) {}
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn tick(&self, active: u64, _: bool) -> Result<(), String> {
        self.0.active.fetch_max(active as usize, SeqCst);
        Ok(())
    }
    fn close_window(&self, _: Stop, active: u64) {
        assert_eq!(active, 0);
        self.0.ended.send_replace(true);
    }
}

fn work(turns: usize) -> Arc<Work> {
    Arc::new(Work {
        turns: Semaphore::new(turns),
        ended: watch::channel(false).0,
        waiting: AtomicUsize::new(0),
        issued: Mutex::default(),
        active: AtomicUsize::new(0),
    })
}

fn limits() -> Limits {
    Limits {
        concurrency: 4,
        shards: 2,
        count: None,
        duration: Some(Duration::from_secs(20)),
        rate: 0.,
        fail_limit: None,
        drain: Duration::from_secs(20),
        leaves: false,
    }
}

fn exercise(work: &Arc<Work>, limits: Limits, cancel: &AtomicBool) -> Report {
    let report = run(Arc::new(Load(work.clone())), limits, cancel).unwrap();
    assert!(report.error.is_none());
    assert!(report.totals.is_terminally_reconciled());
    // Who waits has not selected anything.
    assert_eq!(
        report.totals.selected as usize,
        work.issued.lock().unwrap().len()
    );
    report
}

/// Each operation has an attempt before the one that counts.
struct Retrying(Option<Instant>);

impl Connection for Retrying {
    const WAITS: bool = true;

    async fn admit(&mut self, index: u64) -> Option<u64> {
        Some(index)
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        self.0 = None;
        tokio::time::sleep(Duration::from_millis(60)).await;
        // Every second one has succeeded before.
        if index % 2 == 0 {
            self.0 = Some(Instant::now());
        }
        Ok(Sample {
            bytes: 1,
            latency_us: 1,
            first_byte_us: None,
        })
    }

    fn began(&self) -> Option<Instant> {
        self.0
    }
}

struct Times(Mutex<Vec<u64>>);

impl Workload for Times {
    type Client = Retrying;
    fn connect(&self, _: usize, _: usize) -> Result<Retrying, String> {
        Ok(Retrying(None))
    }
    fn record(&self, _: usize, duration: u64, _: Option<&Sample>) {
        self.0.lock().unwrap().push(duration);
    }
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn tick(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
    fn close_window(&self, _: Stop, _: u64) {}
}

#[test]
fn the_time_of_an_operation_can_begin_later() {
    let limits = Limits {
        count: Some(8),
        ..limits()
    };
    let times = Arc::new(Times(Mutex::default()));
    let report = run(times.clone(), limits, &AtomicBool::new(false)).unwrap();
    assert_eq!(report.totals.accepted, 8);
    let times = times.0.lock().unwrap();
    assert_eq!(
        times.iter().filter(|us| **us < 50_000).count(),
        4,
        "{times:?}"
    );
    assert_eq!(
        times.iter().filter(|us| **us >= 60_000).count(),
        4,
        "{times:?}"
    );
}

#[test]
fn the_end_of_the_turns_ends_every_lane() {
    let work = work(50);
    work.turns.close();
    let report = exercise(&work, limits(), &AtomicBool::new(false));
    assert_eq!(
        (report.stop, report.totals.selected),
        (Stop::Exhausted, 0),
        "closed before the first turn"
    );
}

#[test]
fn a_stop_ends_a_wait_at_once() {
    for deadline in [true, false] {
        let work = work(3);
        let cancel = AtomicBool::new(false);
        let limits = Limits {
            duration: Some(Duration::from_millis(if deadline { 100 } else { 20_000 })),
            ..limits()
        };
        let start = Instant::now();
        let report = std::thread::scope(|scope| {
            if !deadline {
                scope.spawn(|| {
                    while work.waiting.load(SeqCst) < 7 {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    cancel.store(true, SeqCst);
                });
            }
            exercise(&work, limits, &cancel)
        });
        let stop = if deadline {
            Stop::Deadline
        } else {
            Stop::Cancelled
        };
        assert_eq!((report.stop, report.totals.accepted), (stop, 3));
        assert!(start.elapsed() < Duration::from_secs(10));
        assert_eq!(work.active.load(SeqCst), 0, "a waiting lane is not active");
    }
}

#[test]
fn a_count_holds_however_many_lanes_wait() {
    let work = work(100);
    let limits = Limits {
        count: Some(5),
        ..limits()
    };
    let report = exercise(&work, limits, &AtomicBool::new(false));
    assert_eq!((report.stop, report.totals.accepted), (Stop::Exhausted, 5));
    assert_eq!(work.turns.available_permits(), 95);
}

#[test]
fn the_rate_counts_from_the_first_turn() {
    const LATE: Duration = Duration::from_millis(300);
    let work = work(0);
    let limits = Limits {
        count: Some(11),
        rate: 50.,
        ..limits()
    };
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(LATE);
            work.turns.add_permits(20);
        });
        exercise(&work, limits, &AtomicBool::new(false));
    });
    // Without the first turn as its origin, the rate would owe 15 operations
    // by then and let all of them start at once.
    let issued = work.issued.lock().unwrap();
    let (first, last) = (issued.iter().min().unwrap(), issued.iter().max().unwrap());
    assert!(*last - *first >= Duration::from_millis(190));
}

#[test]
fn loads_beside_each_other_take_further_processors() {
    // More threads are taken than any host has processors.
    for taken in [0, 1, 1023] {
        let work = work(9);
        let limits = Limits {
            count: Some(9),
            ..limits()
        };
        let load = Arc::new(Load(work));
        let report = run(
            load,
            limits,
            Control::from(&AtomicBool::new(false)).beside(taken),
        )
        .unwrap();
        assert_eq!(report.totals.accepted, 9);
    }
}

/// The first operation has failed and waits for another try. The second has
/// its answer shortly after the drain is over.
struct Late {
    closed: watch::Sender<bool>,
    recorded: Mutex<Vec<bool>>,
}

struct LateClient {
    closed: watch::Receiver<bool>,
    failed: bool,
}

impl Connection for LateClient {
    const WAITS: bool = true;

    async fn issue(&mut self, index: u64) -> Result<Sample, Failure> {
        if index == 0 {
            self.failed = true;
            std::future::pending::<()>().await;
        }
        self.closed.wait_for(|closed| *closed).await.unwrap();
        // The manager asks for the end in this time, and a few turns later
        // nothing is left that could have an answer.
        std::thread::sleep(Duration::from_millis(50));
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        Ok(Sample {
            bytes: 1,
            latency_us: 1,
            first_byte_us: None,
        })
    }

    fn has_failed(&mut self) -> bool {
        self.failed
    }
}

impl Workload for Late {
    type Client = LateClient;
    fn connect(&self, _: usize, _: usize) -> Result<LateClient, String> {
        Ok(LateClient {
            closed: self.closed.subscribe(),
            failed: false,
        })
    }
    fn record(&self, _: usize, _: u64, sample: Option<&Sample>) {
        self.recorded.lock().unwrap().push(sample.is_some());
    }
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn tick(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
    fn close_window(&self, _: Stop, active: u64) {
        assert_eq!(active, 2);
        self.closed.send_replace(true);
    }
}

#[test]
fn an_operation_ends_with_the_drain_or_not_at_all() {
    let work = Arc::new(Late {
        closed: watch::channel(false).0,
        recorded: Mutex::default(),
    });
    let limits = Limits {
        concurrency: 256,
        shards: 1,
        count: Some(2),
        duration: Some(Duration::from_millis(100)),
        drain: Duration::ZERO,
        leaves: false,
        ..limits()
    };
    let report = run(work.clone(), limits, &AtomicBool::new(false)).unwrap();
    let totals = report.totals;
    assert_eq!(report.stop, Stop::Deadline);
    assert_eq!(
        (totals.accepted, totals.failed, totals.unresolved),
        (0, 1, 1)
    );
    assert_eq!(*work.recorded.lock().unwrap(), [false]);
}

/// Every operation waits until the window closes, and then fails.
struct Woken(watch::Sender<bool>);

struct WokenClient(watch::Receiver<bool>);

impl Connection for WokenClient {
    const WAITS: bool = true;

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        self.0.wait_for(|closed| *closed).await.unwrap();
        Err(Failure::Storage)
    }

    fn has_failed(&mut self) -> bool {
        false
    }
}

impl Workload for Woken {
    type Client = WokenClient;
    fn connect(&self, _: usize, _: usize) -> Result<WokenClient, String> {
        Ok(WokenClient(self.0.subscribe()))
    }
    fn record(&self, _: usize, _: u64, _: Option<&Sample>) {}
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn tick(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
    fn close_window(&self, _: Stop, active: u64) {
        assert_eq!(active, 8);
        self.0.send_replace(true);
        // The lanes go on before the step says that it stops.
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn nothing_begins_once_the_window_closes() {
    let limits = Limits {
        concurrency: 8,
        shards: 2,
        duration: Some(Duration::from_millis(100)),
        ..limits()
    };
    let work = Arc::new(Woken(watch::channel(false).0));
    let report = run(work, limits, &AtomicBool::new(false)).unwrap();
    let totals = report.totals;
    assert_eq!(report.stop, Stop::Deadline);
    assert_eq!((totals.selected, totals.failed), (8, 8));
}
