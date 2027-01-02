use spt_engine::{Connection, Failure, Limits, Sample, Stop, Workload, run};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

#[derive(Default)]
struct Calls {
    closed: AtomicBool,
    polls: AtomicUsize,
    duration_us: AtomicUsize,
    queued: AtomicUsize,
    claimed: AtomicUsize,
    issued: AtomicUsize,
    settled: AtomicUsize,
}
#[derive(Clone, Copy)]
enum Mode {
    Waiting,
    Connecting,
    Writing,
    Refused,
    Healthy,
    Late,
    LateFailure,
    Cut,
}
struct Work(Mode, Arc<Calls>);
struct Client(Mode, Arc<Calls>);

impl Connection for Client {
    const DEFER_CLAIM: bool = true;
    fn try_acquire(&mut self) -> bool {
        !matches!(self.0, Mode::Waiting) || self.1.polls.fetch_add(1, SeqCst) >= 5
    }
    async fn prepare(&mut self, _: u64) -> Result<(), Failure> {
        self.1.queued.fetch_add(1, SeqCst);
        match self.0 {
            Mode::Connecting => std::future::pending().await,
            Mode::Late | Mode::LateFailure => {
                // Simulate preparation returning ready on the same poll,
                // after stop won the race with the dispatch claim.
                let until = std::time::Instant::now() + Duration::from_secs(3);
                while !self.1.closed.load(SeqCst) {
                    assert!(std::time::Instant::now() < until);
                    std::thread::sleep(Duration::from_millis(1));
                }
                if matches!(self.0, Mode::LateFailure) {
                    Err(Failure::Storage)
                } else {
                    Ok(())
                }
            }
            Mode::Refused => Err(Failure::Storage),
            _ => Ok(()),
        }
    }
    fn claimed(&mut self) {
        self.1.claimed.fetch_add(1, SeqCst);
    }
    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        self.1.issued.fetch_add(1, SeqCst);
        if matches!(self.0, Mode::Cut) {
            while !self.1.closed.load(SeqCst) {
                tokio::task::yield_now().await;
            }
        }
        if matches!(self.0, Mode::Writing) {
            std::future::pending::<()>().await;
        }
        Ok(Sample {
            bytes: 1,
            latency_us: 1,
            first_byte_us: None,
        })
    }
    fn settled(&mut self, _: Option<&Sample>) {
        self.1.settled.fetch_add(1, SeqCst);
    }
}

impl Workload for Work {
    type Client = Client;
    fn connect(&self, _: usize, _: usize) -> Result<Client, String> {
        Ok(Client(self.0, self.1.clone()))
    }
    fn record(&self, _: usize, us: u64, _: Option<&Sample>) {
        self.1.duration_us.fetch_add(us as usize, SeqCst);
    }
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<spt_engine::ByteProgress> {
        None
    }
    fn close_window(&self, _: Stop, active: u64) {
        self.1.closed.store(true, SeqCst);
        if matches!(self.0, Mode::Cut) {
            assert!(active > 0);
            std::thread::sleep(Duration::from_millis(10));
        }
        if matches!(self.0, Mode::Connecting | Mode::Late | Mode::LateFailure) {
            assert_eq!(active, 0);
        }
    }
    fn tick(&self, _: u64, _: bool) -> Result<(), String> {
        Ok(())
    }
}

fn exercise(mode: Mode) -> (spt_engine::Report, Arc<Calls>) {
    let calls = Arc::new(Calls::default());
    let work = Arc::new(Work(mode, calls.clone()));
    let cancel = AtomicBool::new(false);
    let limits = Limits {
        concurrency: 3,
        shards: 2,
        count: Some(31),
        duration: Some(Duration::from_secs(3)),
        rate: 0.,
        fail_limit: None,
        drain: Duration::from_millis(250),
        leaves: false,
    };
    let report = std::thread::scope(|scope| {
        if matches!(
            mode,
            Mode::Connecting | Mode::Late | Mode::LateFailure | Mode::Writing | Mode::Cut
        ) {
            scope.spawn(|| {
                let until = std::time::Instant::now() + Duration::from_secs(2);
                let started = if matches!(mode, Mode::Writing | Mode::Cut) {
                    &calls.issued
                } else {
                    &calls.queued
                };
                while started.load(SeqCst) == 0 {
                    assert!(std::time::Instant::now() < until);
                    std::thread::sleep(Duration::from_millis(1));
                }
                cancel.store(true, SeqCst);
            });
        }
        run(work, limits, &cancel).unwrap()
    });
    assert!(report.error.is_none());
    assert!(report.totals.is_losslessly_accounted());
    (report, calls)
}

#[test]
fn waiting_and_late_preparation_cannot_write_after_stop() {
    for mode in [Mode::Connecting, Mode::Late, Mode::LateFailure] {
        let (r, c) = exercise(mode);
        assert_eq!(r.stop, Stop::Cancelled);
        assert!(r.totals.selected > 0);
        assert_eq!(r.totals.selected, r.totals.unattempted);
        assert_eq!(c.claimed.load(SeqCst), 0);
        assert_eq!(c.issued.load(SeqCst), 0);
    }
}
#[test]
fn stalled_claims_remain_unresolved() {
    let (r, c) = exercise(Mode::Writing);
    assert_eq!(r.stop, Stop::Cancelled);
    assert!(r.totals.unresolved > 0);
    assert_eq!(r.totals.unresolved, c.issued.load(SeqCst) as u64);
    assert_eq!(c.settled.load(SeqCst), 0);
}
#[test]
fn setup_failure_is_claimed_but_never_written() {
    for mode in [Mode::Refused, Mode::Healthy] {
        let (r, c) = exercise(mode);
        assert_eq!(r.stop, Stop::Exhausted);
        assert_eq!(c.claimed.load(SeqCst), 31);
        assert_eq!(c.settled.load(SeqCst), 31);
        assert_eq!(r.totals.accepted, c.issued.load(SeqCst) as u64);
        assert_eq!(
            r.totals.failed,
            if matches!(mode, Mode::Refused) { 31 } else { 0 }
        );
    }
}

#[test]
fn finishing_during_the_end_cut_does_not_generate_phantom_work() {
    let (r, c) = exercise(Mode::Cut);
    assert_eq!(r.stop, Stop::Cancelled);
    assert_eq!(r.totals.selected, c.queued.load(SeqCst) as u64);
    assert_eq!(r.totals.accepted, c.issued.load(SeqCst) as u64);
    assert!(r.totals.accepted > 0);
}

#[test]
fn wait_for_a_route_precedes_item_selection_and_the_duration_clock() {
    let calls = Arc::new(Calls::default());
    let start = std::time::Instant::now();
    let report = run(
        Arc::new(Work(Mode::Waiting, calls.clone())),
        Limits {
            concurrency: 1,
            shards: 1,
            count: Some(1),
            duration: Some(Duration::from_secs(3)),
            rate: 0.,
            fail_limit: None,
            drain: Duration::from_secs(1),
            leaves: false,
        },
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(report.totals.selected, 1);
    assert_eq!(calls.queued.load(SeqCst), 1);
    assert_eq!(calls.issued.load(SeqCst), 1);
    assert!(start.elapsed().as_micros() >= calls.duration_us.load(SeqCst) as u128 + 40_000);
}
