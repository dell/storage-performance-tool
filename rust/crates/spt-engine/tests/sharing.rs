//! Operations of several requests, which all lanes of a step share.
use spt_engine::{
    ByteProgress, Connection, Desk, Failure, Limits, Report, Sample, Stop, Workload, run,
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Barrier, time::sleep};

const LANES: usize = 4;

/// What the lanes do with each operation, for which they all meet.
#[derive(Clone, Copy, PartialEq)]
enum Plan {
    Succeed,
    Fail,
    /// The step stops between two requests.
    Interrupt,
    /// The custody of an operation is lost.
    Lose,
    Break,
}

struct Work {
    plan: Plan,
    lanes: AtomicUsize,
    meeting: Barrier,
    begun: Mutex<Vec<Instant>>,
    ended: AtomicUsize,
    late: AtomicUsize,
    most_active: AtomicU64,
    sent: AtomicBool,
}

struct Client(Arc<Work>, usize);

impl Connection for Client {
    const SHARES: bool = true;

    async fn work(&mut self, desk: Desk<'_>) {
        let Self(work, lane) = self;
        loop {
            // The first lane starts an operation, and the others have a
            // request of it each. All of them see the same end.
            let mut goes_on = true;
            if *lane == 0 {
                let index = desk.next().filter(|_| !desk.is_closing());
                if let Some(due) = index.and_then(|index| desk.due(index, false)) {
                    sleep(due.saturating_duration_since(Instant::now())).await;
                }
                goes_on = index.is_some() && desk.begin();
                work.sent.store(goes_on, SeqCst);
                if goes_on {
                    work.begun.lock().unwrap().push(Instant::now());
                    desk.leave();
                }
            }
            work.meeting.wait().await;
            if !work.sent.load(SeqCst) || !goes_on {
                return;
            }
            if desk.enter() {
                work.meeting.wait().await;
                desk.leave();
            } else {
                work.late.fetch_add(1, SeqCst);
                work.meeting.wait().await;
            }
            work.meeting.wait().await;
            if *lane != 0 {
                continue;
            }
            desk.exhaust();
            match work.plan {
                Plan::Succeed => desk.end(true),
                Plan::Fail => desk.end(false),
                Plan::Lose => {}
                Plan::Interrupt => {
                    desk.closing().await;
                    assert!(desk.is_closing() && !desk.enter() && !desk.begin());
                    // It can still tidy up.
                    desk.enter_late();
                    desk.leave();
                    desk.cut();
                }
                Plan::Break => {
                    desk.end(false);
                    desk.fail("broken".into());
                }
            }
            work.ended.fetch_add(1, SeqCst);
        }
    }

    fn has_failed(&mut self) -> bool {
        false
    }

    async fn issue(&mut self, _: u64) -> Result<Sample, Failure> {
        unreachable!("the lanes share their work")
    }
}

struct Load(Arc<Work>);

impl Workload for Load {
    type Client = Client;
    fn connect(&self, _: usize, _: usize) -> Result<Client, String> {
        let lane = self.0.lanes.fetch_add(1, SeqCst);
        Ok(Client(self.0.clone(), lane))
    }
    fn record(&self, _: usize, _: u64, _: Option<&Sample>) {
        unreachable!("the lanes record it")
    }
    fn gives_up(&self) -> bool {
        false
    }
    fn byte_progress(&self) -> Option<ByteProgress> {
        None
    }
    fn tick(&self, active: u64, _: bool) -> Result<(), String> {
        self.0.most_active.fetch_max(active, SeqCst);
        Ok(())
    }
    fn close_window(&self, _: Stop, active: u64) {
        assert!(active <= LANES as u64);
    }
}

fn limits(count: u64) -> Limits {
    Limits {
        concurrency: LANES,
        shards: 2,
        count: Some(count),
        duration: Some(Duration::from_secs(20)),
        rate: 0.,
        fail_limit: None,
        drain: Duration::from_secs(20),
        leaves: false,
    }
}

fn exercise(plan: Plan, limits: Limits) -> (Arc<Work>, Report) {
    let work = Arc::new(Work {
        plan,
        lanes: AtomicUsize::new(0),
        meeting: Barrier::new(LANES),
        begun: Mutex::default(),
        ended: AtomicUsize::new(0),
        late: AtomicUsize::new(0),
        most_active: AtomicU64::new(0),
        sent: AtomicBool::new(false),
    });
    let report = run(
        Arc::new(Load(work.clone())),
        limits,
        &AtomicBool::new(false),
    )
    .unwrap();
    let begun = work.begun.lock().unwrap().len();
    assert_eq!(report.totals.selected, begun as u64);
    assert!(work.most_active.load(SeqCst) <= LANES as u64);
    (work, report)
}

#[test]
fn every_shared_operation_counts_once() {
    let (work, report) = exercise(Plan::Succeed, limits(50));
    assert_eq!((report.totals.accepted, report.totals.failed), (50, 0));
    assert_eq!(report.stop, Stop::Exhausted);
    assert!(report.is_reconciled() && report.totals.is_terminally_reconciled());
    assert_eq!(work.late.load(SeqCst), 0);
}

#[test]
fn too_many_failures_of_shared_operations_end_the_step() {
    let limits = Limits {
        fail_limit: Some(6),
        ..limits(50)
    };
    let (_, report) = exercise(Plan::Fail, limits);
    assert_eq!((report.totals.accepted, report.totals.failed), (0, 7));
    assert_eq!(report.stop, Stop::FailureLimit);
    assert!(report.is_reconciled());
}

#[test]
fn a_stop_can_cut_an_operation_but_not_lose_one() {
    let limits = Limits {
        duration: Some(Duration::from_millis(200)),
        ..limits(1)
    };
    let (_, report) = exercise(Plan::Interrupt, limits);
    assert_eq!((report.totals.unresolved, report.cut), (1, 1));
    assert_eq!(report.stop, Stop::Deadline);
    assert!(report.is_reconciled() && !report.totals.is_terminally_reconciled());
    let (_, report) = exercise(Plan::Lose, limits);
    assert_eq!((report.totals.unresolved, report.cut), (1, 0));
    assert!(!report.is_reconciled());
}

#[test]
fn a_broken_lane_ends_the_step() {
    let (work, report) = exercise(Plan::Break, limits(50));
    assert_eq!(report.error.as_deref(), Some("broken"));
    assert_eq!(work.ended.load(SeqCst), 1);
}

#[test]
fn shared_operations_keep_to_the_rate() {
    let limits = Limits {
        rate: 20.,
        ..limits(5)
    };
    let (work, report) = exercise(Plan::Succeed, limits);
    assert_eq!(report.totals.accepted, 5);
    let begun = work.begun.lock().unwrap();
    assert!(begun[4] - begun[0] >= Duration::from_millis(150));
}
