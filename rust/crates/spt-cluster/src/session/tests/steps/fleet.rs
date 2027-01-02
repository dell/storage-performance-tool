use super::*;
use crate::fleet::{BUCKETS, Fleet, Member, Observer, Session};

struct Live(Controller, Exit);

impl Session for Live {
    fn control(&mut self) -> &mut Controller {
        &mut self.0
    }

    async fn close(self, _: Duration) -> Result<(), &'static str> {
        self.0.cancel().await?;
        match self.1.await.unwrap() {
            Ok(Stop::Cancelled) => Ok(()),
            _ => Err("unexpected exit"),
        }
    }
}

async fn pair() -> (Fleet<Live>, Vec<DuplexStream>, [Arc<Counters>; 2]) {
    let mut members = Vec::new();
    let mut pipes = Vec::new();
    let counts = [Arc::new(Counters::default()), Arc::new(Counters::default())];
    for state in &counts {
        let (pipe, client, exit) = session(Duration::from_millis(800), state.clone()).await;
        pipes.push(pipe);
        members.push(Member::new(Live(client, exit)));
    }
    (Fleet::new(members), pipes, counts)
}

fn flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

async fn wait_both(counts: &[Arc<Counters>], counter: impl Fn(&Counters) -> &AtomicUsize) {
    timeout(LONG, async {
        while counts
            .iter()
            .any(|c| counter(c).load(Ordering::Acquire) == 0)
        {
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn preparation_failure_or_early_loss_never_admits_a_peer() {
    for lost in [false, true] {
        let (mut fleet, mut pipes, counts) = pair().await;
        let mut second = input(false);
        if lost {
            drop(pipes.pop());
        } else {
            second.kind = StepKind::Precondition;
        }
        assert!(
            timeout(LONG, fleet.run(vec![input(false), second], flag()))
                .await
                .unwrap()
                .is_err()
        );
        assert!(fleet.run(vec![input(false)], flag()).await.is_err());
        assert_eq!(fleet.close().await.is_err(), lost);
        for state in counts {
            assert_eq!(state.started.load(Ordering::Acquire), 0);
        }
    }
}

#[tokio::test]
async fn lost_session_stops_peer_and_preserves_only_its_evidence() {
    let (mut fleet, mut pipes, counts) = pair().await;
    for c in &counts {
        c.wait.store(true, Ordering::Release);
    }
    let (report, ()) = tokio::join!(
        timeout(LONG, fleet.run(vec![input(false), input(false)], flag())),
        async {
            wait_both(&counts, |c| &c.started).await;
            drop(pipes.pop());
        }
    );
    let mut report = report.unwrap().unwrap();
    assert!(report.pop().unwrap().is_err());
    let peer = report.pop().unwrap().unwrap();
    assert!(!peer.success);
    assert!(peer.files.contains_key(&Artifact::Items));
    assert!(fleet.close().await.is_err());
    wait_both(&counts, |c| &c.drained).await;
}

#[tokio::test]
async fn idle_leases_prefix_steps_and_halt_preserve_sequence() {
    let (mut fleet, _pipes, counts) = pair().await;
    sleep(Duration::from_millis(1100)).await;
    let first = fleet.run(vec![input(false)], flag()).await.unwrap();
    assert!(first[0].as_ref().unwrap().success);
    for c in &counts {
        c.wait.store(true, Ordering::Release);
    }
    let cancel = flag();
    let (result, ()) = tokio::join!(
        timeout(
            LONG,
            fleet.run(vec![input(true), input(false)], cancel.clone())
        ),
        async {
            wait_both(&counts, |c| &c.started).await;
            timeout(LONG, async {
                while counts[0].started.load(Ordering::Acquire) < 2 {
                    sleep(Duration::from_millis(2)).await;
                }
            })
            .await
            .unwrap();
            cancel.store(true, Ordering::Release);
        }
    );
    assert!(
        result
            .unwrap()
            .unwrap()
            .into_iter()
            .all(|e| !e.unwrap().success)
    );
    for c in &counts {
        c.wait.store(false, Ordering::Release);
    }
    let result = fleet
        .run(vec![input(false), input(false)], flag())
        .await
        .unwrap();
    assert!(result.into_iter().all(|e| e.unwrap().success));
    fleet.close().await.unwrap();
    assert_eq!(counts[0].drained.load(Ordering::Acquire), 3);
    assert_eq!(counts[1].drained.load(Ordering::Acquire), 2);
}

#[tokio::test]
async fn overlapping_random_create_is_refused_before_transfer() {
    let (mut fleet, _pipes, counts) = pair().await;
    let mut inputs = vec![input(false), input(false)];
    for step in &mut inputs {
        step.loads[0]
            .config
            .merge(&json!({"load-op-type":"create", "item-naming-type":"random"}))
            .unwrap();
    }
    assert_eq!(
        fleet.run(inputs, flag()).await.err(),
        Some("distributed CREATE requires distinct random naming seeds")
    );
    fleet.close().await.unwrap();
    for c in counts {
        assert_eq!(c.preparing.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn participant_lost_while_another_prepares_invalidates_its_vote() {
    let first = Arc::new(Counters::default());
    let second = Arc::new(Counters::default());
    let (pipe, client, exit) = session(LONG, first.clone()).await;
    let fast = Member::new(Live(client, exit));
    let (_keep, key, worker, contact) = bind(LONG).await;
    let probe = second.clone();
    let (release, wait) = std::sync::mpsc::channel();
    let wait = std::sync::Mutex::new(wait);
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps.run(0, move |_, _| {
            probe.preparing.fetch_add(1, Ordering::SeqCst);
            wait.lock().unwrap().recv_timeout(LONG).unwrap();
            Some(Work(probe.clone()))
        })
    }));
    let control = Controller::open(&contact, key, &build()).await.unwrap();
    let mut fleet = Fleet::new(vec![fast, Member::new(Live(control, exit))]);
    let counts = [first, second];
    let (result, ()) = tokio::join!(
        timeout(LONG, fleet.run(vec![input(false), input(false)], flag())),
        async {
            wait_both(&counts, |c| &c.preparing).await;
            sleep(Duration::from_millis(150)).await;
            drop(pipe);
            sleep(Duration::from_millis(100)).await;
            release.send(()).unwrap();
        }
    );
    assert!(result.unwrap().is_err());
    for c in counts {
        assert_eq!(c.started.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn cancel_during_a_pending_transfer_keeps_the_sequence_for_shutdown() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let cancel = flag();
    let request = cancel.clone();
    let exited = flag();
    let stopped = exited.clone();
    let exit = tokio::spawn(async move {
        let result = worker
            .serve_with_steps(LONG, move |_, steps| async move {
                while !steps.has_request() {
                    sleep(Duration::from_millis(2)).await;
                }
                // Hold Begin until after the coordinator observes cancellation.
                request.store(true, Ordering::Release);
                sleep(Duration::from_millis(150)).await;
                steps
                    .run(0, |_, _| -> Option<Work> {
                        panic!("preparation continued after cancellation")
                    })
                    .await;
            })
            .await;
        stopped.store(matches!(result, Ok(Stop::Cancelled)), Ordering::Release);
        result
    });
    let client = Controller::open(&contact, key, &build()).await.unwrap();
    let mut fleet = Fleet::new(vec![Member::new(Live(client, exit))]);
    let outcome = timeout(LONG, fleet.run(vec![input(false)], cancel))
        .await
        .unwrap();
    assert_eq!(outcome.err(), Some("worker preparation cancelled"));
    assert!(exited.load(Ordering::Acquire));
    fleet.close().await.unwrap();
}

#[tokio::test]
async fn a_lost_idle_member_prevents_a_prefix_step() {
    let (mut fleet, mut pipes, counts) = pair().await;
    drop(pipes.pop());
    sleep(Duration::from_millis(400)).await;
    assert!(fleet.run(vec![input(false)], flag()).await.is_err());
    assert_eq!(counts[0].started.load(Ordering::Acquire), 0);
}

#[test]
fn operation_wait_extends_controller_drain_with_room_for_cleanup() {
    for (seconds, expected) in [(0, 35), (30, 40), (60, 70), (86400, 86410)] {
        let mut step = input(false);
        step.loads[0]
            .config
            .merge(&json!({"load-op-wait-limit":seconds}))
            .unwrap();
        assert_eq!(
            crate::fleet::stop_budget(&step),
            Duration::from_secs(expected)
        );
    }
}

#[tokio::test]
async fn aggregate_clock_starts_after_worker_preparation() {
    use std::time::SystemTime;
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (done, prepared) = std::sync::mpsc::channel();
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps.run(0, move |_, _| {
            done.send(SystemTime::now()).unwrap();
            Some(Work(Arc::new(Counters::default())))
        })
    }));
    let client = Controller::open(&contact, key, &build()).await.unwrap();
    let mut fleet = Fleet::new(vec![Member::new(Live(client, exit))]);
    let execution = timeout(LONG, fleet.observed(vec![input(false)], flag()).0)
        .await
        .unwrap()
        .unwrap();
    assert!(execution.receipts[0].is_ok());
    assert!(execution.started >= prepared.try_recv().unwrap());
    fleet.close().await.unwrap();
}

#[tokio::test]
async fn expired_before_transfer_distributes_nothing_and_closes_cleanly() {
    let (mut fleet, _pipes, counters) = pair().await;
    let end = std::time::Instant::now();
    let result = fleet
        .observed_until(vec![input(true)], flag(), Some(end))
        .0
        .await;
    assert_eq!(result.err(), Some("worker preparation timed out"));
    fleet.close().await.unwrap();
    for state in counters {
        assert_eq!(state.preparing.load(Ordering::Acquire), 0);
        assert_eq!(state.started.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn late_preparation_cannot_open_the_barrier() {
    let early = Arc::new(Counters::default());
    let (_keep, key, worker, contact) = bind(LONG).await;
    let late = Arc::new(Counters::default());
    let probe = late.clone();
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps.run(0, move |_, stop| {
            probe.preparing.fetch_add(1, Ordering::SeqCst);
            while !stop.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(2));
            }
            Some(Work(probe.clone()))
        })
    }));
    let control = Controller::open(&contact, key, &build()).await.unwrap();
    let (_other, fast, done) = session(LONG, early.clone()).await;
    let mut fleet = Fleet::new(vec![
        Member::new(Live(fast, done)),
        Member::new(Live(control, exit)),
    ]);
    let end = std::time::Instant::now() + Duration::from_millis(500);
    let result = timeout(
        LONG,
        fleet
            .observed_until(vec![input(false), input(false)], flag(), Some(end))
            .0,
    )
    .await
    .unwrap();
    assert_eq!(result.err(), Some("worker preparation timed out"));
    fleet.close().await.unwrap();
    for state in [&early, &late] {
        assert_eq!(state.preparing.load(Ordering::Acquire), 1);
        assert_eq!(state.started.load(Ordering::Acquire), 0);
    }
}

/// Looks for its objects, and then works until somebody ends the step.
struct Searcher {
    missing: u64,
    searched: bool,
    counts: Arc<Counters>,
    progress: Progress,
}

impl Prepared for Searcher {
    fn setup(self, _: bool, _: &AtomicBool, _: &mut Vec<u8>) -> Option<Self> {
        (!self.searched).then_some(self)
    }

    fn validate(mut self, _: &AtomicBool) -> Option<Self> {
        self.counts.preparing.fetch_add(1, Ordering::SeqCst);
        self.searched = true;
        Some(self)
    }

    fn missing(&self) -> u64 {
        assert!(self.searched);
        self.missing
    }

    fn progress(&self) -> Option<Progress> {
        Some(self.progress.clone())
    }

    fn execute(self, stop: &AtomicBool) -> Finished {
        self.counts.started.fetch_add(1, Ordering::SeqCst);
        let progress = self.progress.clone();
        self.progress
            .explain(move || vec![u8::from(progress.is_enough()); 3]);
        while !stop.load(Ordering::Acquire) && !self.progress.is_enough() {
            std::thread::sleep(Duration::from_millis(1));
        }
        Finished::new(!stop.load(Ordering::Acquire))
    }

    fn withhold(self, _: &AtomicBool) -> Finished {
        self.counts.drained.fetch_add(1, Ordering::SeqCst);
        let mut result = Finished::new(false);
        let file = tempfile::tempfile().unwrap();
        result.attach(Artifact::DeleteMarks, file).unwrap();
        result
    }
}

/// Changes something on its target, and then takes its time.
struct Changer {
    found: Arc<Counters>,
    fails: bool,
}

impl Prepared for Changer {
    fn setup(self, _: bool, _: &AtomicBool, report: &mut Vec<u8>) -> Option<Self> {
        self.found.preparing.fetch_add(1, Ordering::SeqCst);
        report.push(0);
        Some(self)
    }

    fn adjust(self, stop: &AtomicBool, report: &mut Vec<u8>) -> Option<Self> {
        // After the setup of all participants.
        report.push(self.found.preparing.load(Ordering::SeqCst) as u8);
        self.found.started.fetch_add(1, Ordering::SeqCst);
        let both = || self.found.started.load(Ordering::SeqCst) == 2;
        while !(self.fails && both() || stop.load(Ordering::Acquire)) {
            std::thread::sleep(Duration::from_millis(1));
        }
        report.push(9);
        None
    }

    fn execute(self, _: &AtomicBool) -> Finished {
        unreachable!()
    }
}

#[tokio::test]
async fn every_change_on_a_target_is_known_even_if_the_step_ends() {
    for (fails, cancels) in [(true, false), (false, true), (false, false)] {
        let counts = Arc::new(Counters::default());
        let (mut members, mut pipes) = (Vec::new(), Vec::new());
        for first in [true, false] {
            let (pipe, key, worker, contact) = bind(LONG).await;
            let counts = counts.clone();
            let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
                steps.run(0, move |_, _| {
                    Some(Changer {
                        found: counts.clone(),
                        fails: fails && first,
                    })
                })
            }));
            let client = Controller::open(&contact, key, &build()).await.unwrap();
            pipes.push(pipe);
            members.push(Member::new(Live(client, exit)));
        }
        let mut fleet = Fleet::new(members);
        let observer = Observer::new(2);
        let cancel = flag();
        if cancels {
            let (counts, cancel) = (counts.clone(), cancel.clone());
            tokio::spawn(async move {
                while counts.started.load(Ordering::SeqCst) < 2 {
                    sleep(Duration::from_millis(1)).await;
                }
                cancel.store(true, Ordering::Release);
            });
        }
        let inputs = (0..2).map(|_| {
            let mut step = input(false);
            let settings = json!({"storage-driver-type":"s3", "storage-object-versioning":true});
            step.loads[0].config.merge(&settings).unwrap();
            step
        });
        let end = std::time::Instant::now() + Duration::from_millis(700);
        let end = (!fails && !cancels).then_some(end);
        let (run, _updates) =
            fleet.observed_at(inputs.collect(), cancel, end, Some(observer.clone()));
        let result = timeout(LONG, run).await.unwrap();
        assert_eq!(
            result.err(),
            Some(match (fails, cancels) {
                (true, _) => BUCKETS,
                (_, true) => "worker preparation cancelled",
                _ => "worker preparation timed out",
            })
        );
        let reports: Vec<_> = observer.adjusted().collect();
        assert_eq!(reports, [Some(&[2, 9][..]); 2], "{fails} {cancels}");
        fleet.close().await.unwrap();
    }
}

async fn searchers(missing: [u64; 2]) -> (Fleet<Live>, Vec<DuplexStream>, Arc<Counters>) {
    let counts = Arc::new(Counters::default());
    let (mut members, mut pipes) = (Vec::new(), Vec::new());
    for missing in missing {
        let (pipe, key, worker, contact) = bind(LONG).await;
        let counts = counts.clone();
        let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
            steps.run(0, move |_, _| {
                Some(Searcher {
                    missing,
                    searched: false,
                    counts: counts.clone(),
                    progress: Progress::default(),
                })
            })
        }));
        let client = Controller::open(&contact, key, &build()).await.unwrap();
        pipes.push(pipe);
        members.push(Member::new(Live(client, exit)));
    }
    (Fleet::new(members), pipes, counts)
}

fn deletes(look: bool) -> StepInput {
    let mut step = input(false);
    let settings = json!({"load-op-delete-standalone":true, "load-op-delete-preValidation":look});
    step.loads[0].config.merge(&settings).unwrap();
    step
}

#[tokio::test]
async fn nobody_works_if_one_participant_misses_something() {
    let of = |counter: &AtomicUsize| counter.load(Ordering::Acquire);
    for (missing, look) in [
        ([0, 2], true),
        ([1, 0], true),
        ([0, 0], true),
        ([0, 2], false),
    ] {
        let (mut fleet, _pipes, counts) = searchers(missing).await;
        let heard = Arc::new(std::sync::Mutex::new(vec![Vec::new(); 2]));
        let all = heard.clone();
        let observer = crate::fleet::Observer::hearing(2, move |index, report| {
            all.lock().unwrap()[index].push(report.details.clone());
        });
        let inputs = vec![deletes(look), deletes(look)];
        let (run, _) = fleet.observed_at(inputs, flag(), None, Some(observer.clone()));
        let withheld = look && missing != [0, 0];
        let (result, ()) = tokio::join!(timeout(LONG, run), async {
            if !withheld {
                timeout(LONG, async {
                    while of(&counts.started) < 2 || observer.details().iter().any(Option::is_none)
                    {
                        sleep(Duration::from_millis(2)).await;
                    }
                })
                .await
                .unwrap();
                observer.end();
            }
        });
        let receipts = result.unwrap().unwrap().receipts;
        assert_eq!(observer.is_withheld(), withheld);
        assert!(observer.started().is_some());
        for receipt in receipts {
            let receipt = receipt.unwrap();
            assert_eq!(receipt.success, !withheld);
            assert_eq!(receipt.files.len(), usize::from(withheld));
        }
        let (idle, busy) = if withheld { (2, 0) } else { (0, 2) };
        assert_eq!((of(&counts.drained), of(&counts.started)), (idle, busy));
        assert_eq!(of(&counts.preparing), if look { 2 } else { 0 });
        if !withheld {
            // The last poll tells how it ended.
            let last = observer.details();
            for (last, heard) in last
                .into_iter()
                .map(Option::unwrap)
                .zip(&*heard.lock().unwrap())
            {
                // Every poll comes there, also if nobody asks for the last one.
                assert!(heard.len() > 1 && heard.last() == Some(&last.details));
                // All of them share the clock of this process.
                let now = std::time::Instant::now();
                let told = last.zero + crate::session::clock(now);
                let off = told.max(now) - told.min(now);
                assert!(last.details[..] == [1; 3] && off.as_secs() == 0);
            }
        }
        fleet.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_step_looks_for_its_objects_only_once_and_before_it_starts() {
    for early in [false, true] {
        let (_, _pipes, counts) = searchers([0, 0]).await;
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let seen = counts.clone();
        let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
            steps.run(0, move |_, _| {
                Some(Searcher {
                    missing: 1,
                    searched: false,
                    counts: seen.clone(),
                    progress: Progress::default(),
                })
            })
        }));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        client.prepare(1, input(false)).await.unwrap();
        until(&mut client, 1, Phase::Prepared).await;
        if early {
            assert!(client.enough(1, false).await.is_err());
        } else {
            client.validate(1).await.unwrap();
            until(&mut client, 1, Phase::Prepared).await;
            assert_eq!(client.ask(1).await.unwrap().missing, 1);
            assert!(client.setup(1, false).await.is_err());
        }
        assert!(timeout(LONG, exit).await.unwrap().unwrap().is_err());
        assert_eq!(counts.started.load(Ordering::Acquire), 0);
    }
}
