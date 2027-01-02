use super::*;
use crate::inventory::CHUNK_BYTES;
use serde_json::json;
use spt_config::Config;
use spt_core::{OpType, StepKind};
use std::{
    io::Write,
    sync::atomic::{AtomicU64, AtomicUsize},
};
use wire::{Begin, Chunk, Empty, StepRequest, step_request::Action};

fn input(with_inventory: bool) -> StepInput {
    let mut base = Config::load().unwrap();
    base.merge(&json!({
        "load-step-id":"probe", "item-naming-seed":123,
        "storage-auth-secret":"sensitive".repeat(2000),
        "load-op-type":"read","load-op-recycle-mode":false,
    }))
    .unwrap();
    let inventory = with_inventory.then(|| {
        let mut file = tempfile::tempfile().unwrap();
        for i in 0..2000 {
            writeln!(file, "/bucket/item{i},a,1,0/0").unwrap();
        }
        crate::LinearPlan::new(&base)
            .unwrap()
            .scatter(file, &AtomicBool::new(false))
            .unwrap()
            .remove(0)
    });
    StepInput {
        kind: StepKind::Ordinary,
        loads: vec![LoadInput {
            inventory,
            ..LoadInput::new(base.for_participant(&[]))
        }],
        taken: 0,
    }
}

#[derive(Default)]
struct Counters {
    preparing: AtomicUsize,
    started: AtomicUsize,
    drained: AtomicUsize,
    wait: AtomicBool,
}

struct Work(Arc<Counters>);

impl Prepared for Work {
    fn execute(self, stop: &AtomicBool) -> Finished {
        self.0.started.fetch_add(1, Ordering::SeqCst);
        while self.0.wait.load(Ordering::Acquire) && !stop.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        self.0.drained.fetch_add(1, Ordering::SeqCst);
        let mut result = Finished::new(!stop.load(Ordering::Acquire));
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&vec![12; CHUNK_BYTES * 2 + 1]).unwrap();
        result.attach(Artifact::Items, file).unwrap();
        result
            .attach(Artifact::Errors, tempfile::tempfile().unwrap())
            .unwrap();
        result
    }
}

async fn session(lease: Duration, state: Arc<Counters>) -> (DuplexStream, Controller, Exit) {
    let (pipe, key, worker, contact) = bind(lease).await;
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps.run(100_000, move |input, _| {
            state.preparing.fetch_add(1, Ordering::SeqCst);
            let [load] = <[_; 1]>::try_from(input.loads).ok()?;
            if let Some(inventory) = load.inventory {
                let plan = inventory
                    .prepare(&load.config, spt_core::OpType::Read)
                    .ok()?;
                assert_eq!(plan.open().ok()?.len(), Some(2000));
            }
            if input.kind == StepKind::Precondition {
                return None;
            }
            Some(Work(state.clone()))
        })
    }));
    let client = Controller::open(&contact, key, &build()).await.unwrap();
    (pipe, client, exit)
}

#[tokio::test]
async fn unavailable_inspection_still_allows_confirmed_shutdown() {
    for large in [false, true] {
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let exit = tokio::spawn(worker.serve_with_steps(LONG, |_, steps| {
            steps
                .with_inspector(|input| input.rdma.then(|| vec![0; NIC_REPORT_LIMIT + 1]))
                .run(0, |_, _| -> Option<Work> {
                    panic!("unexpected preparation")
                })
        }));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        let request = InspectNics {
            rdma: large,
            ..Default::default()
        };
        assert_eq!(
            client.inspect_nics(request).await.unwrap(),
            NIC_REPORT_UNAVAILABLE
        );
        client.cancel().await.unwrap();
        assert_eq!(exit.await.unwrap().unwrap(), Stop::Cancelled);
    }
}

#[tokio::test]
async fn inspection_is_bounded_and_excludes_workload_admission() {
    for repeat in [true, false] {
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let exit = tokio::spawn(worker.serve_with_steps(LONG, |_, steps| {
            steps
                .with_inspector(|input| Some(input.interfaces.first()?.as_bytes().to_vec()))
                .run(0, |_, _| -> Option<Work> {
                    panic!("unexpected preparation")
                })
        }));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        let mut request = InspectNics {
            interfaces: vec!["lo".into()],
            ..Default::default()
        };
        request.endpoints.push("x".repeat(MESSAGE_LIMIT));
        assert_eq!(
            client.inspect_nics(request.clone()).await.unwrap_err(),
            "worker NIC request too large"
        );
        request.endpoints.clear();
        assert_eq!(client.inspect_nics(request.clone()).await.unwrap(), b"lo");
        client.heartbeat().await.unwrap();
        if repeat {
            assert!(client.inspect_nics(request).await.is_err());
        } else {
            assert!(client.prepare(1, input(false)).await.is_err());
        }
        assert!(timeout(LONG, exit).await.unwrap().unwrap().is_err());
    }
}

async fn until(client: &mut Controller, step: u64, phase: Phase) {
    timeout(LONG, async {
        loop {
            let current = client.poll(step).await.unwrap();
            if current == phase {
                return;
            }
            assert!(
                matches!(current, Phase::Preparing | Phase::Running),
                "{current:?}"
            );
            sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn prepare_never_starts_and_each_released_step_runs_once() {
    let state = Arc::new(Counters::default());
    let (_pipe, mut client, exit) = session(LONG, state.clone()).await;
    for step in 1..=2 {
        client.prepare(step, input(step == 1)).await.unwrap();
        until(&mut client, step, Phase::Prepared).await;
        client.heartbeat().await.unwrap();
        assert_eq!(client.poll(step).await.unwrap(), Phase::Prepared);
        assert_eq!(state.started.load(Ordering::Acquire), step as usize - 1);
        client.start(step).await.unwrap();
        until(&mut client, step, Phase::Succeeded).await;
        assert_eq!(state.drained.load(Ordering::Acquire), step as usize);
        assert_eq!(client.poll(step).await.unwrap(), Phase::Succeeded);
        client.release(step).await.unwrap();
    }
    client.cancel().await.unwrap();
    assert_eq!(exit.await.unwrap(), Ok(Stop::Cancelled));
}

#[tokio::test]
async fn corruption_is_known_before_any_evidence_arrives() {
    static FOUND: AtomicU64 = AtomicU64::new(3);
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps
            .with_corrupt(|| FOUND.load(Ordering::Relaxed))
            .run(100_000, |_, _| Some(Work(Arc::default())))
    }));
    let mut client = Controller::open(&contact, key, &build()).await.unwrap();
    client.prepare(1, input(false)).await.unwrap();
    until(&mut client, 1, Phase::Prepared).await;
    // No other test in this process reports any.
    assert_eq!(corrupt(), 3);
    FOUND.store(5, Ordering::Relaxed);
    client.start(1).await.unwrap();
    until(&mut client, 1, Phase::Succeeded).await;
    client.release(1).await.unwrap();
    assert_eq!(corrupt(), 5);
    client.prepare(2, input(false)).await.unwrap();
    assert!(client.poll(2).await.is_ok());
    // No later reply takes anything back.
    FOUND.store(4, Ordering::Relaxed);
    assert_eq!(
        client.poll(2).await,
        Err("inconsistent worker corruption count")
    );
    assert_eq!(corrupt(), 5);
    drop(client);
    let _ = exit.await;
}

#[tokio::test]
async fn lost_pipe_or_lease_or_cancel_drains_only_admitted_work() {
    for reason in [Stop::PipeClosed, Stop::LeaseExpired, Stop::Cancelled] {
        let state = Arc::new(Counters::default());
        state.wait.store(true, Ordering::Release);
        let (pipe, mut client, exit) = session(Duration::from_secs(1), state.clone()).await;
        client.prepare(1, input(false)).await.unwrap();
        until(&mut client, 1, Phase::Prepared).await;
        client.start(1).await.unwrap();
        timeout(LONG, async {
            while state.started.load(Ordering::Acquire) == 0 {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(client.poll(1).await.unwrap(), Phase::Running);
        match reason {
            Stop::PipeClosed => drop(pipe),
            Stop::Cancelled => client.cancel().await.unwrap(),
            Stop::LeaseExpired => drop(client),
            _ => unreachable!(),
        }
        assert_eq!(timeout(LONG, exit).await.unwrap().unwrap(), Ok(reason));
        assert_eq!(state.drained.load(Ordering::Acquire), 1);
    }
}

#[tokio::test]
async fn rejected_and_unprepared_steps_cannot_start() {
    for case in 0..4 {
        let state = Arc::new(Counters::default());
        let (pipe, mut client, exit) = session(LONG, state.clone()).await;
        if case == 1 {
            let mut item = input(false);
            item.kind = StepKind::Precondition;
            client.prepare(1, item).await.unwrap();
            until(&mut client, 1, Phase::Failed).await;
        } else if case == 2 {
            client.prepare(1, input(false)).await.unwrap();
            until(&mut client, 1, Phase::Prepared).await;
        } else if case == 3 {
            client.prepare(1, input(false)).await.unwrap();
            // A Prepare reply alone is not a vote. Poll must observe Prepared.
        }
        assert!(client.start(if case == 2 { 2 } else { 1 }).await.is_err());
        assert_eq!(client.heartbeat().await, Err("worker session closed"));
        drop(pipe);
        let _ = timeout(LONG, exit).await.unwrap().unwrap();
        assert_eq!(state.started.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn admission_does_not_suspend_heartbeats_or_prevent_cancellation() {
    let (pipe, key, worker, contact) = bind(LONG).await;
    let state = Arc::new(Counters::default());
    let probe = state.clone();
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        steps.run(0, move |_, stop| {
            probe.preparing.fetch_add(1, Ordering::SeqCst);
            while !stop.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            probe.drained.fetch_add(1, Ordering::SeqCst);
            Some(Work(probe.clone()))
        })
    }));
    let mut client = Controller::open(&contact, key, &build()).await.unwrap();
    client.prepare(1, input(false)).await.unwrap();
    timeout(LONG, async {
        while state.preparing.load(Ordering::Acquire) == 0 {
            assert_eq!(client.poll(1).await.unwrap(), Phase::Preparing);
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    client.heartbeat().await.unwrap();
    client.cancel().await.unwrap();
    assert_eq!(
        timeout(LONG, exit).await.unwrap().unwrap(),
        Ok(Stop::Cancelled)
    );
    assert_eq!(state.drained.load(Ordering::Acquire), 1);
    assert_eq!(state.started.load(Ordering::Acquire), 0);
    drop(pipe);
}

#[tokio::test]
async fn step_authentication_and_sequence_cover_other_connections() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let exit =
        tokio::spawn(worker.serve_with_steps(LONG, |_, steps| steps.run(0, |_, _| None::<Work>)));
    let mut raw = client::connect(&contact).await.unwrap();
    let request = |sequence| StepRequest {
        sequence,
        step: 1,
        action: Some(Action::Begin(Begin {
            loads: vec![wire::Load {
                settings_bytes: 10,
                ..Default::default()
            }],
            ..Default::default()
        })),
    };
    assert_eq!(
        raw.step(request(1)).await.unwrap_err().code(),
        Code::Unauthenticated
    );
    assert_eq!(
        raw.step(key.authorize(request(1)))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    raw.open(key.authorize(open())).await.unwrap();
    let mut other = client::connect(&contact).await.unwrap();
    raw.heartbeat(key.authorize(Command { sequence: 1 }))
        .await
        .unwrap();
    for n in [1, 3] {
        assert_eq!(
            other
                .step(key.authorize(request(n)))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );
    }
    raw.step(key.authorize(request(2))).await.unwrap();
    assert_eq!(
        other
            .step(key.authorize(request(2)))
            .await
            .unwrap_err()
            .code(),
        Code::FailedPrecondition
    );
    other
        .cancel(key.authorize(Command { sequence: 3 }))
        .await
        .unwrap();
    assert_eq!(exit.await.unwrap(), Ok(Stop::Cancelled));
}

/// A private list of `rows` objects.
fn list(rows: usize) -> crate::inventory::Inventory {
    let mut file = tempfile::tempfile().unwrap();
    for i in 0..rows {
        writeln!(file, "/bucket/item{i},a,1,0/0").unwrap();
    }
    let mut base = Config::load().unwrap();
    // Only these may be empty.
    base.merge(&json!({"load-op-type":"delete"})).unwrap();
    crate::LinearPlan::new(&base)
        .unwrap()
        .scatter(file, &AtomicBool::new(false))
        .unwrap()
        .remove(0)
}

#[tokio::test]
async fn a_mixed_step_gets_both_of_its_lists() {
    // The first list ends inside a chunk, at the end of one, or is absent.
    for (pool, deletes) in [(3, 5), (30_000, 20_000), (0, 4), (4, 0)] {
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
            steps.run(1 << 21, move |input, stop| {
                assert_eq!(input.kind, StepKind::Mixed);
                let [load] = <[_; 1]>::try_from(input.loads).ok()?;
                for (inventory, rows) in [(load.inventory, pool), (load.deletes, deletes)] {
                    assert_eq!(inventory.is_some(), rows > 0);
                    if let Some(inventory) = inventory {
                        let plan = inventory
                            .prepare_until(&load.config, OpType::Read, stop)
                            .ok()?;
                        assert_eq!(plan.open().ok()?.len(), Some(rows as u64));
                    }
                }
                Some(Work(Arc::default()))
            })
        }));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        let mut mixed = input(false);
        mixed.kind = StepKind::Mixed;
        mixed.loads[0].inventory = (pool > 0).then(|| list(pool));
        mixed.loads[0].deletes = (deletes > 0).then(|| list(deletes));
        client.prepare(1, mixed).await.unwrap();
        until(&mut client, 1, Phase::Prepared).await;
        client.cancel().await.unwrap();
        assert_eq!(exit.await.unwrap().unwrap(), Stop::Cancelled);
    }
}

#[tokio::test]
async fn only_a_mixed_step_may_name_objects_to_delete() {
    let (pipe, mut client, exit) = session(LONG, Arc::default()).await;
    let mut other = input(true);
    other.loads[0].deletes = Some(list(1));
    assert!(client.prepare(1, other).await.is_err());
    drop(pipe);
    assert!(timeout(LONG, exit).await.unwrap().unwrap().is_err());
}

#[tokio::test]
async fn several_loads_arrive_with_their_own_settings_and_lists() {
    // Rows of each list. Zero is an empty list, unlike none at all.
    let lists = [Some(3), None, Some(20_000), Some(0), Some(1)];
    for (kind, lists) in [
        (StepKind::Weighted, &lists[..]),
        (StepKind::Pipeline, &[Some(30_000), None, None]),
    ] {
        let expected = lists.to_vec();
        let (_pipe, key, worker, contact) = bind(LONG).await;
        let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
            steps.run(1 << 21, move |step, _| {
                assert_eq!((step.kind, step.loads.len()), (kind, expected.len()));
                assert!(!step.idle());
                for (i, (load, rows)) in step.loads.iter().zip(&expected).enumerate() {
                    let id = &load.config.values()["load"]["step"]["id"];
                    assert_eq!(id, &format!("load{i}"));
                    let list = load.inventory.as_ref().map(|list| list.description().rows);
                    assert_eq!((list, load.output), (*rows, i % 2 == 1));
                }
                Some(Work(Arc::default()))
            })
        }));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        let loads = lists.iter().enumerate().map(|(i, rows)| {
            let mut load = input(false).loads.remove(0);
            let id = json!({"load-step-id":format!("load{i}")});
            load.config.merge(&id).unwrap();
            load.inventory = rows.map(|rows| list(rows as usize));
            load.output = i % 2 == 1;
            load
        });
        let loads = loads.collect();
        client
            .prepare(
                1,
                StepInput {
                    kind,
                    loads,
                    taken: 0,
                },
            )
            .await
            .unwrap();
        until(&mut client, 1, Phase::Prepared).await;
        client.cancel().await.unwrap();
        assert_eq!(exit.await.unwrap().unwrap(), Stop::Cancelled);
    }
}

#[tokio::test]
async fn a_kind_of_step_limits_its_loads_and_their_lists() {
    let none = || input(false).loads.remove(0);
    let listed = || input(true).loads.remove(0);
    let many = || (0..=spt_core::MOST_LOADS).map(|_| none()).collect();
    for (kind, loads) in [
        (StepKind::Ordinary, vec![none(), none()]),
        (StepKind::Mixed, vec![none(), none()]),
        (StepKind::Weighted, vec![]),
        (StepKind::Weighted, many()),
        // The second load gets its objects from the first.
        (StepKind::Pipeline, vec![listed(), listed()]),
    ] {
        let (pipe, mut client, exit) = session(LONG, Arc::default()).await;
        assert!(
            client
                .prepare(
                    1,
                    StepInput {
                        kind,
                        loads,
                        taken: 0
                    }
                )
                .await
                .is_err()
        );
        drop(pipe);
        assert!(timeout(LONG, exit).await.unwrap().unwrap().is_err());
    }
}

#[tokio::test]
async fn invalid_transfers_never_reach_preparation() {
    for action in [
        Action::Chunk(Chunk {
            offset: 1,
            data: vec![42],
        }),
        Action::Chunk(Chunk {
            offset: 0,
            data: vec![42; CHUNK_BYTES + 1],
        }),
        Action::Chunk(Chunk {
            offset: 0,
            data: vec![],
        }),
        Action::Seal(Empty {}),
    ] {
        let state = Arc::new(Counters::default());
        let (pipe, mut client, exit) = session(LONG, state.clone()).await;
        client
            .step(
                1,
                Action::Begin(Begin {
                    loads: vec![wire::Load {
                        settings_bytes: 20_000,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        if matches!(action, Action::Seal(_)) {
            client.step(1, action).await.unwrap();
            until(&mut client, 1, Phase::Failed).await;
        } else {
            assert!(client.step(1, action).await.is_err());
        }
        drop(pipe);
        let _ = timeout(LONG, exit).await.unwrap().unwrap();
        assert_eq!(state.preparing.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn only_finished_steps_return_complete_typed_artifacts() {
    use std::io::Read;
    let (_pipe, mut client, exit) = session(LONG, Arc::new(Counters::default())).await;
    client.prepare(1, input(false)).await.unwrap();
    until(&mut client, 1, Phase::Prepared).await;
    client.start(1).await.unwrap();
    until(&mut client, 1, Phase::Succeeded).await;
    assert!(
        client
            .fetch(1, Artifact::Messages, 100)
            .await
            .unwrap()
            .is_none()
    );
    let file = client.fetch(1, Artifact::Errors, 0).await.unwrap().unwrap();
    assert_eq!(file.metadata().unwrap().len(), 0);
    let n = CHUNK_BYTES * 2 + 1;
    let mut file = client
        .fetch(1, Artifact::Items, n as u64)
        .await
        .unwrap()
        .unwrap();
    client.release(1).await.unwrap();
    assert!(client.fetch(1, Artifact::Items, n as u64).await.is_err());
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, vec![12; n]);
    drop(_pipe);
    let _ = timeout(LONG, exit).await.unwrap().unwrap();
}

struct Broken {
    running: Arc<AtomicBool>,
    panic_at_drain: bool,
}

impl Prepared for Broken {
    fn execute(self, stop: &AtomicBool) -> Finished {
        self.running.store(true, Ordering::Release);
        if self.panic_at_drain {
            while !stop.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        panic!("fixture execution panic");
    }
}

#[tokio::test]
async fn panics_are_fatal_in_poll_and_drain() {
    for during_prepare in [false, true] {
        for draining in [false, true] {
            let (_pipe, key, worker, contact) = bind(LONG).await;
            let running = Arc::new(AtomicBool::new(false));
            let probe = running.clone();
            let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
                steps.run(0, move |_, stop| {
                    if during_prepare {
                        probe.store(true, Ordering::Release);
                        while draining && !stop.load(Ordering::Acquire) {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                        panic!("fixture preparation panic");
                    }
                    Some(Broken {
                        running: probe.clone(),
                        panic_at_drain: draining,
                    })
                })
            }));
            let mut client = Controller::open(&contact, key, &build()).await.unwrap();
            client.prepare(1, input(false)).await.unwrap();
            if !during_prepare {
                until(&mut client, 1, Phase::Prepared).await;
                client.start(1).await.unwrap();
            }
            timeout(LONG, async {
                while !running.load(Ordering::Acquire) {
                    sleep(Duration::from_millis(1)).await;
                }
                if draining {
                    client.cancel().await.unwrap();
                } else {
                    while let Ok(phase) = client.poll(1).await {
                        assert!(matches!(phase, Phase::Running | Phase::Preparing));
                        sleep(Duration::from_millis(1)).await;
                    }
                    assert!(client.release(1).await.is_err());
                }
                assert!(exit.await.unwrap().is_err());
            })
            .await
            .unwrap();
        }
    }
}

#[test]
fn stuck_preparation_cannot_hold_the_runtime_after_drain_timeout() {
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let (done, exited) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let (pipe, key, worker, contact) = bind(LONG).await;
        let (entered, ready) = tokio::sync::oneshot::channel();
        let control = std::sync::Mutex::new(Some((entered, wait, done)));
        let exit = tokio::spawn(worker.serve_with_steps(
            Duration::from_millis(50),
            move |_, steps| {
                steps.run(0, move |_, _| {
                    let (entered, wait, done) = control.lock().unwrap().take().unwrap();
                    entered.send(()).unwrap();
                    // Bound the negative control, even if runtime teardown regresses.
                    let _ = wait.recv_timeout(Duration::from_secs(4));
                    done.send(()).unwrap();
                    None::<Work>
                })
            },
        ));
        let mut client = Controller::open(&contact, key, &build()).await.unwrap();
        client.prepare(1, input(false)).await.unwrap();
        timeout(LONG, ready).await.unwrap().unwrap();
        drop(pipe);
        assert_eq!(
            timeout(LONG, exit).await.unwrap().unwrap(),
            Err("worker drain timed out")
        );
    });
    drop(runtime);
    let blocked = release.send(()).is_err();
    exited.recv_timeout(LONG).unwrap();
    assert!(!blocked, "runtime waited for uncooperative preparation");
}

#[tokio::test]
async fn liveness_only_rejects_steps_without_consuming_the_sequence() {
    let (_pipe, key, worker, contact) = bind(LONG).await;
    let (probe, exit) = launch(worker);
    let mut raw = client::connect(&contact).await.unwrap();
    raw.open(key.authorize(open())).await.unwrap();
    let step = StepRequest {
        sequence: 1,
        step: 1,
        action: Some(Action::Start(Empty {})),
    };
    assert_eq!(
        raw.step(key.authorize(step)).await.unwrap_err().code(),
        Code::Unavailable
    );
    raw.cancel(key.authorize(Command { sequence: 1 }))
        .await
        .unwrap();
    stopped(&probe, exit, Stop::Cancelled).await;
}

#[tokio::test]
async fn target_setup_requires_preparation_and_cannot_be_replayed() {
    for prepared in [false, true] {
        let state = Arc::new(Counters::default());
        let (_pipe, mut client, exit) = session(LONG, state.clone()).await;
        if prepared {
            client.prepare(1, input(false)).await.unwrap();
            until(&mut client, 1, Phase::Prepared).await;
            client.setup(1, true).await.unwrap();
            until(&mut client, 1, Phase::Prepared).await;
        }
        assert!(client.setup(1, false).await.is_err());
        assert!(timeout(LONG, exit).await.unwrap().unwrap().is_err());
        assert_eq!(state.started.load(Ordering::Acquire), 0);
    }
}

#[tokio::test]
async fn duplicate_start_stops_the_session_and_drains_once() {
    let state = Arc::new(Counters::default());
    state.wait.store(true, Ordering::Release);
    let (_pipe, mut client, exit) = session(LONG, state.clone()).await;
    client.prepare(1, input(false)).await.unwrap();
    until(&mut client, 1, Phase::Prepared).await;
    client.start(1).await.unwrap();
    timeout(LONG, async {
        while state.started.load(Ordering::Acquire) == 0 {
            sleep(Duration::from_millis(1)).await;
        }
        assert!(client.start(1).await.is_err());
        assert!(exit.await.unwrap().is_err());
    })
    .await
    .unwrap();
    assert_eq!(state.started.load(Ordering::Acquire), 1);
    assert_eq!(state.drained.load(Ordering::Acquire), 1);
}

mod fleet;

#[tokio::test]
async fn over_budget_artifact_closes_the_session_before_another_command() {
    let (pipe, mut client, exit) = session(LONG, Arc::new(Counters::default())).await;
    client.prepare(1, input(false)).await.unwrap();
    until(&mut client, 1, Phase::Prepared).await;
    client.start(1).await.unwrap();
    until(&mut client, 1, Phase::Succeeded).await;
    assert!(client.fetch(1, Artifact::Items, 10).await.is_err());
    assert_eq!(client.heartbeat().await, Err("worker session closed"));
    assert_eq!(client.release(1).await, Err("worker session closed"));
    drop(pipe);
    assert_eq!(
        timeout(LONG, exit).await.unwrap().unwrap(),
        Ok(Stop::PipeClosed)
    );
}

#[tokio::test]
async fn poll_consumes_only_the_latest_bounded_cut_for_this_ordinal() {
    struct Reporter(Progress);
    impl Prepared for Reporter {
        fn progress(&self) -> Option<Progress> {
            Some(self.0.clone())
        }
        fn execute(self, stop: &AtomicBool) -> Finished {
            while !stop.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            Finished::new(false)
        }
    }
    let (pipe, key, worker, contact) = bind(LONG).await;
    let sample = Progress::default();
    let sink = sample.clone();
    let exit = tokio::spawn(worker.serve_with_steps(LONG, move |_, steps| {
        let old = std::sync::Mutex::new(Some(sink));
        steps.run(0, move |_, _| {
            Some(Reporter(old.lock().unwrap().take().unwrap_or_default()))
        })
    }));
    let mut client = Controller::open(&contact, key, &build()).await.unwrap();
    for step in 1..=2 {
        client.prepare(step, input(false)).await.unwrap();
        until(&mut client, step, Phase::Prepared).await;
        client.start(step).await.unwrap();
        let cap = spt_core::WORKER_STATISTICS_LIMIT as usize;
        sample.publish(vec![1]);
        sample.publish(vec![7; cap]);
        sample.publish(vec![9; cap + 1]);
        let (phase, data) = client.poll_progress(step).await.unwrap();
        assert_eq!(phase, Phase::Running);
        if step == 1 {
            assert_eq!(data.len(), cap);
            assert!(data.iter().all(|&b| b == 7));
        } else {
            assert!(data.is_empty());
        }
        assert!(client.poll_progress(step).await.unwrap().1.is_empty());
        client.halt(step).await.unwrap();
        until(&mut client, step, Phase::Failed).await;
        client.release(step).await.unwrap();
    }
    client.cancel().await.unwrap();
    assert_eq!(exit.await.unwrap(), Ok(Stop::Cancelled));
    drop(pipe);
}
