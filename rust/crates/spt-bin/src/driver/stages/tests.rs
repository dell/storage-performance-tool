use super::*;
use std::sync::atomic::AtomicU64;
use tokio::time::timeout;

const SOON: Duration = Duration::from_millis(20);
const LATE: Duration = Duration::from_secs(20);

const LOAD: Settings = Settings {
    delay: Duration::ZERO,
    waiting: 1000,
    weight: 1,
    queued: 1_000_000,
    recycle: false,
};

const AGAIN: Settings = Settings {
    recycle: true,
    ..LOAD
};

fn weight(weight: i64) -> Settings {
    Settings { weight, ..LOAD }
}

fn on<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async { timeout(LATE, work).await.expect("no end") })
}

async fn waits(work: impl Future) -> bool {
    timeout(SOON, work).await.is_err()
}

#[test]
fn settings_come_from_v5s_keys() {
    let parse = |changes: Value| {
        let mut config = spt_config::Config::load().unwrap();
        config.merge(&changes).unwrap();
        Settings::parse(config.values())
    };
    assert_eq!(
        parse(serde_json::json!({})).unwrap(),
        Settings {
            waiting: 1_000_000,
            ..LOAD
        }
    );
    let all = serde_json::json!({"item-output-delay":"2m","item-output-queue-limit":7,
        "load-op-weight":-3,"storage-driver-limit-queue-input":9,"load-op-recycle-mode":true});
    assert_eq!(
        parse(all).unwrap(),
        Settings {
            delay: Duration::from_secs(120),
            waiting: 7,
            weight: -3,
            queued: 9,
            recycle: true,
        }
    );
    for bad in [
        serde_json::json!({"item-output-delay":"soon"}),
        serde_json::json!({"item-output-delay":-1}),
        serde_json::json!({"item-output-delay":u64::MAX}),
        serde_json::json!({"item-output-queue-limit":0}),
        serde_json::json!({"storage-driver-limit-queue-input":0}),
    ] {
        assert!(parse(bad.clone()).is_err(), "{bad}");
    }
}

#[test]
fn only_finished_objects_reach_the_next_load_and_in_order() {
    on(async {
        let loads = Stage::pipeline(&[LOAD; 3]);
        assert_eq!(loads[0].admit().await, Some(Turn::Own));
        assert!(waits(loads[1].admit()).await);
        for (row, succeeded) in [(7, true), (8, false), (5, true)] {
            loads[0].settle(row, row, succeeded);
        }
        assert_eq!(loads[1].admit().await, Some(Turn::Handed(7)));
        loads[1].start();
        assert!(!loads[1].is_exhausted());
        loads[0].end();
        assert_eq!(loads[1].admit().await, Some(Turn::Handed(5)));
        // It can still wait for the rate limit.
        assert!(!loads[1].is_exhausted());
        loads[1].start();
        assert!(loads[1].is_exhausted());
        assert_eq!(loads[1].admit().await, None);
        assert_eq!((loads[0].given(), loads[1].given()), (None, Some(2)));
        // The one after it waits for its own predecessor.
        assert!(waits(loads[2].admit()).await);
        loads[1].end();
        assert_eq!(loads[2].admit().await, None);
        // Nobody reads what the last one finishes.
        loads[2].settle(5, 5, true);
        loads[2].end();
    });
}

#[test]
fn an_object_waits_for_its_time_after_the_operation() {
    const DELAY: Duration = Duration::from_millis(150);
    let slow = Settings {
        delay: DELAY,
        ..LOAD
    };
    on(async {
        let loads = Stage::pipeline(&[slow, LOAD]);
        let start = Instant::now();
        loads[0].settle(1, 1, true);
        loads[0].end();
        // Whoever gives up does not count as waiting any longer.
        assert!(waits(loads[1].admit()).await);
        assert!(loads[1].is_exhausted());
        let loads = Stage::pipeline(&[slow, LOAD]);
        loads[0].settle(1, 1, true);
        loads[0].end();
        let first = async {
            assert_eq!(loads[1].admit().await, Some(Turn::Handed(1)));
            assert!(start.elapsed() >= DELAY);
            loads[1].start();
        };
        let second = async {
            tokio::time::sleep(SOON).await;
            assert!(!loads[1].is_exhausted(), "it has not started yet");
            assert_eq!(loads[1].admit().await, None);
        };
        tokio::join!(first, second);
        assert!(loads[1].is_exhausted());
        // The end of a load that repeats its objects does not hold them back.
        let again = Settings {
            recycle: true,
            ..slow
        };
        let loads = Stage::pipeline(&[again, LOAD]);
        for row in [9, 4] {
            loads[0].settle(row, row, true);
        }
        tokio::time::sleep(DELAY).await;
        loads[0].settle(9, 9, true);
        loads[0].end();
        assert!(!waits(loads[1].admit()).await, "4 is old enough");
        assert!(waits(loads[1].admit()).await);
    });
}

#[test]
fn a_full_handoff_holds_the_next_operation_back_and_not_a_finished_one() {
    let narrow = Settings { waiting: 2, ..LOAD };
    on(async {
        let loads = Stage::pipeline(&[narrow, LOAD]);
        for row in 0..4 {
            assert!(!waits(loads[0].admit()).await || row >= 2);
            loads[0].settle(row, row, true);
        }
        let more = async {
            for _ in 0..2 {
                assert_eq!(loads[0].admit().await, Some(Turn::Own));
            }
        };
        let less = async {
            assert!(loads[1].admit().await.is_some());
            assert!(loads[1].admit().await.is_some());
            assert!(waits(loads[0].admit()).await);
            assert!(loads[1].admit().await.is_some());
        };
        tokio::join!(more, less);
        // Without a reader the load waits for its stop, and keeps nothing.
        loads[1].end();
        assert!(waits(loads[0].admit()).await);
        loads[0].settle(4, 4, true);
        assert_eq!(loads[1].given(), Some(4));
    });
}

#[test]
fn repeated_objects_are_handed_over_once_and_can_be_repeated_again() {
    on(async {
        let loads = Stage::pipeline(&[AGAIN, AGAIN, LOAD]);
        for (row, succeeded) in [(3, true), (1, true), (3, true), (1, false), (2, true)] {
            loads[0].settle(row, row, succeeded);
        }
        assert!(waits(loads[1].admit()).await);
        loads[0].end();
        let take = async || loads[1].admit().await.map(|turn| turn.index(0));
        // The one that succeeded first comes first.
        assert_eq!([take().await, take().await], [Some(3), Some(2)]);
        // Both are in use.
        assert!(waits(take()).await);
        loads[1].start();
        loads[1].start();
        loads[1].settle(2, 2, true);
        assert_eq!(take().await, Some(2));
        loads[1].start();
        loads[1].settle(2, 2, false);
        assert!(waits(take()).await);
        loads[1].settle(3, 3, true);
        assert_eq!(take().await, Some(3));
        assert!(!loads[1].is_exhausted());
        // Nothing is left once the last one has failed.
        loads[1].start();
        tokio::join!(async { assert_eq!(take().await, None) }, async {
            loads[1].settle(3, 3, false)
        });
        loads[1].end();
        assert_eq!(loads[2].admit().await, None);
        // Nothing came, so there is nothing to repeat.
        let loads = Stage::pipeline(&[AGAIN, AGAIN]);
        loads[0].end();
        assert_eq!(loads[1].admit().await, None);
    });
}

#[test]
fn a_load_knows_whether_anybody_needs_a_failed_object() {
    let of = |loads: &[Settings]| {
        let loads = Stage::pipeline(loads);
        loads.iter().map(Stage::is_last).collect::<Vec<_>>()
    };
    assert_eq!(of(&[LOAD, LOAD, LOAD]), [true; 3]);
    // The first one can take it again even if the operation on it failed.
    assert_eq!(of(&[AGAIN, AGAIN, AGAIN]), [false, true, true]);
}

#[test]
fn a_delayed_object_is_not_repeated_before_its_time() {
    let slow = Settings {
        delay: Duration::from_secs(3600),
        ..LOAD
    };
    on(async {
        let loads = Stage::pipeline(&[slow, AGAIN]);
        loads[0].settle(1, 1, true);
        loads[0].end();
        let both = async { tokio::join!(loads[1].admit(), loads[1].admit()) };
        assert!(waits(both).await);
    });
}

#[test]
fn own_objects_repeat_until_they_fail() {
    on(async {
        let weights = Arc::new(weights(&[(AGAIN, None, Some(2)), (LOAD, None, None)]));
        let mut loads = Stage::weighted(&weights, 2);
        loads[0].repeat(2);
        let load = &loads[0];
        let take = async || load.admit().await.map(|turn| turn.index(9));
        assert_eq!([take().await, take().await], [Some(0), Some(1)]);
        load.start();
        // The index is not always the place of the object.
        load.settle(0, 7, true);
        // This lane ends, and so does not use its object.
        load.give_up();
        assert_eq!(take().await, Some(0));
        load.start();
        load.settle(0, 7, false);
        assert_eq!(take().await, None);
        assert_eq!(load.given(), None);
    });
}

#[test]
fn a_load_that_another_one_stops_was_not_cancelled() {
    use Stop::{
        ByteLimit, Cancelled, Deadline, Error, Exhausted, FailureLimit, NoByteProgress, Script,
    };
    let told = |loads: Vec<Stage>, stop| {
        loads[1].stopped(stop);
        let told = loads.iter().map(|load| {
            assert_eq!(load.reason(Error), Error);
            let stops = load.stop().load(Relaxed);
            stops.then(|| load.reason(Cancelled))
        });
        told.collect::<Vec<_>>()
    };
    let pipeline = || Stage::pipeline(&[LOAD; 3]);
    let weighted = || Stage::weighted(&Arc::new(weights(&[(LOAD, None, None); 3])), 3);
    for stop in [Exhausted, ByteLimit, FailureLimit] {
        assert_eq!(told(pipeline(), stop), [Some(Exhausted), None, None]);
    }
    for stop in [Exhausted, ByteLimit] {
        assert_eq!(told(weighted(), stop), [None; 3]);
    }
    assert_eq!(
        told(weighted(), FailureLimit),
        [Some(FailureLimit), None, Some(FailureLimit)]
    );
    for loads in [pipeline, weighted] {
        for stop in [Deadline, Script, NoByteProgress] {
            assert_eq!(told(loads(), stop), [Some(stop), None, Some(stop)]);
        }
        for stop in [Cancelled, Error] {
            assert_eq!(told(loads(), stop), [Some(Cancelled); 3]);
        }
        // Not the end of the step, if only another load says so.
        let loads = loads();
        loads[2].stopped(FailureLimit);
        loads[0].stopped(Cancelled);
        assert!(!loads[2].stop().load(Relaxed));
    }
}

#[test]
fn a_load_hands_nothing_on_when_the_step_stops() {
    use Stop::{
        ByteLimit, Cancelled, Deadline, Error, Exhausted, FailureLimit, NoByteProgress, Script,
    };
    for (stop, given) in [
        (Exhausted, 1),
        (ByteLimit, 1),
        (FailureLimit, 1),
        (Deadline, 0),
        (Script, 0),
        (NoByteProgress, 0),
        (Cancelled, 0),
        (Error, 0),
    ] {
        let loads = Stage::pipeline(&[AGAIN, LOAD]);
        loads[0].settle(4, 4, true);
        loads[0].stopped(stop);
        loads[0].end();
        assert_eq!(loads[1].given(), Some(given), "{stop:?}");
    }
}

#[test]
fn an_operation_without_an_end_takes_its_object_along() {
    let loads = Stage::pipeline(&[AGAIN, LOAD]);
    loads[0].settle(4, 4, true);
    loads[0].settle(6, 6, true);
    // The second operation on it is lost when its lane is.
    loads[0].settle(4, 4, false);
    loads[0].end();
    assert_eq!(loads[1].given(), Some(1));
}

#[test]
fn threads_take_every_object_once() {
    const OBJECTS: u64 = 20_000;
    let narrow = Settings { waiting: 5, ..LOAD };
    let loads = Stage::pipeline(&[narrow, LOAD]);
    let (next, sum, count) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    on(async {
                        while loads[0].admit().await.is_some() {
                            let row = next.fetch_add(1, Relaxed);
                            if row >= OBJECTS {
                                break;
                            }
                            loads[0].settle(row, row, true);
                        }
                    });
                })
            })
            .collect();
        for _ in 0..3 {
            scope.spawn(|| {
                on(async {
                    while let Some(Turn::Handed(row)) = loads[1].admit().await {
                        sum.fetch_add(row, Relaxed);
                        count.fetch_add(1, Relaxed);
                        tokio::task::yield_now().await;
                    }
                });
            });
        }
        for writer in writers {
            writer.join().unwrap();
        }
        loads[0].end();
    });
    let (sum, count) = (sum.into_inner(), count.into_inner());
    assert_eq!((count, sum), (OBJECTS, OBJECTS * (OBJECTS - 1) / 2));
}

/// The open operations of each load after `turns` of one of them.
async fn ahead(weights: &Weights, load: usize, turns: usize) -> Vec<u64> {
    for _ in 0..turns {
        assert!(weights.turn(load).await);
    }
    let shares = weights.shares.lock().unwrap();
    shares.iter().map(|share| share.open).collect()
}

fn weights(all: &[(Settings, Option<u64>, Option<u64>)]) -> Weights {
    let all: Vec<_> = all
        .iter()
        .map(|(settings, count, items)| (*settings, *count, *items, 4))
        .collect();
    Weights::new(&all)
}

#[test]
fn a_short_cycle_is_scaled_as_in_v5() {
    for (written, expected) in [
        (
            &[1, 2][..],
            Some("[1, 2]: the positive ones sum below 100, so the weight throttle uses [34, 68]"),
        ),
        (
            &[0, 5],
            Some("[0, 5]: the positive ones sum below 100, so the weight throttle uses [0, 100]"),
        ),
        (&[90, 10], None),
        (&[50, 70, 0], None),
    ] {
        let all: Vec<_> = written.iter().map(|n| (weight(*n), None, None)).collect();
        let expected = expected.map(|text| format!("Weights {text}"));
        assert_eq!(weights(&all).note(), expected);
    }
}

#[test]
fn a_load_gets_ahead_until_the_queue_of_another_is_full() {
    on(async {
        let narrow = Settings {
            queued: 250,
            ..weight(20)
        };
        let weights = weights(&[(weight(80), None, None), (narrow, None, None)]);
        // The 13th cycle fills the queue beyond its limit.
        assert_eq!(ahead(&weights, 0, 1).await, [79, 20]);
        assert_eq!(ahead(&weights, 0, 13 * 80 - 1).await, [0, 260]);
        assert!(waits(weights.turn(0)).await);
        assert_eq!(ahead(&weights, 1, 9).await, [0, 251]);
        assert!(waits(weights.turn(0)).await);
        tokio::join!(async { assert!(weights.turn(0).await) }, async {
            assert!(weights.turn(1).await)
        });
        // The slow one never waits for the fast one.
        assert_eq!(ahead(&weights, 1, 270).await, [79, 0]);
    });
}

#[test]
fn repeated_objects_bound_the_queue() {
    on(async {
        let few = Settings {
            weight: 50,
            ..AGAIN
        };
        // Four of its ten objects are always in use.
        let weights = weights(&[(weight(50), None, None), (few, None, Some(10))]);
        assert_eq!(ahead(&weights, 0, 50).await, [0, 50]);
        assert!(waits(weights.turn(0)).await);
        assert_eq!(ahead(&weights, 1, 43).await, [0, 7]);
        assert!(waits(weights.turn(0)).await);
        assert_eq!(ahead(&weights, 1, 1).await, [0, 6]);
        assert!(weights.turn(0).await);
    });
}

#[test]
fn a_complete_load_leaves_the_cycle() {
    on(async {
        let all = weights(&[
            (weight(50), Some(70), None),
            (weight(30), None, None),
            (weight(20), None, None),
        ]);
        // All of its 70 are given in the second cycle, then it has no part.
        assert_eq!(ahead(&all, 0, 70).await, [0, 60, 40]);
        assert!(!all.turn(0).await);
        assert_eq!(ahead(&all, 1, 60).await, [0, 0, 40]);
        // 30 and 20 sum to 50, which is doubled.
        assert_eq!(ahead(&all, 1, 1).await, [0, 59, 80]);
        all.retire(1);
        assert!(!all.turn(1).await);
        assert_eq!(ahead(&all, 2, 81).await, [0, 0, 99]);
    });
}

#[test]
fn a_load_without_weight_never_runs_and_ends_with_the_others() {
    on(async {
        let all = weights(&[(weight(0), None, None), (weight(7), Some(3), None)]);
        assert!(waits(all.turn(0)).await);
        let rest = async {
            tokio::time::sleep(SOON).await;
            assert_eq!(ahead(&all, 1, 3).await, [0, 0]);
            assert!(!all.turn(1).await);
        };
        tokio::join!(async { assert!(!all.turn(0).await) }, rest);
        let all = weights(&[(weight(-1), None, None), (weight(7), None, None)]);
        tokio::join!(async { assert!(!all.turn(0).await) }, async {
            tokio::time::sleep(SOON).await;
            all.retire(1);
        });
    });
}
