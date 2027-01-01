use super::*;
use std::{future::Future, time::Duration};
use tokio::time::timeout;

const SOON: Duration = Duration::from_millis(20);

fn object(index: u64, parts: u64, creates: bool) -> Object {
    Object {
        index,
        row: index,
        choice: None,
        path: format!("/b/{index}"),
        version: String::new(),
        size: parts * 10 - 5,
        part: 10,
        creates,
    }
}

fn on<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        timeout(Duration::from_secs(20), work)
            .await
            .expect("no end")
    })
}

async fn waits(board: &Board) -> bool {
    timeout(SOON, board.wait()).await.is_err()
}

/// Fetch an operation, which turns out to be this object.
fn fetch(board: &Board, object: Object) -> Option<(u64, Arc<Object>)> {
    let Some(Job::Fetch(None)) = board.take() else {
        panic!("nothing to fetch");
    };
    match board.add(object).0 {
        Some(Job::Start(serial, object)) => Some((serial, object)),
        None => None,
        other => panic!("{other:?}"),
    }
}

/// Start an object that the lane has just fetched.
fn start(board: &Board, object: Object) -> Part {
    let id = object.creates.then(|| format!("id{}", object.index));
    let (serial, _) = fetch(board, object).expect("a place");
    if id.is_some() {
        board.began(serial, Instant::now());
    }
    let part = board.open(serial, id).unwrap();
    if part.first {
        board.began(serial, Instant::now());
    }
    part
}

fn part(board: &Board) -> Part {
    match board.take() {
        Some(Job::Part(part)) => part,
        other => panic!("{other:?}"),
    }
}

fn succeed(board: &Board, part: &Part) -> Option<End> {
    board.succeed(part, Receipt::default(), Timing::default(), [0; 2], "")
}

#[test]
fn limits_are_those_of_v5() {
    for (objects, window, parts, lanes, expected) in [
        (0, 0, 4, 16, (4, 4)),
        (0, 0, 32, 16, (1, 16)),
        (0, 0, 3, 16, (6, 3)),
        (0, 0, 1, 1, (1, 1)),
        (3, 0, 32, 16, (3, 6)),
        (3, 0, 2, 16, (3, 2)),
        (100, 0, 32, 16, (100, 1)),
        (0, 5, 32, 16, (4, 5)),
        (0, 5, 2, 16, (8, 2)),
        (0, 100, 200, 16, (1, 100)),
        (2, 100, 3, 16, (2, 100)),
    ] {
        let limits = Limits::new(objects, window, parts, lanes);
        let (objects, window) = expected;
        assert_eq!(limits, Limits { objects, window });
    }
}

#[test]
fn an_object_has_equal_parts_and_a_rest() {
    let object = object(1, 3, true);
    assert_eq!(object.parts(), 3);
    let spans = [0, 1, 2].map(|part| object.span(part));
    assert_eq!(spans, [(0, 10), (10, 10), (20, 5)]);
}

#[test]
fn started_objects_go_first_and_the_oldest_one_before_the_others() {
    let board = Board::new(2, 2, 8, false, true);
    let first = start(&board, object(1, 4, true));
    assert_eq!((first.number, first.upload.as_deref()), (0, Some("id1")));
    // Its window has room for one more part.
    let second = part(&board);
    assert_eq!((second.serial, second.number), (first.serial, 1));
    let other = start(&board, object(2, 3, true));
    assert!(succeed(&board, &second).is_none());
    let third = part(&board);
    assert_eq!((third.serial, third.number), (first.serial, 2));
    let more = part(&board);
    assert_eq!((more.serial, more.number), (other.serial, 1));
    assert!(fetch(&board, object(3, 1, true)).is_none());
    assert!(succeed(&board, &other).is_none());
    let last = part(&board);
    assert_eq!((last.serial, last.number), (other.serial, 2));
    assert!(succeed(&board, &last).is_none());
    // A place is free, and the one that waited gets it before new ones.
    let end = succeed(&board, &more).unwrap();
    assert!(matches!(&end.how, How::Whole(sent) if sent.parts.len() == 3));
    board.leave(end.serial);
    let Some(Job::Start(_, next)) = board.take() else {
        panic!("no place");
    };
    assert_eq!(next.index, 3);
}

#[test]
fn only_so_many_operations_wait() {
    let board = Board::new(1, 1, 3, false, true);
    start(&board, object(1, 2, true));
    for index in 2..5 {
        assert!(fetch(&board, object(index, 2, true)).is_none());
    }
    assert!(board.take().is_none());
    on(async { assert!(waits(&board).await) });
}

#[test]
fn nobody_sends_parts_before_the_object_has_started() {
    on(async {
        let board = Board::new(0, 0, 4, false, true);
        let (serial, _) = fetch(&board, object(1, 8, true)).unwrap();
        board.began(serial, Instant::now());
        // Nobody knows its ID yet.
        board.end();
        assert!(waits(&board).await);
        let first = board.open(serial, Some("x".into())).unwrap();
        assert!(!first.first);
        assert!(board.wait().await);
        assert_eq!(part(&board).number, 1);
        // The first request of a read is one for a part.
        let board = Board::new(0, 0, 4, false, true);
        let (serial, _) = fetch(&board, object(1, 8, false)).unwrap();
        board.end();
        let first = board.open(serial, None).unwrap();
        assert!(first.first && waits(&board).await);
        board.began(serial, Instant::now());
        assert!(!part(&board).first);
    });
}

#[test]
fn a_part_is_sent_again_three_times() {
    let board = Board::new(1, 1, 1, false, true);
    let mut next = start(&board, object(1, 2, true));
    for failures in 0..RETRIES {
        assert_eq!((next.number, next.failures), (0, failures));
        let (again, end) = board.fail(&next, RequestError::Http(500));
        assert!(again && end.is_none());
        next = part(&board);
    }
    let (again, end) = board.fail(&next, RequestError::Http(503));
    let end = end.unwrap();
    assert!(!again && end.unspent);
    assert!(matches!(end.how, How::Failed(RequestError::Http(503))));
    assert_eq!(end.upload.as_deref(), Some("id1"));
}

#[test]
fn a_failed_object_sends_nothing_more_and_ends_after_its_last_answer() {
    let board = Board::new(1, 2, 2, false, true);
    let mut bad = start(&board, object(1, 9, true));
    let good = part(&board);
    for _ in 0..RETRIES {
        assert!(board.fail(&bad, RequestError::Http(500)).1.is_none());
        bad = part(&board);
    }
    // The step counts it at once.
    let end = board.fail(&bad, RequestError::Http(500)).1.unwrap();
    assert!(matches!(end.how, How::Failed(RequestError::Http(500))));
    assert!(end.early && !end.told && end.unspent);
    board.end();
    assert!(board.take().is_none() && board.sweep().is_none());
    // Of the others, the first reason counts.
    let end = board.fail(&good, RequestError::Transport);
    assert!(!end.0);
    let end = end.1.unwrap();
    assert!(matches!(end.how, How::Failed(RequestError::Http(500))));
    assert!(!end.early && end.told && !end.unspent);
    assert!(board.sweep().is_none());
}

#[test]
fn a_failed_object_stays_one_without_its_last_answer() {
    let board = Board::new(1, 2, 2, false, true);
    let mut bad = start(&board, object(1, 2, true));
    let _lost = part(&board);
    for _ in 0..RETRIES {
        board.fail(&bad, RequestError::Http(500));
        bad = part(&board);
    }
    assert!(board.fail(&bad, RequestError::Http(500)).1.unwrap().early);
    board.close();
    let left = board.conclude();
    let [Open { end, .. }] = &left.started[..] else {
        panic!("{}", left.started.len());
    };
    assert_eq!(left.started[0].ending, None);
    assert!(end.told && matches!(end.how, How::Failed(RequestError::Http(500))));
}

#[test]
fn an_id_from_half_an_answer_is_kept() {
    let board = Board::new(1, 1, 1, false, true);
    let (serial, _) = fetch(&board, object(1, 1, true)).unwrap();
    board.began(serial, Instant::now());
    board.name(serial, "x");
    let left = board.conclude();
    let Open { end, ending, .. } = &left.started[0];
    assert!(end.upload.as_deref() == Some("x") && ending.is_none() && !end.told);
}

#[test]
fn a_refusal_without_an_end_is_no_failure() {
    for lanes in [1, 2] {
        let board = Board::new(1, 1, lanes, false, true);
        let (serial, _) = fetch(&board, object(1, 1, true)).unwrap();
        board.began(serial, Instant::now());
        board.close();
        board.deny(serial);
        // Another lane can look at the rest after that.
        if lanes > 1 {
            assert!(board.sweep().is_none());
        }
        let left = board.conclude();
        let open = &left.started[0];
        assert!(open.denied && open.ending.is_none() && open.end.upload.is_none());
        assert!(!open.end.told && matches!(open.end.how, How::Cut));
    }
}

#[test]
fn all_parts_are_of_one_version() {
    let board = Board::new(1, 3, 3, false, true);
    let parts = [
        start(&board, object(1, 3, false)),
        part(&board),
        part(&board),
    ];
    let times = |n| (Timing::default(), [n, n]);
    let ok = |part, version| {
        let (timing, times) = times(5);
        board.succeed(part, Receipt::default(), timing, times, version)
    };
    assert!(ok(&parts[0], "v1").is_none());
    assert!(ok(&parts[1], "").is_none());
    let end = ok(&parts[2], "v2").unwrap();
    assert!(matches!(end.how, How::Failed(DIFFER)));
    // A later part asks for the version of the first answer.
    let board = Board::new(1, 1, 1, false, true);
    let first = start(&board, object(1, 2, false));
    assert_eq!(first.version, "");
    board.succeed(&first, Receipt::default(), Timing::default(), [0; 2], "v1");
    let second = part(&board);
    assert_eq!(second.version, "v1");
    let end = board.succeed(&second, Receipt::default(), Timing::default(), [0; 2], "v1");
    let end = end.unwrap();
    assert!(matches!(end.how, How::Whole(_)) && end.version == "v1");
    // Without versions, nobody asks for it or lists it.
    for (last, same) in [("v1", true), ("v2", false), ("", true)] {
        let board = Board::new(1, 1, 1, false, false);
        let first = start(&board, object(1, 2, false));
        board.succeed(&first, Receipt::default(), Timing::default(), [0; 2], "v1");
        let second = part(&board);
        assert_eq!(second.version, "");
        let end = board.succeed(&second, Receipt::default(), Timing::default(), [0; 2], last);
        let end = end.unwrap();
        assert!(matches!(end.how, How::Whole(_)) == same && end.version.is_empty());
    }
}

#[test]
fn a_read_has_the_times_of_its_first_answer() {
    let board = Board::new(1, 2, 2, false, true);
    let parts = [start(&board, object(1, 2, false)), part(&board)];
    let end = [(900_000_000, [7, 9]), (900_000_000, [4, 12])]
        .into_iter()
        .zip(&parts)
        .map(|((duration, times), part)| {
            let timing = Timing {
                duration,
                ..Timing::default()
            };
            board.succeed(part, Receipt::default(), timing, times, "")
        });
    let end = end.last().unwrap().unwrap();
    assert_eq!(end.first, [4, 9]);
}

#[test]
fn a_stop_cuts_what_is_not_complete() {
    let board = Board::new(3, 1, 8, false, true);
    let sent = start(&board, object(1, 1, true));
    let half = start(&board, object(2, 2, true));
    let idle = start(&board, object(3, 2, true));
    assert!(fetch(&board, object(4, 2, true)).is_none());
    assert!(board.withdraw(&idle).is_none());
    board.close();
    assert!(board.take().is_none());
    // What is under way still counts.
    let end = succeed(&board, &sent).unwrap();
    assert!(matches!(end.how, How::Whole(_)));
    board.leave(end.serial);
    let end = succeed(&board, &half).unwrap();
    assert!(matches!(end.how, How::Cut) && end.upload.is_some());
    board.leave(end.serial);
    let end = board.sweep().unwrap();
    assert!(matches!(end.how, How::Cut) && end.object.index == 3);
    assert!(board.sweep().is_none());
    // Whoever wanted to end that one did not get far.
    let left = board.conclude();
    assert_eq!(left.waiting, 1);
    let [Open { end, ending, .. }] = &left.started[..] else {
        panic!("{}", left.started.len());
    };
    assert!(*ending == Some(Ending::Concludes) && end.object.index == 3);
    on(async { assert!(!board.wait().await) });
}

#[test]
fn a_part_that_fails_after_the_stop_is_not_sent_again() {
    let board = Board::new(1, 1, 1, false, true);
    let part = start(&board, object(1, 1, true));
    board.close();
    let (again, end) = board.fail(&part, RequestError::Transport);
    assert!(!again);
    assert!(matches!(end.unwrap().how, How::Cut));
}

#[test]
fn an_object_that_does_not_start_has_no_upload() {
    let board = Board::new(1, 1, 2, false, true);
    let (serial, _) = fetch(&board, object(1, 1, true)).unwrap();
    board.began(serial, Instant::now());
    let end = board.refuse(serial, RequestError::NoUpload, None).unwrap();
    assert!(end.upload.is_none() && end.began.is_some() && !end.opened);
    assert!(matches!(end.how, How::Failed(RequestError::NoUpload)));
    board.leave(serial);
    // The answer had the ID all the same.
    let (serial, _) = fetch(&board, object(2, 1, true)).unwrap();
    board.began(serial, Instant::now());
    let end = board.refuse(serial, RequestError::Transport, Some("x".into()));
    let end = end.unwrap();
    assert!(end.upload.as_deref() == Some("x") && !end.opened);
    board.drops(serial, false, "why");
    let left = board.conclude();
    let why = "why".into();
    assert_eq!(
        left.started[0].ending,
        Some(Ending::Drops { stops: false, why })
    );
    // The step stopped first.
    let (serial, _) = fetch(&board, object(2, 1, true)).unwrap();
    board.close();
    board.abandon(serial);
    assert!(board.conclude().started.is_empty());
    // Or while the target answered.
    let board = Board::new(1, 1, 2, false, true);
    let (serial, _) = fetch(&board, object(1, 1, true)).unwrap();
    board.began(serial, Instant::now());
    board.close();
    let end = board.open(serial, Some("x".into())).unwrap_err().unwrap();
    assert!(matches!(end.how, How::Cut) && end.upload.is_some());
}

#[test]
fn the_last_part_is_announced_once() {
    let board = Board::new(1, 2, 2, false, true);
    let first = start(&board, object(1, 2, true));
    assert!(!board.is_spent(first.serial));
    let second = part(&board);
    assert!(board.is_spent(second.serial));
    assert!(!board.is_spent(second.serial));
    assert!(succeed(&board, &first).is_none());
    assert!(!succeed(&board, &second).unwrap().unspent);
}

#[test]
fn smaller_objects_pass_those_that_wait() {
    on(async {
        let board = Board::new(1, 1, 4, false, true);
        let large = start(&board, object(1, 1, true));
        assert!(fetch(&board, object(2, 1, true)).is_none());
        for _ in 0..10 {
            assert!(matches!(board.take(), Some(Job::Fetch(None))));
            board.pass();
        }
        board.end();
        assert!(waits(&board).await);
        let end = succeed(&board, &large).unwrap();
        // The others wait until the object has really ended.
        assert!(waits(&board).await);
        board.leave(end.serial);
        assert!(board.wait().await);
        let Some(Job::Start(serial, _)) = board.take() else {
            panic!("no place");
        };
        board.leave(serial);
        assert!(!board.wait().await);
    });
}

#[test]
fn lanes_get_operations_that_somebody_else_finds() {
    on(async {
        let board = Board::new(0, 0, 2, true, true);
        // Nobody is there to take one.
        assert!(timeout(SOON, board.wanted()).await.is_err());
        let lane = async {
            let mut found = Vec::new();
            while board.wait().await {
                let Some(Job::Fetch(ticket)) = board.take() else {
                    panic!("no ticket");
                };
                found.push(ticket.unwrap());
                board.pass();
            }
            found
        };
        let feeder = async {
            for ticket in 0..5 {
                board.wanted().await;
                board.offer(ticket);
            }
            board.end();
        };
        assert_eq!(tokio::join!(lane, feeder).0, [0, 1, 2, 3, 4]);
    });
}

#[test]
fn threads_send_every_part_once() {
    const OBJECTS: u64 = 400;
    let board = Arc::new(Board::new(0, 0, 8, false, true));
    let next = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let lane = |board: Arc<Board>, next: Arc<std::sync::atomic::AtomicU64>| {
        on(async {
            let (mut parts, mut ends) = (0, 0);
            while board.wait().await {
                let (mut begun, mut job) = (None, board.take());
                if let Some(Job::Fetch(_)) = job {
                    let index = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if index >= OBJECTS {
                        board.end();
                        board.pass();
                        continue;
                    }
                    job = board
                        .add(object(index, index % 7 + 1, index.is_multiple_of(2)))
                        .0;
                }
                if let Some(Job::Start(serial, object)) = job {
                    if object.creates {
                        board.began(serial, Instant::now());
                    }
                    let id = object.creates.then(|| "x".to_owned());
                    begun = board.open(serial, id).ok();
                } else if let Some(Job::Part(part)) = job {
                    begun = Some(part);
                }
                let Some(part) = begun else { continue };
                if part.first {
                    board.began(part.serial, Instant::now());
                }
                tokio::task::yield_now().await;
                parts += 1;
                if let Some(end) = succeed(&board, &part) {
                    assert!(matches!(end.how, How::Whole(_)));
                    board.leave(end.serial);
                    ends += 1;
                }
            }
            (parts, ends)
        })
    };
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let (board, next) = (board.clone(), next.clone());
            std::thread::spawn(move || lane(board, next))
        })
        .collect();
    let (mut parts, mut ends) = (0, 0);
    for thread in threads {
        let (some, ended) = thread.join().unwrap();
        (parts, ends) = (parts + some, ends + ended);
    }
    assert_eq!(ends, OBJECTS);
    assert_eq!(parts, (0..OBJECTS).map(|index| index % 7 + 1).sum::<u64>());
    assert_eq!(board.conclude().waiting, 0);
}
