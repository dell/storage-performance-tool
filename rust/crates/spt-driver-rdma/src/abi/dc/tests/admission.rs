use super::*;

const WARM: crate::Policy = crate::Policy {
    warn: false,
    prewarm: true,
};

fn fixture_plan() -> (spt_nic::Inventory, spt_nic::Plan) {
    use spt_nic::Inventory;
    let document: serde_json::Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../test-fixtures/nic-plan/sc26-auto-rdma.json"
    )))
    .unwrap();
    let inventory: Inventory = serde_json::from_value(document["inventory"].clone()).unwrap();
    let selected = spt_nic::plan(
        &inventory,
        &["auto".into()],
        &["192.0.2.101:9000".into()],
        true,
        |_| None,
    );
    assert_eq!(selected.nic_set.len(), 4);
    (inventory, selected)
}

#[tokio::test]
async fn all_selected_devices_precede_prewarm_and_roll_back_on_stop() {
    use crate::{Admission, Refusal};
    let (inventory, selected) = fixture_plan();
    let account = crate::tests::engine(8 << 20, 8 << 20);
    let mut request = crate::tests::request();
    for driver in &mut request.steps[0].drivers {
        driver.concurrency = 4;
        driver.threshold_bytes = 0;
        driver.operations[0].sizes.range = Some([0, 64]);
    }
    let step = |inventory| Admission {
        inventory,
        plan: &selected,
        request: &request,
        index: 0,
        policy: WARM,
    };
    let open = |_: &str, _: &Gid| Ok(Arc::new(Target::create(domain(), &plan(), 42)?));
    let mut stale = inventory.clone();
    let last = selected.nic_set.last().unwrap();
    stale
        .nics
        .iter_mut()
        .find(|nic| &nic.name == last)
        .unwrap()
        .gids
        .clear();
    assert_eq!(
        account.admit_with(step(&stale), || false, open).err(),
        Some(Refusal::Unavailable("selected RDMA GID unavailable"))
    );
    let events = EVENTS.take();
    assert!(!events.contains('M'));
    assert_eq!(events.matches("qscpd").count(), 3);
    assert_eq!(
        account
            .admit_with(step(&inventory), || account.mapped() > 0, open)
            .err(),
        Some(Refusal::Denied("RDMA preparation cancelled"))
    );
    assert_eq!(account.mapped(), 0);
    let events = EVENTS.take();
    assert_eq!(events.matches('M').count(), 1);
    assert_eq!(events.matches('m').count(), 1);
    assert_eq!(events.matches("qscpd").count(), 4);
    let ready = account
        .admit_with(step(&inventory), || false, open)
        .unwrap();
    assert!(!ready.shortfall());
    assert_eq!(account.mapped(), 8 << 20);
    assert_eq!(
        EVENTS.take(),
        format!("{}{}", "PGCSQIR".repeat(4), "M".repeat(8))
    );
    assert!(ready.get(0, 4, 64).await.is_err());
    assert!(ready.put(2, 1, &[1; 64]).await.is_err());
    let put = ready.put(0, 2, &[42; 64]).await.unwrap();
    let get = ready.get(1, 0, 64).await.unwrap();
    assert!(EVENTS.take().is_empty());
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = Client::from_config(&serde_json::json!({"storage":{
        "net":{"node":{"addrs":["127.0.0.1"],"port":listener.local_addr().unwrap().port()}},
        "auth":{"version":4,"uid":"example","secret":"sample"}
    }}))
    .unwrap();
    let server = tokio::spawn(async move {
        let mut peer = BufReader::new(listener.accept().await.unwrap().0);
        for (verb, bytes) in [("PUT", 64), ("GET", 64), ("PUT", 0), ("GET", 0)] {
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert_ne!(peer.read_line(&mut head).await.unwrap(), 0);
            }
            assert!(head.starts_with(&format!("{verb} /bucket/key ")));
            assert!(head.contains(&format!(":{bytes:08x}:12345678:0007:001234:")));
            let reply = format!(
                "HTTP/1.1 200 OK\r\nx-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: {bytes}\r\nContent-Length: 0\r\n\r\n"
            );
            peer.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    client.connect().await.unwrap();
    for (driver, nic, bytes, request) in [
        (0, 2, 64, put),
        (1, 0, 64, get),
        (0, 0, 0, ready.put(0, 0, &[]).await.unwrap()),
        (1, 2, 0, ready.get(1, 2, 0).await.unwrap()),
    ] {
        let (receipt, finished) = request
            .send(
                &mut client,
                Object::plain("/bucket/key"),
                Policy::default(),
                &mut (),
            )
            .await
            .unwrap();
        assert_eq!(
            receipt,
            Receipt::Transferred {
                bytes,
                assumed: false
            }
        );
        // SAFETY: the synthetic provider never accesses the offered memory.
        unsafe { ready.recycle(driver, nic, finished) }.unwrap();
    }
    server.await.unwrap();
    assert!(EVENTS.take().is_empty());
    // A withdrawn proposal keeps its buffer. A dropped one retires it.
    let next = ready.get(1, 0, 64).await.unwrap();
    ready.withdraw(1, 0, next).unwrap();
    let next = ready.get(1, 0, 64).await.unwrap();
    assert!(EVENTS.take().is_empty());
    {
        // This NIC's only buffer is in use, so another request waits for it.
        let mut wait = std::pin::pin!(ready.get(1, 0, 64));
        let first = std::future::poll_fn(|cx| std::task::Poll::Ready(wait.as_mut().poll(cx)));
        assert!(first.await.is_pending());
        drop(next);
        assert_eq!(EVENTS.take(), "m");
        drop(wait.await.unwrap());
        assert_eq!(EVENTS.take(), "Mm");
    }
    let counts = ready.counts(1, 0).unwrap();
    assert_eq!((counts.prewarmed, counts.created), (1, 2));
    assert_eq!((counts.hits, counts.exhausted), (3, 1));
    ready.close().unwrap();
    assert_eq!(account.mapped(), 0);
    assert_eq!(
        EVENTS.take(),
        format!("{}{}", "m".repeat(7), "qscpd".repeat(4))
    );
}

#[tokio::test]
async fn invalid_route_reports_a_failed_retirement() {
    if !crate::tests::isolated() {
        return;
    }
    let account = crate::tests::engine(8 << 20, 8 << 20);
    let (inventory, selected) = fixture_plan();
    let mut request = crate::tests::request();
    for driver in &mut request.steps[0].drivers {
        driver.concurrency = 4;
    }
    let ready = account
        .admit_with(
            crate::Admission {
                inventory: &inventory,
                plan: &selected,
                request: &request,
                index: 0,
                policy: WARM,
            },
            || false,
            |_, _| Ok(Arc::new(Target::create(domain(), &plan(), 42)?)),
        )
        .unwrap();
    let complete = Completed(ready.get(0, 0, 1).await.unwrap());
    FAIL.set('m');
    // SAFETY: the fake provider never received the token.
    assert_eq!(
        unsafe { ready.recycle(2, 0, complete) },
        Err(crate::QUARANTINED)
    );
    FAIL.set(' ');
    assert_eq!(ready.get(0, 4, 1).await.err(), Some(crate::QUARANTINED));
}

/// One driver with one permit on each of four NICs. Its pool holds `mib`.
async fn single(mib: u64, sizes: [u64; 2]) -> (crate::Engine, crate::Admitted) {
    let (inventory, selected) = fixture_plan();
    let account = crate::tests::engine((4 * mib) << 20, (4 * mib) << 20);
    let mut request = crate::tests::request();
    request.steps[0].drivers.truncate(1);
    let driver = &mut request.steps[0].drivers[0];
    driver.concurrency = 4;
    driver.operations[0].sizes.range = Some(sizes);
    let step = crate::Admission {
        inventory: &inventory,
        plan: &selected,
        request: &request,
        index: 0,
        policy: WARM,
    };
    let ready = account
        .admit_with(
            step,
            || false,
            |_, _| Ok(Arc::new(Target::create(domain(), &plan(), 42)?)),
        )
        .unwrap();
    (account, ready)
}

fn poll<F: Future>(future: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    future.poll(&mut context)
}

#[tokio::test]
async fn waiting_operations_are_served_in_order_whatever_their_size() {
    use std::pin::pin;
    let (_account, ready) = single(2, [1, 2 << 20]).await;
    let first = ready.get(0, 0, 1).await.unwrap();
    let second = ready.get(0, 0, 1).await.unwrap();
    // The large request needs both buffers. The small ones must not pass it,
    // not even one that arrives while a buffer is free.
    let mut large = pin!(ready.get(0, 0, 2 << 20));
    let mut small = pin!(ready.get(0, 0, 1));
    assert!(poll(large.as_mut()).is_pending() && poll(small.as_mut()).is_pending());
    ready.withdraw(0, 0, first).unwrap();
    let mut late = Box::pin(ready.get(0, 0, 1));
    assert!(poll(late.as_mut()).is_pending() && poll(small.as_mut()).is_pending());
    assert!(poll(large.as_mut()).is_pending());
    ready.withdraw(0, 0, second).unwrap();
    assert!(poll(small.as_mut()).is_pending());
    let std::task::Poll::Ready(Ok(held)) = poll(large.as_mut()) else {
        panic!("the first waiter was passed over")
    };
    // A cancelled wait gives up its place.
    drop(late);
    assert!(poll(small.as_mut()).is_pending());
    ready.withdraw(0, 0, held).unwrap();
    assert!(poll(small.as_mut()).is_ready());
    let idle = ready.get(0, 0, 1).await.unwrap();
    ready.withdraw(0, 0, idle).unwrap();
    assert_eq!(ready.counts(0, 0).unwrap().exhausted, 3);
}

#[tokio::test]
async fn an_impossible_request_never_waits_for_others() {
    use std::pin::pin;
    let (_account, ready) = single(1, [1, 64]).await;
    let held = ready.get(0, 0, 1).await.unwrap();
    let mut waiting = pin!(ready.get(0, 0, 1));
    assert!(poll(waiting.as_mut()).is_pending());
    let refused = poll(pin!(ready.get(0, 0, 2 << 20)));
    assert!(matches!(refused, std::task::Poll::Ready(Err(_))));
    ready.withdraw(0, 0, held).unwrap();
    assert!(poll(waiting.as_mut()).is_ready());
}

#[tokio::test]
async fn capacity_from_another_nic_wakes_a_waiter() {
    use std::pin::pin;
    let (account, ready) = single(1, [1, 64]).await;
    // The other NIC holds the rest of the shared budget until it is dropped.
    ready.get(0, 0, 1).await.unwrap();
    let other = account.pool(1 << 20).map(1).unwrap();
    let mut waiting = pin!(ready.get(0, 0, 1));
    assert!(poll(waiting.as_mut()).is_pending());
    drop(other);
    let waited = tokio::time::timeout(std::time::Duration::from_secs(10), waiting).await;
    waited.unwrap().unwrap();
}

#[tokio::test]
async fn a_failed_cleanup_ends_every_wait() {
    if !crate::tests::isolated() {
        return;
    }
    let (_account, ready) = single(1, [1, 64]).await;
    let ready = Arc::new(ready);
    let held = ready.get(0, 0, 1).await.unwrap();
    let mut waits = tokio::task::JoinSet::new();
    for _ in 0..3 {
        let ready = ready.clone();
        waits.spawn(async move { ready.get(0, 0, 1).await.err() });
    }
    tokio::task::yield_now().await;
    // The retained buffer never returns, so nothing else would wake them.
    FAIL.set('m');
    drop(held);
    let ended = async {
        while let Some(result) = waits.join_next().await {
            assert_eq!(result.unwrap(), Some(crate::QUARANTINED));
        }
    };
    let limit = std::time::Duration::from_secs(10);
    tokio::time::timeout(limit, ended).await.unwrap();
}

#[test]
fn addresses_of_an_unconfirmed_token_are_never_mapped_again() {
    let engine = crate::tests::engine(1 << 20, 1 << 20);
    let target = Arc::new(Target::create(domain(), &plan(), 42).unwrap());
    let pool = engine.pool(1 << 20);
    let mut seen = std::collections::HashSet::new();
    for _ in 0..8 {
        let lease = RdmaLease::register(&pool, target.domain(), 1 << 20).unwrap();
        assert!(seen.insert(lease.0.as_ref().unwrap().mapping.address));
        let mut transfer = target.get(lease, 64).unwrap();
        // As when a request ends without a complete final response.
        transfer.lease.expose(true);
        drop(transfer);
        // The memory itself is free again.
        assert_eq!(engine.mapped(), 0);
    }
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    for address in seen {
        let address = address.as_ptr() as usize;
        let line = maps.lines().find(|line| {
            let (range, _) = line.split_once(' ').unwrap();
            let (start, end) = range.split_once('-').unwrap();
            let hex = |text| usize::from_str_radix(text, 16).unwrap();
            (hex(start)..hex(end)).contains(&address)
        });
        assert!(line.unwrap().contains(" ---p "), "{line:?}");
    }
}
