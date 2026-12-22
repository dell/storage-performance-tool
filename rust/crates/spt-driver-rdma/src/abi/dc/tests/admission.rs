use super::*;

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
    use crate::Admission;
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
        warn: false,
    };
    let open = |_: &str, _: &Gid| Target::create(domain(), &plan(), 42).map(Rc::new);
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
        Some("selected RDMA GID unavailable")
    );
    let events = EVENTS.take();
    assert!(!events.contains('M'));
    assert_eq!(events.matches("qscpd").count(), 3);
    assert_eq!(
        account
            .admit_with(step(&inventory), || account.mapped() > 0, open)
            .err(),
        Some("RDMA preparation cancelled")
    );
    assert_eq!(account.mapped(), 0);
    let events = EVENTS.take();
    assert_eq!(events.matches('M').count(), 1);
    assert_eq!(events.matches('m').count(), 1);
    assert_eq!(events.matches("qscpd").count(), 4);
    let mut ready = account
        .admit_with(step(&inventory), || false, open)
        .unwrap();
    assert!(!ready.shortfall());
    assert_eq!(account.mapped(), 8 << 20);
    assert_eq!(
        EVENTS.take(),
        format!("{}{}", "PGCSQIR".repeat(4), "M".repeat(8))
    );
    assert!(ready.get(0, 4, 64).is_err());
    assert!(ready.put(2, 1, &[1; 64]).is_err());
    let put = ready.put(0, 2, &[42; 64]).unwrap();
    let get = ready.get(1, 0, 64).unwrap();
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
        (0, 0, 0, ready.put(0, 0, &[]).unwrap()),
        (1, 2, 0, ready.get(1, 2, 0).unwrap()),
    ] {
        let (receipt, finished) = request
            .send(&mut client, "/bucket/key", Policy::default())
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
    let next = ready.get(1, 0, 64).unwrap();
    assert!(EVENTS.take().is_empty());
    drop(next);
    ready.close().unwrap();
    assert_eq!(account.mapped(), 0);
    assert_eq!(
        EVENTS.take(),
        format!("{}{}", "m".repeat(8), "qscpd".repeat(4))
    );
}

#[test]
fn invalid_route_reports_a_failed_retirement() {
    if !crate::tests::isolated() {
        return;
    }
    let account = crate::tests::engine(8 << 20, 8 << 20);
    let (inventory, selected) = fixture_plan();
    let mut request = crate::tests::request();
    for driver in &mut request.steps[0].drivers {
        driver.concurrency = 4;
    }
    let mut ready = account
        .admit_with(
            crate::Admission {
                inventory: &inventory,
                plan: &selected,
                request: &request,
                index: 0,
                warn: false,
            },
            || false,
            |_, _| Target::create(domain(), &plan(), 42).map(Rc::new),
        )
        .unwrap();
    let complete = Completed(ready.get(0, 0, 1).unwrap());
    FAIL.set('m');
    // SAFETY: the fake provider never received the token.
    assert_eq!(
        unsafe { ready.recycle(2, 0, complete) },
        Err(crate::QUARANTINED)
    );
    FAIL.set(' ');
    assert_eq!(ready.get(0, 4, 1).err(), Some(crate::QUARANTINED));
}
