use super::*;
use serde_json::json;
use spt_bin::{Resolved, distributed::DistributedStep};
use tokio::net::TcpListener;

#[tokio::test]
async fn expired_bucket_setup_closes_the_session_and_marks_missing_paths() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(WAIT, async {
        let home = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = settings(s3_input(&listener));
        config
            .merge(&json!({"storage-net-interfaces":["lo"], "load-step-preparation-timeout":"1s"}))
            .unwrap();
        let mut fleet = Fleet::new(vec![Member::new(launch(home.path()).await)]);
        let cancel = Arc::new(AtomicBool::new(false));
        let step = Resolved::ordinary(config.clone());
        let (inputs, mut collection) = DistributedStep::validate(&step, home.path())
            .unwrap()
            .prepare(&spt_bin::build(), &cancel)
            .unwrap();
        let publish: spt_api::Publisher = Arc::new(|_| panic!("unexpected metrics"));
        let signals = Default::default();
        let (result, _pending) = tokio::join!(
            collection.observe(&mut fleet, inputs, cancel, &signals, &publish),
            async {
                let mut socket = BufReader::new(listener.accept().await.unwrap().0);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert_eq!(line, "HEAD /bucket HTTP/1.1\r\n");
                socket
            }
        );
        assert_eq!(
            result.err().as_deref(),
            Some("worker preparation timed out")
        );
        fleet.close().await.unwrap();
        let dir = home.path().join("log/create");
        let csv = fs::read_to_string(dir.join("nic.paths.node-000.csv")).unwrap();
        assert!(csv.contains(",end,") && csv.contains(",false,0,"));
        assert!(!dir.join("custody.json").exists());
        assert!(
            timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err()
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_cleanup_still_checks_each_selected_interface() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    for bad in [false, true] {
        timeout(WAIT, async {
            let home = tempfile::tempdir().unwrap();
            let mut fleet = Fleet::new(vec![
                Member::new(launch(home.path()).await),
                Member::new(launch(home.path()).await),
            ]);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = settings(s3_input(&listener));
            let path = home.path().join("empty.csv");
            fs::write(&path, "").unwrap();
            config
                .merge(&json!({
                    "load-op-type":"delete","load-op-limit-count":0,"item-input-file":path,
                    "load-step-node-addrs":["next"], "storage-net-interfaces":["lo"],
                    "storage-net-nodeInterfaces-entry":"none",
                    "storage-net-nodeInterfaces-next":if bad {"no-such-nic"} else {"lo"}
                }))
                .unwrap();
            let cancel = Arc::new(AtomicBool::new(false));
            let publish: spt_api::Publisher = Arc::new(|_| {});
            let step = Resolved::ordinary(config.clone());
            let (inputs, mut collection) = DistributedStep::validate(&step, home.path())
                .unwrap()
                .prepare(&spt_bin::build(), &cancel)
                .unwrap();
            let result = collection
                .observe(&mut fleet, inputs, cancel, &Default::default(), &publish)
                .await;
            fleet.close().await.unwrap();
            if bad {
                // The worker says what is wrong.
                let reason = result.err().unwrap();
                assert!(reason.starts_with("NIC Set rejected (entry_unresolved)"));
                assert!(reason.contains("(worker next:"), "{reason}");
            } else {
                let result = result.unwrap();
                collection
                    .finish(
                        result.receipts,
                        result.started,
                        &publish,
                        &AtomicBool::new(false),
                    )
                    .unwrap();
            }
            let dir = home.path().join("log/create");
            assert!(!dir.join("nic.paths.node-000.csv").exists());
            let rows = fs::read_to_string(dir.join("nic.paths.node-001.csv")).unwrap();
            assert!(
                rows.lines()
                    .skip(1)
                    .all(|s| s.starts_with("2,73,create,1,"))
            );
            assert_eq!(rows.contains(",path,lo,"), !bad);
            assert_eq!(rows.contains(",false,0,"), bad);
            assert!(
                timeout(Duration::from_millis(50), listener.accept())
                    .await
                    .is_err()
            );
        })
        .await
        .unwrap();
    }
}
