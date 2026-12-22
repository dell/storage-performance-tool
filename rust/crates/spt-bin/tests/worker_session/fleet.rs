use super::*;
use spt_cluster::{
    LinearPlan,
    fleet::{Fleet, Member, Session},
};
use std::{
    collections::HashSet,
    io::{Read, Seek, Write},
    sync::Arc,
};
use tokio::process::Child;

struct Worker {
    control: Controller,
    child: Child,
}

impl Session for Worker {
    fn control(&mut self) -> &mut Controller {
        &mut self.control
    }

    async fn close(mut self, _: Duration) -> Result<(), &'static str> {
        self.control.cancel().await?;
        if self.child.wait().await.unwrap().success() {
            Ok(())
        } else {
            Err("unclean worker exit")
        }
    }
}

async fn launch(home: &Path) -> Worker {
    let mut child = launcher(home).spawn().unwrap();
    let mut replies = BufReader::new(child.stdout.take().unwrap()).lines();
    let digest = replies.next_line().await.unwrap().unwrap();
    let expected = Command::new("sha256sum").arg(SPT).output().await.unwrap();
    assert_eq!(digest.as_bytes(), &expected.stdout[..64]);
    let key = LaunchKey::send(child.stdin.as_mut().unwrap())
        .await
        .unwrap();
    let contact = replies.next_line().await.unwrap().unwrap();
    let (port, cert) = contact.split_once(' ').unwrap();
    let contact = Contact {
        port: port.parse().unwrap(),
        certificate_der: hex::decode(cert).unwrap(),
    };
    let control = Controller::open(&contact, key, &spt_bin::build())
        .await
        .unwrap();
    Worker { control, child }
}

#[tokio::test]
async fn three_workers_exchange_real_item_lists_and_reconcile_uneven_counts() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(30), async {
        let home = tempfile::tempdir().unwrap();
        let mut members = Vec::new();
        for _ in 0..3 {
            members.push(Member::new(launch(home.path()).await));
        }
        let mut fleet = Fleet::new(members);
        let cancel = Arc::new(AtomicBool::new(false));
        let mut handoff = tempfile::tempfile().unwrap();
        let mut paths = HashSet::new();
        for operation in ["create", "read", "delete"] {
            let create = operation == "create";
            let mut base = sample(operation, if create { 3001 } else { 0 }).config;
            base.merge(&serde_json::json!({"load-step-node-addrs":["second","third"]}))
                .unwrap();
            let plan = LinearPlan::new(&base).unwrap();
            let mut shards = if create {
                Vec::new()
            } else {
                handoff.rewind().unwrap();
                plan.scatter(handoff.try_clone().unwrap(), &cancel).unwrap()
            }
            .into_iter();
            let inputs = (0..3)
                .map(|i| StepInput {
                    config: plan.slice(i).unwrap(),
                    inventory: shards.next(),
                    output: create,
                    precondition: false,
                })
                .collect();
            let started = std::time::SystemTime::now();
            let results = fleet.run(inputs, cancel.clone()).await.unwrap();
            let mut contributions = Vec::new();
            assert_eq!(results.len(), 3);
            for (index, result) in results.into_iter().enumerate() {
                let mut receipt = result.unwrap();
                assert!(receipt.success, "{operation} {index}");
                let counts: serde_json::Value =
                    serde_json::from_reader(receipt.files.remove(&Artifact::Custody).unwrap())
                        .unwrap();
                let share = if create {
                    [1001, 1001, 999]
                } else {
                    [1001, 1000, 1000]
                };
                assert_eq!(counts["accepted"], share[index]);
                assert_eq!(counts["terminally_reconciled"], true);
                let measurement = spt_metrics::native::Measurement::read(
                    receipt.files.remove(&Artifact::Statistics).unwrap(),
                    counts["accepted"].as_u64().unwrap(),
                    counts["failed"].as_u64().unwrap(),
                )
                .unwrap();
                contributions.push((
                    plan.participants()[index].clone(),
                    spt_metrics::native::Contribution::Measured(measurement),
                ));
                let row: serde_json::Value =
                    serde_json::from_reader(receipt.files.remove(&Artifact::Terminal).unwrap())
                        .unwrap();
                assert_eq!(row["operations"]["success_count"], share[index]);
                if create {
                    let mut rows = String::new();
                    receipt
                        .files
                        .remove(&Artifact::Items)
                        .unwrap()
                        .read_to_string(&mut rows)
                        .unwrap();
                    for line in rows.lines() {
                        assert!(paths.insert(line.split_once(',').unwrap().0.to_owned()));
                    }
                    handoff.write_all(rows.as_bytes()).unwrap();
                }
            }
            let op = match operation {
                "create" => spt_core::OpType::Create,
                "read" => spt_core::OpType::Read,
                _ => spt_core::OpType::Delete,
            };
            let metrics = spt_metrics::native::MetricsConfig::parse(base.values())
                .unwrap()
                .aggregate(operation, op, 1, started, contributions)
                .unwrap();
            let row = metrics.json();
            assert_eq!(
                row["contributors_present"],
                serde_json::json!(plan.participants())
            );
            assert_eq!(row["operations"]["success_count"], 3001);
            assert_eq!(row["partial"], false);
            assert_eq!(row["terminal"], true);
            assert_eq!(paths.len(), 3001);
        }
        fleet.close().await.unwrap();
        assert!(home.path().read_dir().unwrap().next().is_none());
    })
    .await
    .unwrap();
}

fn s3_input(listener: &tokio::net::TcpListener) -> StepInput {
    let mut input = sample("create", 1);
    input
        .config
        .merge(&serde_json::json!({
            "storage-driver-type":"s3", "storage-auth-uid":"fixture",
            "storage-net-node-addrs":["127.0.0.1"],
            "storage-net-node-port":listener.local_addr().unwrap().port(),
            "storage-net-timeoutMilliSec":60000, "item-output-path":"/bucket",
        }))
        .unwrap();
    input
}

#[tokio::test]
async fn missing_bucket_keeps_safe_setup_evidence() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(WAIT, async {
        let home = tempfile::tempdir().unwrap();
        let mut worker = launch(home.path()).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut input = s3_input(&listener);
        input.config.merge(&serde_json::json!({"storage-targetBucket-provision":false})).unwrap();
        start(&mut worker.control, 1, input).await;
        let (stream, _) = listener.accept().await.unwrap();
        let mut request = BufReader::new(stream);
        let mut line = String::new();
        loop {
            line.clear();
            assert!(request.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" { break; }
        }
        request.into_inner().write_all(b"HTTP/1.1 404 private-peer-marker\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        let control = &mut worker.control;
        wait(control, 1, Phase::Running, Phase::Failed).await;
        let mut errors = String::new();
        control.fetch(1, Artifact::Errors, 4096).await.unwrap().unwrap().read_to_string(&mut errors).unwrap();
        assert!(errors.contains("Target bucket does not exist"));
        assert!(!errors.contains("private"));
        assert!(control.fetch(1, Artifact::Custody, 4096).await.unwrap().is_none());
        control.release(1).await.unwrap();
        worker.close(WAIT).await.unwrap();
    }).await.unwrap();
}

async fn stalled_put(worker: &mut Worker, wait: Option<u64>) -> tokio::net::TcpStream {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut input = s3_input(&listener);
    if let Some(seconds) = wait {
        input
            .config
            .merge(&serde_json::json!({"load-op-wait-limit":seconds}))
            .unwrap();
    }
    start(&mut worker.control, 1, input).await;
    hold_put(&listener).await
}

async fn hold_put(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt;
    for method in ["HEAD", "PUT"] {
        let (stream, _) = listener.accept().await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(line.starts_with(&format!("{method} /bucket")));
        loop {
            line.clear();
            assert!(reader.read_line(&mut line).await.unwrap() > 0);
            if line == "\r\n" {
                break;
            }
        }
        if method == "PUT" {
            reader.read_exact(&mut [0; 1024]).await.unwrap();
            return reader.into_inner();
        }
        reader
            .into_inner()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    }
    unreachable!()
}

#[tokio::test]
#[ignore = "waits for the default 30 second engine drain"]
async fn stalled_put_allows_cancel_to_drain_and_remove_private_files() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(48), async {
        let home = tempfile::tempdir().unwrap();
        let mut worker = launch(home.path()).await;
        let _pending = stalled_put(&mut worker, None).await;
        let pid = worker.child.id().unwrap();
        let items = fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
            .find(|path| path.ends_with("items.csv"))
            .unwrap();
        let root = items.parent().unwrap();
        assert!(root.starts_with("/tmp"));
        let session = root.parent().unwrap();
        assert!(
            session
                .file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("spt-session-")
        );
        let exit = worker.close(Duration::from_secs(40)).await;
        assert!(!session.exists());
        assert!(
            !root.exists(),
            "step directory survived {exit:?} at {root:?}"
        );
        exit.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn halted_stalled_put_returns_unresolved_custody() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(WAIT, async {
        let home = tempfile::tempdir().unwrap();
        let mut worker = launch(home.path()).await;
        let _pending = stalled_put(&mut worker, Some(1)).await;
        let control = &mut worker.control;
        control.halt(1).await.unwrap();
        wait(control, 1, Phase::Running, Phase::Failed).await;
        let file = control
            .fetch(1, Artifact::Custody, 4096)
            .await
            .unwrap()
            .unwrap();
        let counts: serde_json::Value = serde_json::from_reader(file).unwrap();
        assert_eq!(counts["unresolved"], 1, "{counts}");
        assert_eq!(counts["accepted"], 0);
        assert_eq!(
            control
                .fetch(1, Artifact::Items, 4096)
                .await
                .unwrap()
                .unwrap()
                .metadata()
                .unwrap()
                .len(),
            0
        );
        control.release(1).await.unwrap();
        worker.close(WAIT).await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "exercises a 40 second engine drain through the fleet coordinator"]
async fn halt_keeps_evidence_past_the_default_exit_timeout() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(60), async {
        let home = tempfile::tempdir().unwrap();
        let mut fleet = Fleet::new(vec![Member::new(launch(home.path()).await)]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut input = s3_input(&listener);
        input
            .config
            .merge(&serde_json::json!({"load-op-wait-limit":40}))
            .unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let (slots, _socket) = tokio::join!(fleet.run(vec![input], cancel.clone()), async {
            let pending = hold_put(&listener).await;
            cancel.store(true, std::sync::atomic::Ordering::Release);
            pending
        });
        let mut receipt = slots.unwrap().pop().unwrap().unwrap();
        assert!(!receipt.success);
        let counts: serde_json::Value =
            serde_json::from_reader(receipt.files.remove(&Artifact::Custody).unwrap()).unwrap();
        assert_eq!(counts["unresolved"], 1, "{counts}");
        assert_eq!(counts["accepted"], 0);
        fleet.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn verified_receipts_create_complete_or_partial_results_in_plan_order() {
    use spt_bin::distributed::DistributedStep;
    use std::sync::Mutex;
    use std::time::SystemTime;
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(30), async {
        let home = tempfile::tempdir().unwrap();
        let mut members = Vec::new();
        for _ in 0..3 {
            members.push(Member::new(launch(home.path()).await));
        }
        let mut fleet = Fleet::new(members);
        let cancel = Arc::new(AtomicBool::new(false));
        let published = Arc::new(Mutex::new(Vec::new()));
        let sink = published.clone();
        let publish: spt_api::Publisher = Arc::new(move |row| sink.lock().unwrap().push(row));
        let items = home.path().join("items.csv");
        for test in [
            "all",
            "idle",
            "missing",
            "all-lost",
            "bad-count",
            "bad-build",
            "bad-measurement",
            "bad-events",
            "bad-lifecycle",
            "short-list",
            "cleanup",
        ] {
            let (op, n) = match test {
                "idle" => ("read", 0),
                "cleanup" => ("delete", 0),
                _ => ("create", 31),
            };
            let mut config = sample(op, n).config;
            config
                .merge(
                    &serde_json::json!({"load-step-node-addrs":["second","third"],
                "load-step-id":test,"run-scenario":"private.js"}),
                )
                .unwrap();
            let dest = home.path().join(format!("{test}.csv"));
            if op == "create" {
                config
                    .merge(&serde_json::json!({"item-output-file":dest}))
                    .unwrap();
            } else {
                if test == "idle" {
                    let rows = fs::read_to_string(home.path().join("all.csv")).unwrap();
                    fs::write(&items, format!("{}\n", rows.lines().next().unwrap())).unwrap();
                } else {
                    fs::write(&items, "").unwrap();
                }
                config
                    .merge(&serde_json::json!({"item-input-file":items}))
                    .unwrap();
            }
            let plan = DistributedStep::validate(&config, home.path(), false).unwrap();
            let (inputs, collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();
            for input in &inputs {
                let wire = String::from_utf8(input.config.encode_participant().unwrap()).unwrap();
                assert!(!wire.contains(home.path().to_str().unwrap()));
                assert!(!wire.contains("private.js"));
            }
            let started = SystemTime::now();
            let mut results = fleet.run(inputs, cancel.clone()).await.unwrap();
            let good = matches!(test, "all" | "idle" | "cleanup");
            if !good {
                if test == "all-lost" {
                    results.fill_with(|| Err("lost"));
                } else if test == "missing" {
                    results[1] = Err("lost");
                } else {
                    let evidence = results[1].as_mut().unwrap();
                    let key = match test {
                        "bad-build" => Artifact::Build,
                        "short-list" => Artifact::Items,
                        "bad-measurement" => Artifact::Statistics,
                        "bad-events" => Artifact::EventLoops,
                        "bad-lifecycle" => Artifact::Lifecycle,
                        _ => Artifact::Custody,
                    };
                    let mut file = tempfile::tempfile().unwrap();
                    if matches!(
                        test,
                        "bad-count" | "bad-measurement" | "bad-events" | "bad-build"
                    ) {
                        let mut row: serde_json::Value =
                            serde_json::from_reader(evidence.files.remove(&key).unwrap()).unwrap();
                        match test {
                            "bad-measurement" => row["step"] = serde_json::json!("other"),
                            "bad-events" => row["hardware_threads"] = serde_json::json!(0),
                            "bad-build" => {
                                row["build_time"] = serde_json::json!("2000-01-01T00:00:00Z")
                            }
                            _ => row["selected"] = serde_json::json!(u64::MAX),
                        }
                        serde_json::to_writer(&mut file, &row).unwrap();
                        file.rewind().unwrap();
                    }
                    evidence.files.insert(key, file);
                }
            }
            let outcome = collection.finish(results, started, &publish, false);
            assert_eq!(outcome.is_ok(), good, "{test}: {outcome:?}");
            let dir = home.path().join("log").join(test);
            if test == "all-lost" {
                assert!(published.lock().unwrap().is_empty());
                assert!(!dir.join("custody.json").exists());
                assert!(!dir.join("metrics.total.csv").exists());
                assert_eq!(fs::metadata(dest).unwrap().len(), 0);
                continue;
            }
            let row = published.lock().unwrap().pop().unwrap();
            assert_eq!(row["partial"], !good);
            assert_eq!(row.get("terminal").is_some(), good);
            assert_eq!(dir.join("operation.lifecycle.csv").exists(), good);
            assert_eq!(dir.join("custody.json").exists(), good);
            assert_eq!(dir.join("metrics.total.csv").exists(), good);
            assert_eq!(dir.join("operation.lifecycle.node-001.csv").exists(), good);
            assert!(
                !fs::read_to_string(dir.join("config.yaml"))
                    .unwrap()
                    .contains("private-marker")
            );
            if good {
                let counts: serde_json::Value =
                    serde_json::from_reader(fs::File::open(dir.join("custody.json")).unwrap())
                        .unwrap();
                assert_eq!(counts["terminally_reconciled"], true);
                let rows = fs::read_to_string(dir.join("operation.lifecycle.csv")).unwrap();
                assert_eq!(rows.lines().count(), 4);
                for (i, row) in rows.lines().skip(1).enumerate() {
                    assert_eq!(row.split(',').nth(3).unwrap(), i.to_string());
                }
                let total = match test {
                    "all" => 31,
                    "idle" => 1,
                    _ => 0,
                };
                assert_eq!(counts["accepted"], total);
                assert_eq!(row["operations"]["success_count"], total);
            }
            if op == "create" {
                assert_eq!(
                    fs::read_to_string(dest).unwrap().lines().count(),
                    if good { 31 } else { 20 }
                );
            }
        }
        fleet.close().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn verified_receipts_preserve_unresolved_custody_on_halt() {
    use spt_bin::distributed::DistributedStep;
    use std::time::SystemTime;
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(WAIT, async {
        let home = tempfile::tempdir().unwrap();
        let mut fleet = Fleet::new(vec![Member::new(launch(home.path()).await)]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut base = s3_input(&listener).config;
        let dest = home.path().join("handoff.csv");
        base.merge(&serde_json::json!({"load-op-wait-limit":1,"item-output-file":dest}))
            .unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let plan = DistributedStep::validate(&base, home.path(), false).unwrap();
        let (inputs, collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();
        let started = SystemTime::now();
        let (slots, _socket) = tokio::join!(fleet.run(inputs, cancel.clone()), async {
            let pending = hold_put(&listener).await;
            cancel.store(true, std::sync::atomic::Ordering::Release);
            pending
        });
        let publish: spt_api::Publisher = Arc::new(|row| {
            assert_eq!(row["state"], "STOPPED");
            assert_eq!(row["partial"], false);
        });
        assert_eq!(
            collection
                .finish(slots.unwrap(), started, &publish, true)
                .unwrap_err(),
            "run cancelled"
        );
        let dir = home.path().join("log/create");
        let counts: serde_json::Value =
            serde_json::from_reader(fs::File::open(dir.join("custody.json")).unwrap()).unwrap();
        assert_eq!(counts["unresolved"], 1);
        assert_eq!(counts["terminally_reconciled"], false);
        assert_eq!(fs::metadata(dest).unwrap().len(), 0);
        assert!(dir.join("event.loops.node-000.json").is_file());
        fleet.close().await.unwrap();
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn progress_precedes_verified_receipts_on_real_workers() {
    use spt_bin::distributed::DistributedStep;
    use std::{sync::Mutex, time::SystemTime};
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(30), async {
        let home = tempfile::tempdir().unwrap();
        let mut fleet = Fleet::new(vec![
            Member::new(launch(home.path()).await),
            Member::new(launch(home.path()).await),
        ]);
        let cancel = Arc::new(AtomicBool::new(false));
        let rows = Arc::new(Mutex::new(Vec::new()));
        let sink = rows.clone();
        let publish: spt_api::Publisher = Arc::new(move |row| sink.lock().unwrap().push(row));
        let mut config = sample("create", 24).config;
        config
            .merge(&serde_json::json!({
                "load-step-node-addrs":["second"], "load-op-limit-rate":8
            }))
            .unwrap();
        let plan = DistributedStep::validate(&config, home.path(), false).unwrap();
        let (inputs, collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();
        let start = SystemTime::now();
        let receipts = collection
            .observe(&mut fleet, inputs, cancel, &publish)
            .await
            .unwrap();
        collection.finish(receipts, start, &publish, false).unwrap();
        fleet.close().await.unwrap();
        let seen = rows.lock().unwrap();
        let (last, live) = seen.split_last().unwrap();
        assert_eq!(last["terminal"], true);
        assert_eq!(last["operations"]["success_count"], 24);
        assert!(live.iter().any(|row| row["partial"] == false
            && (1..24).contains(&row["operations"]["success_count"].as_u64().unwrap())));
        for row in live {
            assert!(row.get("terminal").is_none());
            assert_eq!(row["nodes_count"], 2);
            assert_eq!(row["step_id"], "create");
            assert_eq!(row["scope"], "fleet");
            assert!(!row.to_string().contains("private-marker"));
        }
    })
    .await
    .unwrap();
}
