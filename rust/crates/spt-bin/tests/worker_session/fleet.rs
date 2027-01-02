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

    async fn close(mut self, budget: Duration) -> Result<(), &'static str> {
        // A lost control session still owns a running process. Give it EOF
        // and time to remove its workspace before kill_on_drop can fire.
        let acknowledged = self.control.cancel().await;
        drop(self.child.stdin.take());
        let status = timeout(budget, self.child.wait())
            .await
            .map_err(|_| "worker exit timed out")?
            .map_err(|_| "worker wait failed")?;
        acknowledged?;
        if status.success() {
            Ok(())
        } else {
            Err("unclean worker exit")
        }
    }
}

fn private_session(pid: u32) -> std::path::PathBuf {
    let root = fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .find_map(|path| {
            let step = path.parent()?;
            let name = step.file_name()?.to_str()?;
            // Nobody can replace the finished objects, which have no name.
            assert!(!path.ends_with("items.csv"));
            name.starts_with("spt-step-").then(|| step.to_owned())
        })
        .unwrap();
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
    session.to_owned()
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
            let mut base = settings(sample(operation, if create { 3001 } else { 0 }));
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
                .map(|i| {
                    only(LoadInput {
                        inventory: shards.next(),
                        output: create,
                        ..LoadInput::new(plan.slice(i).unwrap())
                    })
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
            let config = spt_metrics::native::MetricsConfig::parse(base.values()).unwrap();
            let metrics = spt_metrics::native::FleetRows::of_step(&config, operation, &[op], 1)
                .aggregate(started, contributions)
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
    input.loads[0]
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
        input.loads[0].config.merge(&serde_json::json!({"storage-targetBucket-provision":false})).unwrap();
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
        assert!(errors.contains("target bucket \"bucket\" does not exist"));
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
        input.loads[0]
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
        let session = private_session(pid);
        let exit = worker.close(Duration::from_secs(40)).await;
        assert!(!session.exists());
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
        input.loads[0]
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
    use spt_bin::{Resolved, distributed::DistributedStep};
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
            let mut config = settings(sample(op, n));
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
            let step = Resolved::ordinary(config.clone());
            let plan = DistributedStep::validate(&step, home.path()).unwrap();
            let (inputs, collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();
            for input in &inputs {
                let wire =
                    String::from_utf8(input.loads[0].config.encode_participant().unwrap()).unwrap();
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
            let outcome = collection.finish(results, started, &publish, &AtomicBool::new(false));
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
    use spt_bin::{Resolved, distributed::DistributedStep};
    use std::time::SystemTime;
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(WAIT, async {
        let home = tempfile::tempdir().unwrap();
        let mut fleet = Fleet::new(vec![Member::new(launch(home.path()).await)]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut base = settings(s3_input(&listener));
        let dest = home.path().join("handoff.csv");
        base.merge(&serde_json::json!({"load-op-wait-limit":1,"item-output-file":dest}))
            .unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let step = Resolved::ordinary(base.clone());
        let plan = DistributedStep::validate(&step, home.path()).unwrap();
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
                .finish(slots.unwrap(), started, &publish, &AtomicBool::new(true))
                .unwrap_err(),
            "run cancelled with unreconciled operations"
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
    use spt_bin::{Resolved, distributed::DistributedStep};
    use std::sync::Mutex;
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
        let mut config = settings(sample("create", 24));
        config
            .merge(&serde_json::json!({
                "load-step-node-addrs":["second"], "load-op-limit-rate":8,
                "output-metrics-average-period":"1s"
            }))
            .unwrap();
        let step = Resolved::ordinary(config.clone());
        let plan = DistributedStep::validate(&step, home.path()).unwrap();
        let (inputs, mut collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();

        let execution = collection
            .observe(&mut fleet, inputs, cancel, &Default::default(), &publish)
            .await
            .unwrap();
        collection
            .finish(
                execution.receipts,
                execution.started,
                &publish,
                &AtomicBool::new(false),
            )
            .unwrap();
        fleet.close().await.unwrap();
        let seen = rows.lock().unwrap();
        let (last, live) = seen.split_last().unwrap();
        assert_eq!(last["terminal"], true);
        assert_eq!(last["operations"]["success_count"], 24);
        let dir = home.path().join("log/create");
        assert!(!dir.join("metrics.node-000.csv").exists());
        assert!(dir.join("metrics.node-001.csv").exists());
        let text = fs::read_to_string(dir.join("metrics.csv")).unwrap();
        let mut rows = text.lines();
        assert_eq!(rows.next(), Some(spt_metrics::METRICS_CSV_HEADER));
        let mut previous = 0.;
        for line in rows {
            let (_, fields) = line.split_once("\",").unwrap();
            let cells: Vec<_> = fields.split(',').collect();
            assert_eq!(cells.len(), 26);
            assert_eq!(&cells[..3], &["CREATE", "1", "2"]);
            let count = cells[5].parse::<u64>().unwrap();
            assert!(
                live.iter()
                    .any(|row| row["partial"] == false
                        && row["operations"]["success_count"] == count)
            );
            assert_eq!(cells[7].parse::<u64>().unwrap(), count * 1024);
            let elapsed = cells[8].parse::<f64>().unwrap();
            assert!(elapsed > previous);
            previous = elapsed;
        }
        assert!(previous > 0.);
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

#[tokio::test]
async fn only_entry_provisions_and_a_peer_bucket_failure_prevents_object_requests() {
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(20), async {
        let home = tempfile::tempdir().unwrap();
        let mut members = Vec::new();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut inputs = vec![];
        for _ in 0..3 {
            members.push(Member::new(launch(home.path()).await));
            inputs.push(s3_input(&listener));
        }
        let mut fleet = Fleet::new(members);
        let run = fleet.run(inputs, Arc::new(AtomicBool::new(false)));
        let target = async {
            for (method, code) in [("HEAD",404), ("PUT",200), ("HEAD",200), ("HEAD",404)] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                assert_eq!(line, format!("{method} /bucket HTTP/1.1\r\n"));
                loop {
                    line.clear();
                    assert!(reader.read_line(&mut line).await.unwrap() > 0);
                    if line == "\r\n" { break; }
                }
                reader.into_inner().write_all(
                    format!("HTTP/1.1 {code} fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()
                ).await.unwrap();
            }
        };
        let (result, ()) = tokio::join!(run, target);
        assert_eq!(result.err(), Some("worker target bucket check failed"));
        fleet.close().await.unwrap();
        assert!(timeout(Duration::from_millis(100), listener.accept()).await.is_err());
    }).await.unwrap();
}

#[tokio::test]
async fn losing_a_running_worker_is_a_failure_even_when_the_survivor_halts() {
    use spt_bin::{Resolved, distributed::DistributedStep};
    use std::sync::Mutex;
    if spt_bin::build().status() != RecordStatus::Complete {
        return;
    }
    timeout(Duration::from_secs(30), async {
        let home = tempfile::tempdir().unwrap();
        let first = launch(home.path()).await;
        let mut second = launch(home.path()).await;
        let pid = second.child.id().unwrap();
        let session = Arc::new(Mutex::new(None));
        let captured = session.clone();
        let pipe = Mutex::new(second.child.stdin.take());
        let mut fleet = Fleet::new(vec![Member::new(first), Member::new(second)]);
        let cancel = Arc::new(AtomicBool::new(false));
        let last = Arc::new(Mutex::new(None));
        let sink = last.clone();
        let publish: spt_api::Publisher = Arc::new(move |row| {
            // Wait for a live measurement from both workers before cutting the pipe.
            if row["partial"] == false {
                let mut input = pipe.lock().unwrap();
                if input.is_some() {
                    *captured.lock().unwrap() = Some(private_session(pid));
                    drop(input.take());
                }
            }
            *sink.lock().unwrap() = Some(row);
        });
        let mut config = settings(sample("create", 1000));
        config
            .merge(&serde_json::json!({
                "load-step-node-addrs":["second"], "load-op-limit-rate":10,
                "item-output-file":home.path().join("survivors.csv")
            }))
            .unwrap();
        let step = Resolved::ordinary(config.clone());
        let plan = DistributedStep::validate(&step, home.path()).unwrap();
        let (inputs, mut collection) = plan.prepare(&spt_bin::build(), &cancel).unwrap();

        let execution = collection
            .observe(&mut fleet, inputs, cancel, &Default::default(), &publish)
            .await
            .unwrap();
        assert!(execution.receipts[0].as_ref().is_ok_and(|r| !r.success));
        assert!(execution.receipts[1].is_err());
        assert_eq!(
            collection
                .finish(
                    execution.receipts,
                    execution.started,
                    &publish,
                    &AtomicBool::new(false)
                )
                .unwrap_err(),
            "incomplete worker evidence"
        );
        assert!(fleet.close().await.is_err());
        let path = session.lock().unwrap().take().unwrap();
        assert!(!path.exists(), "lost worker left {path:?}");
        let row = last.lock().unwrap().take().unwrap();
        assert_eq!(row["partial"], true);
        assert!(row.get("terminal").is_none());
        assert!(
            home.path()
                .join("log/create/custody.node-000.json")
                .exists()
        );
        assert!(!home.path().join("log/create/custody.json").exists());
        assert!(!home.path().join("log/create/metrics.csv").exists());
        assert_eq!(row["state"], "FAILED");
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn bad_fleet_inputs_fail_before_artifacts_or_transfer() {
    use serde_json::json;
    use spt_bin::{Resolved, distributed::DistributedStep};
    use std::fs;
    let home = tempfile::tempdir().unwrap();
    let file = home.path().join("out.csv");
    let mut base = settings(sample("create", 6));
    base.merge(&json!({"load-step-node-addrs":["other"],"item-output-file":file,"item-naming-type":"random","item-naming-seed":42})).unwrap();
    assert!(DistributedStep::validate(&Resolved::ordinary(base.clone()), home.path()).is_err());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut s3 = settings(s3_input(&listener));
    s3.merge(&json!({"item-output-path":"","item-output-file":file}))
        .unwrap();
    assert!(DistributedStep::validate(&Resolved::ordinary(s3.clone()), home.path()).is_err());
    let mut sharded = s3.clone();
    sharded.merge(&json!({"item-naming-shards":4})).unwrap();
    assert!(DistributedStep::validate(&Resolved::ordinary(sharded.clone()), home.path()).is_err());
    sharded
        .merge(&json!({"item-naming-prefix":"bucket/key-"}))
        .unwrap();
    DistributedStep::validate(&Resolved::ordinary(sharded.clone()), home.path()).unwrap();
    sharded
        .merge(&json!({"item-naming-prefix":"","item-output-path":"/bucket"}))
        .unwrap();
    DistributedStep::validate(&Resolved::ordinary(sharded.clone()), home.path()).unwrap();
    let source = home.path().join("source.csv");
    fs::write(&source, "/bucket/valid,0,1024,0/0\nbucketless,0,1024,0/0\n").unwrap();
    s3.merge(&json!({"load-op-type":"read","item-input-file":source,"item-input-path":""}))
        .unwrap();
    let step = Resolved::ordinary(s3.clone());
    let plan = DistributedStep::validate(&step, home.path()).unwrap();
    let build = spt_build_info::EngineBuildInfo {
        revision: "a".repeat(40),
        source_dirty: Some(false),
        ..spt_bin::build()
    };
    assert_eq!(
        plan.prepare(&build, &AtomicBool::new(false))
            .err()
            .as_deref(),
        Some("missing target bucket")
    );
    assert!(!file.exists());
    base.merge(&json!({"item-naming-type":"serial"})).unwrap();
    let mut invalid = build.clone();
    invalid.schema_version = 1;
    assert!(
        DistributedStep::validate(&Resolved::ordinary(base.clone()), home.path())
            .unwrap()
            .prepare(&invalid, &AtomicBool::new(false))
            .is_err()
    );
    assert!(!file.exists());
    fs::write(&file, "preserve").unwrap();
    assert!(
        DistributedStep::validate(&Resolved::ordinary(base.clone()), home.path())
            .unwrap()
            .prepare(&build, &AtomicBool::new(false))
            .is_err()
    );
    assert_eq!(fs::read_to_string(&file).unwrap(), "preserve");
    assert!(!home.path().join("log").exists());
}

#[path = "fleet/nic.rs"]
mod nic;
