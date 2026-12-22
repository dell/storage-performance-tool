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

    async fn close(mut self) -> Result<(), &'static str> {
        self.control.cancel().await?;
        if self.child.wait().await.unwrap().success() {
            Ok(())
        } else {
            Err("unclean worker exit")
        }
    }
}

async fn launch(home: &Path) -> Member<Worker> {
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
    Member::new(Worker { control, child })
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
            members.push(launch(home.path()).await);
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
            let results = fleet.run(inputs, cancel.clone()).await.unwrap();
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
            assert_eq!(paths.len(), 3001);
        }
        fleet.close().await.unwrap();
        assert!(home.path().read_dir().unwrap().next().is_none());
    })
    .await
    .unwrap();
}
