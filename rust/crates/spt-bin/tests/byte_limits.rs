use serde_json::{Value, json};
use spt_bin::Scenario;
use spt_config::Config;
use std::{
    fs,
    sync::{Arc, atomic::AtomicBool},
};

fn fixture() -> (tempfile::TempDir, Scenario) {
    let home = tempfile::tempdir().unwrap();
    let mut base = Config::load().unwrap();
    base.merge(
        &json!({"load-step-id":"bytes","load-step-limit-size":"4KiB",
        "storage-driver-type":"dummy-mock","storage-driver-limit-concurrency":1,
        "item-data-size":"1KiB"}),
    )
    .unwrap();
    let scenario = Scenario {
        base,
        home: home.path().to_owned(),
        trusted: true,
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(|_| {}),
    };
    (home, scenario)
}

fn custody(s: &Scenario) -> Value {
    let file = s.home.join("log/bytes/custody.json");
    let totals: Value = serde_json::from_slice(&fs::read(file).unwrap()).unwrap();
    assert_eq!(totals["terminally_reconciled"], true);
    assert_eq!(totals["selected"], totals["accepted"]);
    totals
}

#[test]
fn bodyless_operations_need_an_independent_bound() {
    let (_home, s) = fixture();
    assert!(s.prepare("NoopLoad", &json!({})).is_err());
    assert!(
        s.prepare("CreateLoad", &json!({"item-data-size":"0B"}))
            .is_err()
    );
    assert!(!s.home.join("log").exists());
    s.step("NoopLoad", &json!({"load-op-limit-count":8}))
        .unwrap();
    let result = custody(&s);
    assert_eq!(result["accepted"], 8);
    assert_eq!(result["stop"], "Exhausted");
}

#[test]
fn finite_inventory_exhaustion_is_independent_of_size() {
    let (_home, s) = fixture();
    let csv = s.home.join("items.csv");
    fs::write(&csv, "a,0,1024,0/0\nb,1,512,0/0\n").unwrap();
    s.step("ReadLoad", &json!({"item-input-file":csv})).unwrap();
    let result = custody(&s);
    assert_eq!(result["accepted"], 2);
    assert_eq!(result["stop"], "Exhausted");
}

#[test]
fn paced_recycling_uses_manifest_sizes_instead_of_nominal_size() {
    let (_home, s) = fixture();
    let csv = s.home.join("items.csv");
    fs::write(&csv, "a,0,1024,0/0\nb,1,512,0/0\n").unwrap();
    s.step(
        "ReadLoad",
        &json!({"item-input-file":csv,"load-op-recycle-mode":true,
        "load-op-limit-rate":4,"load-op-limit-count":12}),
    )
    .unwrap();
    let result = custody(&s);
    assert_eq!(result["stop"], "ByteLimit");
    assert!(result["accepted"].as_u64().unwrap() >= 5);
}

#[test]
fn byte_only_create_stops_and_drains_even_with_multiple_shards() {
    let (_home, s) = fixture();
    s.step(
        "CreateLoad",
        &json!({"storage-driver-limit-concurrency":8,"storage-driver-threads":3,
        "load-op-limit-rate":1000}),
    )
    .unwrap();
    let result = custody(&s);
    assert_eq!(result["stop"], "ByteLimit");
    assert!(result["accepted"].as_u64().unwrap() >= 4);
}

#[test]
#[ignore = "runs the real 30-second no-progress guard"]
fn empty_recycled_manifest_fails_but_remains_reconciled() {
    let (_home, mut s) = fixture();
    let (tx, rx) = std::sync::mpsc::channel();
    s.publish = Arc::new(move |row| tx.send(row).unwrap());
    let csv = s.home.join("items.csv");
    fs::write(&csv, "empty,0,0,0/0\n").unwrap();
    let error = s
        .step(
            "ReadLoad",
            &json!({
                "item-input-file":csv,
                "load-op-recycle-mode":true,
                "load-op-limit-rate":4,
            }),
        )
        .unwrap_err();
    assert!(error.contains("without byte progress"));
    assert_eq!(rx.try_iter().last().unwrap()["state"], "FAILED");
    let result = custody(&s);
    let dir = s.home.join("log/bytes");
    assert!(
        fs::read_to_string(dir.join("errors.log"))
            .unwrap()
            .contains(&error)
    );
    for name in [
        "operation.lifecycle.csv",
        "operation.lifecycle.node-000.csv",
    ] {
        let evidence = fs::read_to_string(dir.join(name)).unwrap();
        let mut rows = evidence.lines();
        let col = rows
            .next()
            .unwrap()
            .split(',')
            .position(|x| x == "terminal")
            .unwrap();
        assert_eq!(rows.next().unwrap().split(',').nth(col), Some("true"));
    }
    assert_eq!(result["stop"], "NoByteProgress");
    assert_eq!(result["unresolved"], 0);
}
