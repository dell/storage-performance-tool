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
        allowed: None,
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
    let started = std::time::Instant::now();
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
    assert!(started.elapsed().as_secs() >= 30, "stopped too early");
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

// Send a step through a separate worker process and the fleet collector.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod fleet {
    use super::*;
    use std::{path::Path, process::Command};

    fn engine(home: &Path, args: &[&str]) -> Option<(bool, Value)> {
        if spt_bin::build().status() != spt_build_info::RecordStatus::Complete {
            return None;
        }
        let result = Command::new(env!("CARGO_BIN_EXE_spt"))
            .current_dir(home)
            .env_clear()
            .env("HOME", home)
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .args(["engine", "--test-hosts=localhost", "--load-step-id=bytes"])
            .args(["--storage-driver-type=dummy-mock", "--log-dir=out"])
            .args(["--storage-driver-limit-concurrency=1"])
            .args(["--load-step-limit-size=4KiB", "--item-data-size=1KiB"])
            .args(args)
            .output()
            .unwrap();
        let file = home.join("out/log/bytes/custody.json");
        let custody = fs::read(&file).unwrap_or_else(|e| panic!("{file:?}: {e} {result:?}"));
        Some((
            result.status.success(),
            serde_json::from_slice(&custody).unwrap(),
        ))
    }

    #[test]
    fn collector_accepts_a_worker_that_reached_its_byte_share() {
        let home = tempfile::tempdir().unwrap();
        let args = ["--load-op-type=create", "--load-op-limit-rate=1000"];
        let Some((ok, custody)) = engine(home.path(), &args) else {
            return;
        };
        assert!(ok);
        assert_eq!(custody["stop"], "ByteLimit");
        assert_eq!(custody["terminally_reconciled"], true);
        assert!(custody["accepted"].as_u64().unwrap() >= 4);
        assert!(home.path().join("out/log/bytes/metrics.total.csv").exists());
    }

    #[test]
    #[ignore = "runs the real 30-second no-progress guard"]
    fn collector_fails_a_stalled_worker_and_keeps_its_counts() {
        let home = tempfile::tempdir().unwrap();
        let csv = home.path().join("items.csv");
        fs::write(&csv, "empty,0,0,0/0\n").unwrap();
        let input = format!("--item-input-file={}", csv.display());
        let args = [
            "--load-op-type=read",
            "--load-op-recycle-mode=true",
            "--load-op-limit-rate=4",
            &input,
        ];
        let Some((ok, custody)) = engine(home.path(), &args) else {
            return;
        };
        assert!(!ok);
        assert_eq!(custody["stop"], "NoByteProgress");
        assert_eq!(custody["terminally_reconciled"], true);
        assert!(custody["accepted"].as_u64().unwrap() > 0);
        let errors = fs::read_to_string(home.path().join("out/log/bytes/errors.log")).unwrap();
        assert!(errors.contains("without byte progress"), "{errors}");
        assert!(!errors.contains("inconsistent"), "{errors}");
    }
}
