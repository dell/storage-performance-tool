use serde_json::json;
use spt_bin::{Scenario, StepError};
use spt_config::Config;
use std::{
    fs,
    net::TcpListener,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[test]
fn rejects_invalid_direct_options_before_binding_or_persisting() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    for option in [
        "--load-step-limit-size=0.1B",
        "--load-step-limit-size=4Q",
        "--item-data-size=-1",
        "--storage-driver-limit-concurrency=0",
        "--storage-driver-threads=257",
        "--load-op-wait-limit=86401",
        "--output-metrics-quantiles=1.1",
        "--load-op-shuffle=true",
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spt"));
        command
            .current_dir(root.path())
            .env_remove("SPT_LOG_DIR")
            .args([
                "engine",
                "--storage-driver-type=s3",
                "--load-op-limit-count=3",
                "--item-output-file=inventory.csv",
                "--item-output-path=/bucket",
                "--storage-net-node-addrs=127.0.0.1",
                option,
            ])
            .arg(format!("--storage-net-node-port={port}"));
        // Invalid options win even over an occupied metrics listener.
        let result = command.arg(format!("--api-port={port}")).output().unwrap();
        assert_eq!(
            result.status.code(),
            Some(2),
            "{option}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn arguments_and_runtime_failures_have_distinct_codes() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("invalid.js"),
        r#"Load.config({"load-step-limit-size":"4Q","load-op-limit-count":1}).run();"#,
    )
    .unwrap();
    for (args, code) in [
        (&["engine", "--run-scenario=invalid.js"][..], 1),
        (&["engine", "--read", "--item-input-file=missing.csv"], 1),
        (
            &[
                "run",
                "mock",
                "-n",
                "1",
                "--engine-override",
                "load.step.limit.size=4Q",
            ],
            2,
        ),
        (
            &[
                "run",
                "mock",
                "-n",
                "1",
                "--engine-override",
                "load.op.wait.limit=90000",
            ],
            2,
        ),
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_spt"))
            .current_dir(root.path())
            .env("SPT_LOG_DIR", root.path())
            .args(args)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(code),
            "{args:?}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(!root.path().join("log").exists());
    }
}

#[test]
fn runner_checks_final_overlay_and_publishes_after_closing_files() {
    let root = tempfile::tempdir().unwrap();
    let step = root.path().join("log/in-process");
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let saved = snapshots.clone();
    let mut runner = Scenario {
        home: root.path().to_owned(),
        trusted: false,
        base: Config::load().unwrap(),
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(move |row| {
            if row["terminal"] == true {
                assert!(step.join("metrics.total.csv").is_file());
                assert!(step.join("custody.json").is_file());
            }
            saved.lock().unwrap().push(row);
        }),
    };
    for overlay in [
        json!({"item-output-file":"escape"}),
        json!({"storage-driver-type":"s3"}),
        json!({"load-step-limit-size":"0.1B"}),
        json!({"output-metrics-quantiles":[1.2]}),
    ] {
        assert!(matches!(
            runner.prepare("Load", &overlay),
            Err(StepError::Configuration(_))
        ));
    }
    assert!(runner.script(r#"Load.config({"load-op-limit-count":3,"load-step-id":"denied","item-output-file":"escape"}).run()"#).is_err());
    assert!(!root.path().join("log").exists());
    assert!(snapshots.lock().unwrap().is_empty());
    runner
        .base
        .merge(
            &json!({"load-op-limit-count":3,"load-step-id":"in-process","item-data-size":"1.5KiB"}),
        )
        .unwrap();
    let prepared = runner.prepare("CreateLoad", &json!({})).unwrap();
    runner.cancel.store(true, Ordering::Relaxed);
    assert!(prepared.execute(&runner.cancel, &runner.publish).is_err());
    assert!(!root.path().join("log").exists());
    runner.cancel.store(false, Ordering::Relaxed);
    runner.step("CreateLoad", &json!({})).unwrap();
    let rows = snapshots.lock().unwrap();
    let row = rows.last().unwrap();
    assert_eq!(row["metrics_schema"], 5);
    assert_eq!(row["test_state"], 2);
    assert_eq!(row["state"], "COMPLETED");
    assert_eq!(row["operations"]["success_count"], 3);
    assert_eq!(row["bandwidth"]["bytes_total"], 4608);
}
