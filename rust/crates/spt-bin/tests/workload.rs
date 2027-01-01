use serde_json::Value;
use std::{fs, process::Command};

fn binary(home: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
    cmd.current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("SPT_LOG_DIR", home);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    cmd
}

#[test]
fn local_mock_persists_agreeing_results() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let output = binary(home)
        .args([
            "run",
            "mock",
            "--headless",
            "-n",
            "1001",
            "-t",
            "7",
            "-o",
            "4KiB",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let folder = fs::read_dir(home.join("log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let custody: Value =
        serde_json::from_slice(&fs::read(folder.join("custody.json")).unwrap()).unwrap();
    assert_eq!(custody["selected"], 1001);
    assert_eq!(custody["accepted"], 1001);
    assert_eq!(custody["terminally_reconciled"], true);
    let total = fs::read_to_string(folder.join("metrics.total.csv")).unwrap();
    assert!(total.contains(",1001,0,0,4100096,"));
    assert!(folder.join("result.xml").is_file());
}

#[test]
fn scenario_errors_and_output_mask_credentials() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let marker = "unique-secret-marker";
    fs::write(
        home.join("secret.js"),
        r#"
        print(S3_SECRET_KEY);
        Load.config({"load-step-id":"ok","load-op-limit-count":1}).run();
        throw new Error(config.stringVal("storage-auth-secret"));
    "#,
    )
    .unwrap();
    let result = binary(home)
        .args(["engine", "--run-scenario=secret.js"])
        .env("S3_SECRET_KEY", marker)
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(!String::from_utf8_lossy(&result.stdout).contains(marker));
    assert!(!String::from_utf8_lossy(&result.stderr).contains(marker));
    let folder = home.join("log/ok");
    for file in fs::read_dir(folder).unwrap() {
        assert!(
            !fs::read_to_string(file.unwrap().path())
                .unwrap()
                .contains(marker)
        );
    }
}

#[test]
fn node_bind_and_remote_workload_options_fail_closed() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    for args in [
        &["node", "--api-bind", "0.0.0.0", "--api-port", "0"][..],
        &[
            "engine",
            "--load-op-limit-count=1",
            "--load-step-node-addrs=remote.invalid",
        ],
        &[
            "engine",
            "--load-op-limit-count=1",
            "--load-step-id=../outside",
        ],
        &[
            "engine",
            "--load-op-limit-count=1",
            "--storage-driver-type=s3-rdma",
        ],
    ] {
        let output = binary(home).args(args).output().unwrap();
        assert!(!output.status.success());
        assert!(!home.join("log").exists());
    }
}

#[test]
fn protects_existing_evidence_and_refuses_missing_input() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let args = ["engine", "--load-op-limit-count=3", "--load-step-id=prior"];
    assert!(binary(home).args(args).status().unwrap().success());
    let artifact = home.join("log/prior/custody.json");
    let before = fs::read(&artifact).unwrap();
    assert!(!binary(home).args(args).output().unwrap().status.success());
    assert_eq!(fs::read(artifact).unwrap(), before);
    assert!(
        !binary(home)
            .args([
                "engine",
                "--load-step-id=bad",
                "--read",
                "--item-input-file=missing.csv"
            ])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(!home.join("log/bad/metrics.total.csv").exists());
}

#[test]
fn unsupported_workloads_fail_before_creating_steps() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    for option in [
        "--item-output-delay=2",
        "--load-op-limit-fail-rate=true",
        "--load-op-output-duplicates=true",
        "--load-op-recycle-content-update=true",
        "--load-op-wait-finish=false",
        "--output-metrics-threshold=2",
    ] {
        let result = binary(home)
            .args(["engine", "--load-op-limit-count=1", option])
            .output()
            .unwrap();
        assert!(!result.status.success(), "{option}");
        assert!(!home.join("log").exists());
    }
}

#[cfg(not(feature = "s3-aws"))]
#[test]
fn a_driver_that_is_not_part_of_the_build_names_its_feature() {
    let temp = tempfile::tempdir().unwrap();
    let output = binary(temp.path())
        .args(["engine", "--storage-driver-type=s3-aws"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{text}");
    assert!(text.contains("rebuild with --features s3-aws"), "{text}");
}
