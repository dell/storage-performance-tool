use spt_build_info::EngineBuildInfo;
use std::process::{Command, Output};

fn invoke(args: &[&str]) -> Output {
    let cwd = std::env::temp_dir().join(format!(
        "spt-version-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir(&cwd).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_spt"))
        .current_dir(&cwd)
        .args(args)
        .env("SPT_BUILD_REVISION", "runtime-overrides-must-be-ignored")
        .env("S3_SECRET_KEY", "test-marker")
        .output()
        .unwrap();
    // Removing an empty directory fails if version handling created a log or artifact.
    std::fs::remove_dir(cwd).expect("version commands must leave the working directory empty");
    output
}

#[test]
fn version_forms_share_one_build() {
    let output = invoke(&["version", "--json"]);
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let record: EngineBuildInfo = serde_json::from_slice(&output.stdout).unwrap();
    let mut features = vec!["dummy-mock".into(), "fs".into(), "js".into(), "s3".into()];
    if cfg!(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )) {
        features.push("worker-session".into());
    }
    if cfg!(all(
        feature = "rdma",
        target_os = "linux",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    )) {
        features.push("s3-rdma".into());
    }
    if cfg!(feature = "s3-aws") {
        features.push("s3-aws".into());
    }
    if cfg!(feature = "s3-tables") {
        features.push("s3-tables".into());
    }
    assert_eq!(record, EngineBuildInfo::current(features));
    assert_eq!(record.schema_version, 2);
    let expected = format!(
        "spt version: {}\ncommit: {}\nbuilt: {}\n",
        record.version, record.revision, record.build_time
    );
    for arg in ["version", "--version", "-v"] {
        let output = invoke(&[arg]);
        assert!(output.status.success());
        assert_eq!(output.stdout, expected.as_bytes());
        assert!(output.stderr.is_empty());
    }
}

#[test]
fn argument_errors_exit_two_without_starting_a_workload() {
    for args in [
        &["run"][..],
        &["version", "--unknown"],
        &["--version", "run"],
        &[],
    ] {
        let output = invoke(args);
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("test-marker"));
    }
}
