use std::process::{Command, Output};
fn run(args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_spt"))
        .env_clear()
        .env("HOME", dir.path())
        .env("HOSTS", "unexpected.invalid")
        .current_dir(dir.path())
        .arg("nic-plan")
        .args(args)
        .output()
        .unwrap();
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    out
}

#[test]
fn nic_plan_checks_arguments_before_inspection() {
    assert!(run(&["--help"]).status.success());
    for args in [
        &["--interfaces= "][..],
        &["--interfaces=a", "--interfaces=b"],
        &["--endpoint"],
        &["--endpoint=local:65536"],
        &["--endpoint=https://user:secret@host"],
        &["--test-hosts=localhost"],
        &["--rdma-pool-budget=0"],
        &["--pool-request=secret", "--interfaces=lo"],
        &["--pool-request=e30="],
    ] {
        let out = run(args);
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("secret"));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn inventory_and_both_plan_outcomes_are_json_only() {
    for (args, ok) in [
        (&[][..], None),
        (
            &[
                "--interfaces=127.0.0.1",
                "--endpoint",
                "127.0.0.1:9000",
                "--endpoint=127.0.0.1:9001",
                "--pretty",
            ],
            Some(true),
        ),
        (
            &["--interfaces=auto", "--endpoint=127.0.0.1", "--rdma"],
            Some(false),
        ),
    ] {
        let out = run(args);
        assert!(out.status.success() && out.stderr.is_empty());
        let document: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(document["format"], "spt.nic-plan");
        assert_eq!(document["version"], 1);
        assert_eq!(document["engine"]["revision"], spt_bin::build().revision);
        assert!(document["inventory"]["nics"].is_array());
        assert_eq!(document.get("plan").map(|p| p["ok"].as_bool().unwrap()), ok);
        if ok == Some(true) {
            assert_eq!(
                document["plan"]["groups"][0]["paths"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        }
    }
}

#[cfg(not(target_os = "linux"))]
#[test]
fn inventory_needs_linux() {
    let out = run(&[]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn size_pool_request_on_a_successful_plan_only() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let request = STANDARD.encode(include_bytes!(
        "../../../../test-fixtures/pool-demand/multipart-seed-request.json"
    ));
    for (nic, ok) in [("127.0.0.1", true), ("missing-nic", false)] {
        let out = run(&[
            "--interfaces",
            nic,
            "--endpoint=127.0.0.1:9000",
            "--pool-request",
            &request,
        ]);
        assert!(out.status.success());
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["plan"]["ok"], ok);
        assert_eq!(report.get("poolDemand").is_some(), ok);
        if ok {
            assert_eq!(report["poolDemand"]["peakBytes"], 6_u64 << 30);
            assert_eq!(report["poolDemand"]["steps"][3]["partial"], true);
        }
    }
}
