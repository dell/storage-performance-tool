#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{process::Command, time::timeout};

#[path = "../../spt-orchestrator/tests/support/sshd.rs"]
mod sshd;

const SPT: &str = env!("CARGO_BIN_EXE_spt");

fn verify(dir: &Path) -> Command {
    let mut command = Command::new(SPT);
    command
        .arg("verify")
        .env_clear()
        .current_dir(dir)
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .env("PATH", dir)
        .env("SPT_API_TOKEN", "private-marker")
        .kill_on_drop(true);
    command
}

fn stub(dir: &Path, script: &str) {
    let path = dir.join("ssh");
    fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn check(output: Output, expected: i32) -> String {
    for bytes in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(bytes).contains("private-marker"));
    }
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

async fn run(cmd: &mut Command, expected: i32) -> String {
    check(
        timeout(Duration::from_secs(30), cmd.output())
            .await
            .unwrap()
            .unwrap(),
        expected,
    )
}

// Source archives lack the dirty-state evidence needed for self-staging.
// Exercise the refusal instead of waiting for a worker that must never start.
async fn refused_without_provenance(dir: &Path, cmd: &mut Command) -> bool {
    if spt_bin::build().status() == spt_build_info::RecordStatus::Complete {
        return false;
    }
    stub(dir, "echo contacted > contacted; exit 1");
    let output = timeout(Duration::from_secs(5), cmd.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("complete native controller build record")
    );
    assert!(check(output, 1).is_empty());
    assert!(!dir.join("contacted").exists());
    true
}

#[tokio::test]
async fn invalid_lists_and_options_fail_before_any_launch() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted > contacted; exit 1");
    for flags in [
        &["--test-hosts=first,private-marker:1"][..],
        &["--test-hosts=first,other@FIRST."],
        &["--test-hosts=first,localhost,127.0.0.1"],
        &["--test-hosts=first,localhost,LOCALHOST"],
        &["--test-hosts=first,127.0.0.1,user@LocalHost."],
        &["--test-hosts=first,[::1],localhost."],
        &["--test-hosts=first", "--min-hosts=2"],
        &["--test-hosts=first", "--min-hosts=-1"],
        &["--test-hosts=first", "--cgroup-slice=bad\nprivate-marker"],
        &[
            "--test-hosts=first",
            "--worker-stage-dir=/tmp/../private-marker",
        ],
        &["--test-hosts=first", "--ssh-config=relative"],
        &["--test-hosts=first", "--use-rdma"],
        &["--test-hosts=first", "--interfaces=auto"],
        &["--test-hosts=first", "--force-cleanup"],
    ] {
        assert!(run(verify(dir).args(flags), 2).await.is_empty());
    }
    for key in ["SPT_INTERFACES", "SPT_HOST_INTERFACES", "SPT_RDMA"] {
        assert!(
            run(verify(dir).env("HOSTS", "first").env(key, "1"), 2)
                .await
                .is_empty()
        );
    }
    assert!(!dir.join("contacted").exists());
}

#[tokio::test]
async fn local_verification_needs_no_ssh_and_creates_no_results() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, &mut verify(dir)).await {
        return;
    }
    let output = run(&mut verify(dir), 0).await;
    assert!(output.contains("[local] 127.0.0.1: PASS (current executable)"));
    let alias = run(verify(dir).arg("--test-hosts=user@LocalHost."), 0).await;
    assert!(alias.contains("[local] user@LocalHost.: PASS"));
    assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
}

#[tokio::test]
async fn host_precedence_order_minimum_and_sanitized_failures() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo private-marker >&2; exit 255");
    fs::write(dir.join(".env"), "HOSTS=first\n").unwrap();
    if refused_without_provenance(dir, &mut verify(dir)).await {
        return;
    }
    let failed = run(&mut verify(dir), 1).await;
    assert!(failed.contains("[ssh] first: FAIL (check SSH connectivity"));
    assert!(failed.contains("0/1 passed, 1 required"));
    assert!(!failed.contains("[local]"));
    let mixed = run(
        verify(dir)
            .env("HOSTS", "second,localhost")
            .arg("--min-hosts=1"),
        0,
    )
    .await;
    assert!(
        mixed.find("[ssh] second: FAIL").unwrap() < mixed.find("[local] localhost: PASS").unwrap()
    );
    assert!(mixed.contains("1/2 passed, 1 required"));
    let username = run(verify(dir).arg("--test-hosts=_@fixture"), 1).await;
    assert!(username.contains("[ssh] _@fixture: FAIL (check SSH connectivity"));
    let overridden = run(
        verify(dir)
            .env("HOSTS", "localhost")
            .arg("--test-hosts=a,b,c,d,e"),
        1,
    )
    .await;
    assert!(overridden.contains("0/5 passed, 5 required"));
    assert_eq!(overridden.matches("[ssh]").count(), 5);
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[tokio::test]
async fn interruption_stops_the_owned_ssh_group_and_removes_the_image() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, verify(dir).arg("--test-hosts=fixture")).await {
        return;
    }
    stub(dir, "echo $$ > pid; exec /bin/sleep 60");
    let mut child = verify(dir)
        .arg("--test-hosts=fixture")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = timeout(Duration::from_secs(15), async {
        loop {
            if let Some(pid) = fs::read_to_string(dir.join("pid"))
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
            {
                break pid;
            }
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    use rustix::process::{Pid, Signal, kill_process};
    kill_process(
        Pid::from_raw(child.id().unwrap() as i32).unwrap(),
        Signal::TERM,
    )
    .unwrap();
    let output = timeout(Duration::from_secs(5), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("interrupted"));
    assert!(check(output, 1).is_empty());
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[tokio::test]
#[ignore = "isolated Linux OpenSSH server, ssh-keygen and SFTP"]
async fn loopback_verify_uploads_and_reuses_workers() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, verify(dir).arg("--test-hosts=fixture,localhost")).await {
        return;
    }
    let (mut server, port) = sshd::server(dir, true).await;
    sshd::pin(dir, port);
    let config = dir.join("config");
    let settings = fs::read_to_string(&config)
        .unwrap()
        .replace("Host fixture\n", "Host fixture second\n");
    fs::write(&config, settings).unwrap();
    let stage = dir.join("worker uploads");
    fs::create_dir(&stage).unwrap();
    let command = |hosts: &str| {
        let mut cmd = verify(dir);
        cmd.env("PATH", "/usr/bin:/bin")
            .args(["--test-hosts", hosts, "--ssh-config"])
            .arg(&config)
            .arg("--worker-stage-dir")
            .arg(&stage);
        cmd
    };
    let output = run(&mut command("fixture"), 0).await;
    assert!(output.contains("[ssh] fixture: PASS (uploaded)"));
    assert!(!output.contains("[local]"));
    let output = run(&mut command("second,fixture"), 0).await;
    assert_eq!(output.matches("PASS (uploaded)").count(), 2);
    assert_eq!(fs::read_dir(&stage).unwrap().count(), 0);
    std::os::unix::fs::symlink(SPT, dir.join("bin/spt")).unwrap();
    let output = run(&mut command("fixture,localhost"), 0).await;
    assert!(output.contains("[ssh] fixture: PASS (preinstalled)"));
    assert!(output.contains("[local] localhost: PASS"));
    server.kill().await.unwrap();
}
