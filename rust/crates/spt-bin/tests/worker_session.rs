#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use spt_build_info::RecordStatus;
use spt_cluster::session::{Contact, Controller, LaunchKey};
use std::{fs, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

const SPT: &str = env!("CARGO_BIN_EXE_spt");
const WAIT: Duration = Duration::from_secs(10);

fn launcher(home: &Path) -> Command {
    let mut cmd = Command::new("/usr/bin/setsid");
    cmd.args(["--wait", SPT, "node", "--worker-session"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", home)
        .current_dir(home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    cmd
}

#[tokio::test]
async fn private_mode_rejects_other_routes_before_startup() {
    let home = tempfile::tempdir().unwrap();
    for args in [
        &["engine", "--worker-session"][..],
        &["engine", "--worker-session", "--help"],
        &["node", "--worker-session", "--help"],
        &["node", "--worker-session", "--cgroup-slice", "-h"],
        &["node", "--api-port=0", "--worker-session"],
        &["node", "--worker-session", "--api-port=0"],
        &["node", "--worker-session", "--log-dir", "results"],
        &["node", "--worker-session", "--run-scenario=missing.js"],
        &[
            "node",
            "--worker-session",
            "--storage-auth-secret=private-marker",
        ],
        &["node", "--worker-session", "--load-op-limit-count=1"],
        &["node", "--worker-session", "--cgroup-slice=bad"],
        &["node", "--worker-session", "--worker-session"],
        &["node", "--spt-check-scope", "--worker-session"],
        &["node", "--worker-session"],
    ] {
        let output = timeout(
            WAIT,
            Command::new(SPT)
                .env_clear()
                .current_dir(home.path())
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        // Even a valid invocation requires a dedicated session leader.
        let code = if args.len() == 2 && args[0] == "node" {
            1
        } else {
            2
        };
        assert_eq!(output.status.code(), Some(code), "{args:?}");
        assert!(output.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("private-marker"));
    }
    assert!(home.path().read_dir().unwrap().next().is_none());
}

#[tokio::test]
async fn read_write_fifo_cannot_mask_launch_pipe_loss() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("pipe");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .await
            .unwrap()
            .success()
    );
    let fifo = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let output = timeout(WAIT, launcher(home.path()).stdin(fifo).output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("one-way"));
}

#[tokio::test]
async fn invalid_pipes_fail_before_placement() {
    let home = tempfile::tempdir().unwrap();
    let mut cmd = launcher(home.path());
    cmd.arg("--cgroup-slice=system.slice")
        .env("DBUS_SYSTEM_BUS_ADDRESS", "unix:path=/dev/null")
        .stdin(Stdio::null());
    let output = timeout(WAIT, cmd.output()).await.unwrap().unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("one-way"));
}

#[tokio::test]
async fn launch_pipe_cannot_double_as_the_reply_pipe() {
    let home = tempfile::tempdir().unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    let mut cmd = launcher(home.path());
    cmd.stdin(reader).stdout(writer);
    let output = timeout(WAIT, cmd.spawn().unwrap().wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("separate"));
}

#[derive(Clone, Copy)]
enum End {
    Cancel,
    LostPipe,
    InvalidKey,
    Expired,
}

async fn exercise(end: End, slice: Option<&str>) {
    let home = tempfile::tempdir().unwrap();
    let mut cmd = launcher(home.path());
    if let Some(name) = slice {
        // Match the single argument sent by the SSH staging script.
        cmd.arg(format!("--cgroup-slice={name}"));
    }
    let mut child = cmd.spawn().unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut replies = BufReader::new(child.stdout.take().unwrap()).lines();
    let build = spt_bin::build();
    let digest = timeout(WAIT, replies.next_line()).await.unwrap().unwrap();
    if build.status() != RecordStatus::Complete {
        // A source copy with no provenance must fail before key exchange.
        assert!(digest.is_none());
        assert_eq!(
            timeout(WAIT, child.wait()).await.unwrap().unwrap().code(),
            Some(1)
        );
        return;
    }
    let hash = Command::new("sha256sum").arg(SPT).output().await.unwrap();
    assert!(hash.status.success());
    assert_eq!(digest.unwrap().as_bytes(), &hash.stdout[..64]);
    // By the digest reply the launcher must own private descriptors only.
    let pid = child.id().unwrap();
    for fd in 0..=2 {
        let target = fs::read_link(format!("/proc/{pid}/fd/{fd}")).unwrap();
        assert_eq!(target, Path::new("/dev/null"));
    }
    if let Some(name) = slice {
        let path = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap();
        assert!(path.starts_with(&format!("0::/{name}/")) && path.trim_end().ends_with(".scope"));
    }
    if matches!(end, End::InvalidKey) {
        input.write_all(&[0; 32]).await.unwrap();
    } else {
        let key = LaunchKey::send(&mut input).await.unwrap();
        let line = timeout(WAIT, replies.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let (port, cert) = line.split_once(' ').unwrap();
        let contact = Contact {
            port: port.parse().unwrap(),
            certificate_der: hex::decode(cert).unwrap(),
        };
        let mut controller = Controller::open(&contact, key, &build).await.unwrap();
        assert_eq!(controller.build(), &build);
        assert_eq!(controller.lease(), Duration::from_secs(15));
        controller.heartbeat().await.unwrap();
        match end {
            End::Cancel => controller.cancel().await.unwrap(),
            End::LostPipe => drop(input),
            End::Expired => {
                timeout(controller.lease() + WAIT, child.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(controller.heartbeat().await.is_err());
            }
            End::InvalidKey => unreachable!(),
        }
    }
    let output = timeout(WAIT, child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(if matches!(end, End::Cancel) { 0 } else { 1 })
    );
    assert!(replies.next_line().await.unwrap().is_none());
    assert!(output.stderr.is_empty());
    assert!(home.path().read_dir().unwrap().next().is_none());
}

#[tokio::test]
async fn only_authenticated_cancel_exits_successfully() {
    for end in [End::InvalidKey, End::LostPipe, End::Cancel, End::Cancel] {
        exercise(end, None).await;
    }
}

#[tokio::test]
#[ignore = "waits for the full worker lease"]
async fn lost_heartbeat_stops_worker_with_launch_pipe_open() {
    exercise(End::Expired, None).await;
}

#[tokio::test]
#[ignore = "requires permission to start transient system scopes on unified cgroup v2"]
async fn placed_worker_preserves_session_and_pipes() {
    let caller = fs::read_to_string("/proc/self/cgroup").unwrap();
    let name = ["system.slice", "user.slice"]
        .into_iter()
        .find(|name| {
            Path::new("/sys/fs/cgroup").join(name).is_dir()
                && !caller.contains(&format!("0::/{name}/"))
        })
        .unwrap();
    assert_eq!(spt_bin::build().status(), RecordStatus::Complete);
    exercise(End::Cancel, Some(name)).await;
    assert_eq!(fs::read_to_string("/proc/self/cgroup").unwrap(), caller);
}
