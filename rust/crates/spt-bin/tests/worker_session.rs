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
    Steps,
    Storage,
    Terminate,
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
            End::Storage => {
                storage(&mut controller).await;
                controller.cancel().await.unwrap();
            }
            End::Steps => {
                transfer(&mut controller).await;
                controller.cancel().await.unwrap();
            }
            End::Terminate => {
                let mut input = sample("create", 10000);
                input.loads[0]
                    .config
                    .merge(&serde_json::json!({"load-op-limit-rate":10}))
                    .unwrap();
                start(&mut controller, 1, input).await;
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert_eq!(controller.poll(1).await.unwrap(), Phase::Running);
                rustix::process::kill_process(
                    rustix::process::Pid::from_raw(pid as i32).unwrap(),
                    rustix::process::Signal::TERM,
                )
                .unwrap();
            }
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
        Some(if matches!(end, End::Cancel | End::Steps | End::Storage) {
            0
        } else {
            1
        })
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

use spt_cluster::session::{Artifact, LoadInput, Phase, StepInput};
use std::sync::atomic::AtomicBool;

/// A step with one load.
fn only(load: LoadInput) -> StepInput {
    StepInput {
        kind: spt_core::StepKind::Ordinary,
        loads: vec![load],
        taken: 0,
    }
}

/// The settings of its load.
fn settings(mut step: StepInput) -> spt_config::Config {
    step.loads.remove(0).config
}

fn sample(operation: &str, count: u64) -> StepInput {
    let mut config = spt_config::Config::load().unwrap();
    config
        .merge(&serde_json::json!({
            "storage-driver-type":"dummy-mock","storage-driver-limit-concurrency":1,
            "load-step-id":operation,"load-op-type":operation,"run-id":73,
            "item-naming-type":"serial","item-naming-seed":7,"item-data-size":"1KiB",
            "load-op-limit-count": count,"load-op-recycle-mode":false,
            "storage-auth-secret":"private-marker",
        }))
        .unwrap();
    only(LoadInput {
        output: operation == "create",
        ..LoadInput::new(config.for_participant(&[]))
    })
}

async fn wait(client: &mut Controller, step: u64, pending: Phase, expected: Phase) {
    timeout(WAIT, async {
        loop {
            let phase = client.poll(step).await.unwrap();
            if phase != pending {
                assert_eq!(phase, expected);
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap()
}

async fn start(client: &mut Controller, step: u64, input: StepInput) {
    client.prepare(step, input).await.unwrap();
    wait(client, step, Phase::Preparing, Phase::Prepared).await;
    client.heartbeat().await.unwrap();
    client.start(step).await.unwrap();
}

async fn transfer(client: &mut Controller) {
    let mut items = None;
    for (step, op) in [(1, "create"), (2, "read"), (3, "delete")] {
        let mut input = sample(op, 1200);
        let load = &mut input.loads[0];
        if let Some(file) = &items {
            let plan = spt_cluster::LinearPlan::new(&load.config).unwrap();
            load.inventory = plan
                .scatter(
                    std::fs::File::try_clone(file).unwrap(),
                    &AtomicBool::new(false),
                )
                .unwrap()
                .pop();
        }
        start(client, step, input).await;
        wait(client, step, Phase::Running, Phase::Succeeded).await;
        let custody = client
            .fetch(step, Artifact::Custody, 4096)
            .await
            .unwrap()
            .unwrap();
        let counts: serde_json::Value = serde_json::from_reader(custody).unwrap();
        assert_eq!(counts["accepted"], 1200);
        assert_eq!(counts["terminally_reconciled"], true);
        let row = client
            .fetch(step, Artifact::Terminal, 65536)
            .await
            .unwrap()
            .unwrap();
        let row: serde_json::Value = serde_json::from_reader(row).unwrap();
        assert_eq!(row["state"], "COMPLETED");
        assert_eq!(row["operations"]["success_count"], 1200);
        assert!(!row.to_string().contains("private-marker"));
        let output = client.fetch(step, Artifact::Items, 1 << 20).await.unwrap();
        if step == 1 {
            let file = output.unwrap();
            assert!(file.metadata().unwrap().len() > 12 * 1024);
            items = Some(file);
        } else {
            assert!(output.is_none());
        }
        client.release(step).await.unwrap();
    }
    let mut idle = sample("delete", 0);
    let load = &mut idle.loads[0];
    let plan = spt_cluster::LinearPlan::new(&load.config).unwrap();
    load.inventory = plan
        .scatter(tempfile::tempfile().unwrap(), &AtomicBool::new(false))
        .unwrap()
        .pop();
    start(client, 4, idle).await;
    wait(client, 4, Phase::Running, Phase::Succeeded).await;
    let counts: serde_json::Value = serde_json::from_reader(
        client
            .fetch(4, Artifact::Custody, 4096)
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(counts["stop"], "Idle");
    assert_eq!(counts["selected"], 0);
    client.release(4).await.unwrap();
    let mut bad = sample("read", 1);
    bad.loads[0]
        .config
        .merge(&serde_json::json!({"storage-driver-threads":257}))
        .unwrap();
    client.prepare(5, bad).await.unwrap();
    wait(client, 5, Phase::Preparing, Phase::Failed).await;
}

#[tokio::test]
async fn authenticated_worker_preserves_items_and_custody_across_steps() {
    exercise(End::Steps, None).await;
}

#[tokio::test]
async fn operator_termination_stops_running_worker() {
    exercise(End::Terminate, None).await;
}

#[tokio::test]
async fn worker_waits_for_start_and_returns_only_successful_writes() {
    exercise(End::Storage, None).await;
}

async fn storage(client: &mut Controller) {
    use std::io::Read;
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut input = sample("create", 2);
    input.loads[0]
        .config
        .merge(&serde_json::json!({
            "storage-driver-type":"s3","storage-auth-uid":"fixture",
            "storage-net-node-addrs":["127.0.0.1"],
            "storage-net-node-port":listener.local_addr().unwrap().port(),
            "item-output-path":"/bucket",
        }))
        .unwrap();
    client.prepare(1, input).await.unwrap();
    wait(client, 1, Phase::Preparing, Phase::Prepared).await;
    assert!(
        timeout(Duration::from_millis(75), listener.accept())
            .await
            .is_err()
    );
    client.start(1).await.unwrap();
    timeout(WAIT, async {
        for (method,status) in [("HEAD",200),("PUT",200),("PUT",503)] {
            let (stream,_)=listener.accept().await.unwrap();
            let mut reader=BufReader::new(stream);
            let mut line=String::new();
            reader.read_line(&mut line).await.unwrap();
            assert!(line.starts_with(&format!("{method} /bucket")));
            let mut signed=false;
            loop {
                line.clear();
                assert!(reader.read_line(&mut line).await.unwrap()>0);
                if line=="\r\n" {break;}
                signed |= line.to_ascii_lowercase().starts_with("authorization:");
            }
            assert!(signed);
            if method=="PUT" {reader.read_exact(&mut [0;1024]).await.unwrap();}
            reader.into_inner().write_all(format!("HTTP/1.1 {status} fixture\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        }
    }).await.unwrap();
    wait(client, 1, Phase::Running, Phase::Succeeded).await;
    let custody = client
        .fetch(1, Artifact::Custody, 4096)
        .await
        .unwrap()
        .unwrap();
    let counts: serde_json::Value = serde_json::from_reader(custody).unwrap();
    assert_eq!(counts["accepted"], 1);
    assert_eq!(counts["failed"], 1);
    assert_eq!(counts["terminally_reconciled"], true);
    let mut items = String::new();
    client
        .fetch(1, Artifact::Items, 4096)
        .await
        .unwrap()
        .unwrap()
        .read_to_string(&mut items)
        .unwrap();
    assert_eq!(items.lines().count(), 1);
    assert!(items.starts_with("/bucket/"));
    let mut errors = String::new();
    client
        .fetch(1, Artifact::Errors, 4096)
        .await
        .unwrap()
        .unwrap()
        .read_to_string(&mut errors)
        .unwrap();
    assert!(errors.contains("HTTP 503"));
    assert!(!errors.contains("private-marker"));
    client.release(1).await.unwrap();
}

#[path = "worker_session/fleet.rs"]
mod fleet;
