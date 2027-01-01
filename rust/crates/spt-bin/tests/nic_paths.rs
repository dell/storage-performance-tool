#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use std::{fs, net::Ipv4Addr, path::Path, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    process::Command,
    time::timeout,
};

fn run(root: &Path, endpoints: &str, selection: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
    cmd.current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("S3_ACCESS_KEY", "example")
        .env("S3_SECRET_KEY", "fixture")
        .args([
            "run",
            "write",
            "--headless",
            "--interfaces",
            selection,
            "--endpoints",
            endpoints,
            "-b",
            "fixture",
            "-t",
            "1",
            "-n",
            "6",
            "-o",
            "1KiB",
            "--log-dir",
            "out",
        ])
        .kill_on_drop(true);
    cmd
}

async fn serve(listener: TcpListener, first: bool) {
    let addr = listener.local_addr().unwrap();
    for i in 0..(3 + usize::from(first)) {
        let (socket, source) = listener.accept().await.unwrap();
        assert_eq!(source.ip(), Ipv4Addr::LOCALHOST);
        let mut stream = BufReader::new(socket);
        let mut header = String::new();
        while !header.ends_with("\r\n\r\n") {
            assert!(stream.read_line(&mut header).await.unwrap() > 0);
        }
        assert!(header.contains(&format!("Host: {addr}\r\n")));
        if first && i == 0 {
            assert!(header.starts_with("HEAD /fixture "));
        } else {
            assert!(header.starts_with("PUT /fixture/"));
            let mut body = [0; 1024];
            stream.read_exact(&mut body).await.unwrap();
            assert_ne!(body, [0; 1024]);
        }
        stream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn inventory_pipe_cannot_block_preparation_before_the_deadline() {
    let root = tempfile::tempdir().unwrap();
    let pipe = root.path().join("items.csv");
    assert!(
        Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .await
            .unwrap()
            .success()
    );
    for distributed in [false, true] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
        cmd.current_dir(root.path())
            .kill_on_drop(true)
            .env_clear()
            .env("HOME", root.path())
            .env("S3_ACCESS_KEY", "example")
            .env("S3_SECRET_KEY", "fixture")
            .args([
                "engine",
                "--storage-driver-type=s3",
                "--storage-net-interfaces=lo",
                "--storage-net-node-addrs=127.0.0.1",
                "--storage-net-node-port=1",
                "--load-op-type=read",
                "--item-input-file=items.csv",
                "--load-op-limit-count=1",
                "--load-step-preparation-timeout=30s",
            ]);
        if distributed {
            cmd.arg("--test-hosts=localhost");
        }
        let out = timeout(Duration::from_secs(10), cmd.output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&out.stderr).contains("items file must be a regular file"));
        assert!(!root.path().join("log").exists());
    }
}

#[tokio::test]
async fn bound_reconnects_rotate_destinations_and_reconcile_the_csv() {
    let root = tempfile::tempdir().unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = a.local_addr().unwrap();
    let second = b.local_addr().unwrap();
    let list = format!("http://{first},http://{second}");
    let mut cmd = run(root.path(), &list, "lo");
    let (result, _, _) = timeout(Duration::from_secs(10), async {
        tokio::join!(cmd.output(), serve(a, true), serve(b, false))
    })
    .await
    .unwrap();
    let output = result.unwrap();
    assert!(output.status.success(), "{output:?}");
    let dir = fs::read_dir(root.path().join("out/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let csv = fs::read_to_string(dir.join("nic.paths.csv")).unwrap();
    let rows: Vec<_> = csv
        .lines()
        .map(|r| r.split(',').collect::<Vec<_>>())
        .collect();
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().all(|r| r.len() == 32));
    for (row, addr) in rows[1..3].iter().zip([first, second]) {
        assert_eq!(&row[5..8], ["path", "lo", "127.0.0.1"]);
        assert_eq!(row[14], addr.to_string());
        assert_eq!(row[16], addr.port().to_string());
        assert_eq!(&row[17..23], ["3", "3", "0", "0", "0", "3072"]);
    }
    assert_eq!((rows[3][5], rows[4][5], rows[5][5]), ("nic", "none", "end"));
    assert_eq!(
        &rows[5][17..25],
        ["6", "6", "0", "0", "0", "6144", "true", ""]
    );
}

#[tokio::test]
async fn invalid_nic_selection_precedes_all_storage_requests() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    for selection in ["lo,lo", "missing-nic", "auto,lo"] {
        let output = timeout(
            Duration::from_secs(5),
            run(root.path(), &endpoint, selection).output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
    }
    assert!(
        timeout(Duration::from_millis(30), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn promoted_entry_uses_its_own_override() {
    use std::os::unix::fs::PermissionsExt;
    if spt_bin::build().status() != spt_build_info::RecordStatus::Complete {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let ssh = root.path().join("ssh");
    fs::write(&ssh, "#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(&ssh, fs::Permissions::from_mode(0o700)).unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let list = format!(
        "http://{},http://{}",
        a.local_addr().unwrap(),
        b.local_addr().unwrap()
    );
    let mut cmd = run(root.path(), &list, "");
    cmd.env("PATH", root.path()).args([
        "--test-hosts",
        "missing,localhost",
        "--min-hosts",
        "1",
        "--host-interfaces",
        "localhost=lo",
    ]);
    let response = timeout(Duration::from_secs(15), async {
        let peers = tokio::spawn(async move { tokio::join!(serve(a, true), serve(b, false)) });
        let result = cmd.output().await.unwrap();
        assert!(result.status.success(), "{result:?}");
        peers.await.unwrap()
    })
    .await;
    response.unwrap();
    let dir = fs::read_dir(root.path().join("out/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let rows = fs::read_to_string(dir.join("nic.paths.node-000.csv")).unwrap();
    assert_eq!(rows.matches(",path,lo,").count(), 2);
    assert!(rows.contains(",6,6,0,0,0,6144,true,"));
}

#[path = "../../spt-orchestrator/tests/support/sshd.rs"]
mod sshd;

#[tokio::test]
#[ignore = "requires unprivileged loopback OpenSSH"]
async fn loopback_mixed_routes_slice_and_collect_bound_worker_paths() {
    if spt_bin::build().status() != spt_build_info::RecordStatus::Complete {
        return;
    }
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let dir = root.path();
    let (mut server, port) = sshd::server(dir, true).await;
    sshd::pin(dir, port);
    let uploads = dir.join("uploads");
    fs::create_dir(&uploads).unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = a.local_addr().unwrap();
    let second = b.local_addr().unwrap();
    let list = format!("http://{first},http://{second}");
    let mut cmd = run(dir, &list, "lo");
    cmd.env("PATH", "/usr/bin:/bin")
        .args([
            "--test-hosts",
            "localhost,fixture",
            "--host-interfaces",
            "localhost=none",
            "--slice-endpoints",
            "--ssh-config",
        ])
        .arg(dir.join("config"))
        .arg("--worker-stage-dir")
        .arg(&uploads);
    let peers = tokio::spawn(async move { tokio::join!(serve(a, true), serve(b, true)) });
    let output = timeout(Duration::from_secs(30), cmd.output())
        .await
        .unwrap()
        .unwrap();
    server.kill().await.unwrap();
    assert!(output.status.success(), "{output:?}");
    timeout(Duration::from_secs(1), peers)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fs::read_dir(&uploads).unwrap().count(), 0);
    let step = fs::read_dir(dir.join("out/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    // Even a step that ends before the first poll must retain a fleet
    // sample alongside the bound participant's verified path evidence.
    let mut periodic = csv::Reader::from_path(step.join("metrics.csv")).unwrap();
    let mut samples = 0;
    for row in periodic.deserialize::<std::collections::HashMap<String, String>>() {
        let row = row.unwrap();
        assert_eq!(row["OpType"], "CREATE");
        assert_eq!(row["NodeCount"], "2");
        assert_eq!(row["CountFail"], "0");
        assert!(row["CountSucc"].parse::<u64>().unwrap() <= 6);
        samples += 1;
    }
    assert!(samples > 0);
    assert!(!step.join("nic.paths.node-000.csv").exists());
    let rows = fs::read_to_string(step.join("nic.paths.node-001.csv")).unwrap();
    assert!(rows.contains(&format!(",{second},127.0.0.1,")));
    assert!(!rows.contains(&format!(",{first},")));
    assert!(rows.contains(",1,0,path,lo,"));
    assert!(rows.contains(",3,3,0,0,0,3072,true,"));
}

#[tokio::test]
async fn local_timeout_covers_target_check_before_object_traffic() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let list = format!("http://{}", listener.local_addr().unwrap());
    let mut cmd = run(root.path(), &list, "lo");
    cmd.args(["--engine-override", "load.step.preparation.timeout=1s"]);
    let (result, _peer) = timeout(Duration::from_secs(5), async {
        tokio::join!(cmd.output(), listener.accept())
    })
    .await
    .unwrap();
    let result = result.unwrap();
    assert_eq!(result.status.code(), Some(1), "{result:?}");
    assert!(String::from_utf8_lossy(&result.stderr).contains(
        "the check of the target buckets took longer than load.step.preparation.timeout"
    ));
    assert!(
        timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
    let dir = fs::read_dir(root.path().join("out/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(
        fs::read_to_string(dir.join("nic.paths.csv"))
            .unwrap()
            .contains(",false,")
    );
    assert!(!dir.join("custody.json").exists());
}
