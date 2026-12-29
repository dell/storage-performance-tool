#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use std::{fs, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpSocket},
    process::Command,
    time::timeout,
};

fn command(root: &std::path::Path, endpoints: &str, permits: &str, count: &str) -> Command {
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
            "lo",
            "-e",
            endpoints,
            "-b",
            "fixture",
            "-t",
            permits,
            "-n",
            count,
            "-o",
            "1KiB",
            "--log-dir",
            "out",
            "--engine-override",
            "load.op.limit.fail.count=10",
        ])
        .kill_on_drop(true);
    cmd
}

#[tokio::test]
async fn blocked_connects_do_not_burn_the_failure_budget() {
    for permits in ["1", "2", "16"] {
        let root = tempfile::tempdir().unwrap();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Reserve a port without listening, so every real connect is refused.
        let refused = TcpSocket::new_v4().unwrap();
        refused.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let endpoints = format!(
            "http://{},http://{}",
            server.local_addr().unwrap(),
            refused.local_addr().unwrap()
        );
        let mut cmd = command(root.path(), &endpoints, permits, "100");
        let mut writes = 0;
        let result = timeout(Duration::from_secs(10),async {
            let child=cmd.output();
            tokio::pin!(child);
            loop {
                tokio::select! {
                    output=&mut child=>break output.unwrap(),
                    socket=server.accept()=>{
                        let mut reader=BufReader::new(socket.unwrap().0);
                        let mut header=String::new();
                        while !header.ends_with("\r\n\r\n") {
                            assert!(reader.read_line(&mut header).await.unwrap()>0);
                        }
                        if header.starts_with("PUT /fixture/") {
                            reader.read_exact(&mut [0;1024]).await.unwrap();
                            writes+=1;
                        } else {
                            assert!(header.starts_with("HEAD /fixture "));
                        }
                        reader.get_mut().write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    }
                }
            }
        }).await.unwrap();
        assert!(result.status.success(), "{result:?}");
        let step = fs::read_dir(root.path().join("out/log"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let custody: serde_json::Value =
            serde_json::from_reader(fs::File::open(step.join("custody.json")).unwrap()).unwrap();
        assert_eq!(custody["stop"], "Exhausted", "{custody}");
        assert_eq!(custody["accepted"], writes);
        assert!((90..100).contains(&writes));
        let paths = fs::read_to_string(step.join("nic.paths.csv")).unwrap();
        let end: Vec<_> = paths.lines().last().unwrap().split(',').collect();
        assert_eq!(end[17], "100");
        assert_eq!(end[18], writes.to_string());
        assert_eq!(end[19], (100 - writes).to_string());
    }
}

#[tokio::test]
async fn a_complete_outage_still_reaches_the_failure_limit() {
    let root = tempfile::tempdir().unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let mut cmd = command(root.path(), &endpoint, "1", "5000");
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(cmd.output(), async {
            let mut reader = BufReader::new(server.accept().await.unwrap().0);
            drop(server);
            let mut header = String::new();
            while !header.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut header).await.unwrap() > 0);
            }
            assert!(header.starts_with("HEAD /fixture "));
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
        })
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap().status.code(), Some(1));
    let dir = fs::read_dir(root.path().join("out/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let custody: serde_json::Value =
        serde_json::from_reader(fs::File::open(dir.join("custody.json")).unwrap()).unwrap();
    assert_eq!(custody["stop"], "FailureLimit");
    assert_eq!(custody["failed"], 11);
    assert_eq!(custody["accepted"], 0);
}
