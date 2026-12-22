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
