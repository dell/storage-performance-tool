use super::*;
use crate::tests::{build, elf, gzip};
use aws_lc_rs::digest::{SHA256, digest};
use rustls::{RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::{fs, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
};
use tokio_rustls::TlsAcceptor;

const URL: &str = "https://github.com/start";
const VERSION: &str = "6.0.0-alpha.0";
const ASSET: &str = "spt-6.0.0-alpha.0-linux-amd64.gz";
const PLATFORM: Platform = Platform::LinuxAmd64;

fn ok(data: &[u8]) -> Vec<u8> {
    let mut response =
        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", data.len()).into_bytes();
    response.extend(data);
    response
}

fn redirect(location: &str) -> Vec<u8> {
    format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n").into_bytes()
}

// All connections go to one disposable loopback listener. Keep the real
// request paths, TLS names, server authentication and redirect handling.
async fn fixture(responses: Vec<Vec<u8>>) -> (Client, JoinHandle<Vec<String>>) {
    let pair = rcgen::generate_simple_self_signed(vec![
        "github.com".into(),
        "release-assets.githubusercontent.com".into(),
    ])
    .unwrap();
    let key = PrivatePkcs8KeyDer::from(pair.signing_key.serialize_der());
    let cert = pair.cert.der().clone();
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let config =
        ServerConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())
            .unwrap();
    let tls = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = Client::new(roots).unwrap();
    client.loopback = Some(listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let mut paths = Vec::new();
        for response in responses {
            let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let Ok(stream) = tls.accept(socket).await else {
                continue;
            };
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            paths.push(line.trim().to_owned());
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                assert!(!line.to_ascii_lowercase().contains("authorization"));
            }
            if response.is_empty() {
                line.clear();
                // Cancelling the client must also close its connection driver.
                let end = timeout(Duration::from_secs(5), stream.read_line(&mut line))
                    .await
                    .unwrap();
                assert!(matches!(end, Ok(0) | Err(_)));
            } else {
                stream.write_all(&response).await.unwrap();
                let _ = stream.shutdown().await;
            }
        }
        paths
    });
    (client, server)
}

fn checksums(data: &[u8]) -> String {
    format!("{}  {ASSET}\n", hex::encode(digest(&SHA256, data)))
}

async fn fetch(client: &Client, dir: &Path) -> Result<Payload> {
    timeout(
        Duration::from_secs(10),
        acquire(client, PLATFORM, VERSION, ASSET, Some(dir.to_owned())),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn checksums_are_fresh_even_when_the_archive_is_cached() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = elf(62);
    let archive = gzip(&bytes);
    let sums = checksums(&archive);
    let location = "https://release-assets.githubusercontent.com/object?signature=fixture";
    let (client, server) = fixture(vec![
        ok(sums.as_bytes()),
        redirect(location),
        ok(&archive),
        ok(sums.as_bytes()),
        ok(sums.repeat(2).as_bytes()),
    ])
    .await;
    for _ in 0..2 {
        let payload = fetch(&client, dir.path()).await.unwrap();
        assert_eq!(payload.sha256(), hex::encode(digest(&SHA256, &bytes)));
    }
    assert_eq!(
        fetch(&client, dir.path()).await.err(),
        Some("ambiguous worker archive checksum")
    );
    let base = format!("GET /dell/storage-performance-tool/releases/download/v{VERSION}");
    let manifest = format!("{base}/SHA256SUMS HTTP/1.1");
    assert_eq!(
        server.await.unwrap(),
        [
            manifest.clone(),
            format!("{base}/{ASSET} HTTP/1.1"),
            "GET /object?signature=fixture HTTP/1.1".into(),
            manifest.clone(),
            manifest
        ]
    );
    let entries: Vec<_> = dir.path().read_dir().unwrap().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        fs::read(entries[0].as_ref().unwrap().path()).unwrap(),
        archive
    );
}

#[tokio::test]
async fn stale_bytes_do_not_authorize_execution_or_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let archive = gzip(&elf(62));
    let sums = checksums(&archive);
    let file = dir
        .path()
        .join(format!("{}.gz", sums.split_whitespace().next().unwrap()));
    fs::write(&file, b"unrelated").unwrap();
    let (client, server) = fixture(vec![
        ok(sums.as_bytes()),
        ok(&archive),
        ok(sums.as_bytes()),
        ok(b"wrong"),
    ])
    .await;
    fetch(&client, dir.path()).await.unwrap();
    assert_eq!(
        fetch(&client, dir.path()).await.err(),
        Some("worker archive checksum mismatch")
    );
    assert_eq!(server.await.unwrap().len(), 4);
    assert_eq!(fs::read(file).unwrap(), b"unrelated");
    assert_eq!(dir.path().read_dir().unwrap().count(), 1);
}

#[tokio::test]
async fn only_verified_linux_executables_enter_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let foreign = gzip(&elf(183));
    let (client, server) = fixture(vec![ok(checksums(&foreign).as_bytes()), ok(&foreign)]).await;
    assert!(fetch(&client, dir.path()).await.is_err());
    assert_eq!(server.await.unwrap().len(), 2);
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn transport_enforces_trust_boundaries_and_bounded_bodies() {
    let (client, server) = fixture(vec![
        ok(b"1234"),
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n".to_vec(),
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n123\r\n2\r\n45\r\n0\r\n\r\n"
            .to_vec(),
        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n12".to_vec(),
        redirect("http://github.com/unsafe"),
        redirect("https://github.com.example.invalid/secret"),
        redirect("https://attacker@github.com/path"),
        redirect("https://github.com:8443/path"),
        redirect("https://github.com/path\r\nLocation: https://github.com/other"),
        redirect("https://objects.githubusercontent.com/object"),
        ok(b"wrong hostname"),
        b"HTTP/1.1 403 Forbidden\r\nContent-Length: 7\r\n\r\nprivate".to_vec(),
    ])
    .await;
    assert_eq!(client.get(URL, 4).await.unwrap(), b"1234");
    for _ in 0..2 {
        assert_eq!(
            client.get(URL, 4).await.err(),
            Some("worker release asset too large")
        );
    }
    assert_eq!(
        client.get(URL, 4).await.err(),
        Some("incomplete worker release response")
    );
    for _ in 0..5 {
        assert_eq!(
            client.get(URL, 4).await.err(),
            Some("invalid worker release redirect")
        );
    }
    assert_eq!(
        client.get(URL, 4).await.err(),
        Some("worker release TLS verification failed")
    );
    assert_eq!(
        client.get(URL, 4).await.err(),
        Some("unexpected worker release response")
    );
    assert_eq!(server.await.unwrap().len(), 11);
}

#[tokio::test]
async fn matching_host_requires_a_trusted_certificate_before_http() {
    assert!(Client::new(RootCertStore::empty()).is_err());
    let (mut client, unused) = fixture(vec![]).await;
    unused.await.unwrap();
    let (other, server) = fixture(vec![ok(b"untrusted")]).await;
    client.loopback = other.loopback;
    assert_eq!(
        client.get(URL, 10).await.err(),
        Some("worker release TLS verification failed")
    );
    assert!(server.await.unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn cache_ignores_symlinks_and_leaves_their_targets_alone() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.gz");
    let other = dir.path().join("other");
    fs::write(&other, b"sentinel").unwrap();
    std::os::unix::fs::symlink(&other, &file).unwrap();
    assert!(read_cache(&file).is_none());
    assert!(save_cache(&file, b"replacement").is_err());
    assert!(file.is_symlink());
    assert_eq!(fs::read(other).unwrap(), b"sentinel");
}

#[tokio::test]
async fn redirect_loops_stop_and_a_dropped_request_closes_the_socket() {
    let mut replies = vec![redirect(URL); 5];
    replies.push(Vec::new());
    let (client, server) = fixture(replies).await;
    assert!(client.get(URL, 10).await.is_err());
    assert!(
        timeout(Duration::from_secs(1), client.get(URL, 10))
            .await
            .is_err()
    );
    assert_eq!(server.await.unwrap().len(), 6);
}

#[tokio::test]
async fn development_and_incomplete_builds_cannot_authorize_downloads() {
    let mut controller = build();
    controller.version = "6.0.0+local".into();
    assert_eq!(
        Payload::download(PLATFORM, &controller, None).await.err(),
        Some("invalid worker release version")
    );
    controller.version = VERSION.into();
    controller.development = true;
    assert_eq!(
        Payload::download(PLATFORM, &controller, None).await.err(),
        Some("worker download requires a complete release controller build")
    );
    controller.development = false;
    controller.source_dirty = None;
    assert_eq!(
        Payload::download(PLATFORM, &controller, None).await.err(),
        Some("worker download requires a complete release controller build")
    );
}

#[test]
fn concurrent_writers_publish_only_once_and_leave_no_partial_file() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("fixture.gz");
    let data = vec![7u8; 64 * 1024];
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| save_cache(&file, &data)))
            .collect();
        assert_eq!(
            writers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .filter(|r| r.is_ok())
                .count(),
            1
        );
    });
    assert_eq!(fs::read(file).unwrap(), data);
    assert_eq!(dir.path().read_dir().unwrap().count(), 1);
}
