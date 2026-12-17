use base64::{Engine, engine::general_purpose::STANDARD};
use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
use rustls::{NamedGroup, ServerConfig, pki_types::PrivatePkcs8KeyDer, version};
use serde_json::json;
use spt_driver_s3::Client;
use std::io::{Seek, Write};
use std::process::Command;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

// Run the native trust loader in an isolated process. Nothing mutates the
// environment of concurrently running tests. Only public certs go to disk.
#[tokio::test]
async fn verified_tls_and_pqc() {
    const CHILD: &str = "SPT_TLS_CANARY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let dir = std::env::temp_dir().join(format!("spt-tls-canary-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let file = dir.join("roots.pem");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "verified_tls_and_pqc", "--nocapture"])
            .env(CHILD, "1")
            .env("SSL_CERT_FILE", &file)
            .env_remove("SSL_CERT_DIR")
            .status();
        let _ = std::fs::remove_file(file);
        std::fs::remove_dir(dir).unwrap();
        assert!(status.unwrap().success());
        return;
    }

    let ca_path = std::env::var_os("SSL_CERT_FILE").unwrap();
    let pair = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let pem = |der: &[u8]| {
        format!(
            "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            STANDARD.encode(der)
        )
    };
    let mut file = std::fs::File::create_new(&ca_path).unwrap();
    file.write_all(pem(pair.cert.der()).as_bytes()).unwrap();
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    for (mode, group, protocol) in [
        ("off", "X25519MLKEM768", "TLSv1.3"),
        ("require", "x25519", "TLSv1.3"),
        ("require", "X25519MLKEM768", "TLSv1.2"),
        ("prefer", "unknown", "TLSv1.3"),
        ("prefer", "x25519", "TLSv1.1"),
    ] {
        let config = json!({"storage":{"auth":{"uid":"example","secret":"sample"},
            "net":{"ssl":{"enabled":true,"pqcMode":mode,"namedGroups":[group],"protocols":[protocol]}}}});
        assert!(Client::from_config(&config).is_err());
    }
    for (mode, hybrid_server, hostname, success) in [
        ("off", false, "localhost", true),
        ("off", true, "localhost", false),
        ("prefer", false, "localhost", true),
        ("prefer", true, "localhost", true),
        ("require", true, "localhost", true),
        ("require", false, "localhost", false),
        ("require", true, "127.0.0.1", false),
        ("untrusted", true, "localhost", false),
    ] {
        let mut provider = default_provider();
        provider.kx_groups = if hybrid_server {
            vec![kx_group::X25519MLKEM768]
        } else {
            vec![kx_group::X25519]
        };
        let config = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![pair.cert.der().clone()],
                PrivatePkcs8KeyDer::from(pair.signing_key.serialize_der()).into(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peer = tokio::spawn(async move {
            let stream = acceptor.accept(listener.accept().await.unwrap().0).await;
            if !success {
                assert!(stream.is_err());
                return;
            }
            let mut stream = BufReader::new(stream.unwrap());
            let info = stream.get_ref().get_ref().1;
            assert_eq!(info.server_name(), Some("localhost"));
            assert_eq!(
                info.negotiated_key_exchange_group().unwrap().name(),
                if hybrid_server {
                    NamedGroup::X25519MLKEM768
                } else {
                    NamedGroup::X25519
                }
            );
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert!(stream.read_line(&mut head).await.unwrap() > 0);
            }
            assert!(head.contains(&format!("Host: localhost:{port}\r\n")));
            assert!(head.contains("Authorization: AWS4-HMAC-SHA256"));
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 3\r\n\r\nabc")
                .await
                .unwrap();
            stream.flush().await.unwrap();
        });
        let mode = if mode == "untrusted" {
            let other = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            file.set_len(0).unwrap();
            file.rewind().unwrap();
            file.write_all(pem(other.cert.der()).as_bytes()).unwrap();
            "require"
        } else {
            mode
        };
        let mut client = Client::from_config(&json!({"storage":{"auth":{"uid":"example","secret":"sample","version":4},
            "net":{"node":{"addrs":[hostname],"port":port},"ssl":{"enabled":true,"pqcMode":mode}}}})).unwrap();
        let result = client.request("GET", "/bucket/object", b"").await;
        if success {
            assert_eq!(result.unwrap(), 3);
            let line = client.tls_evidence().unwrap();
            assert!(
                line.starts_with("negotiated TLS protocol=TLSv1.3, cipher=TLS13_"),
                "{line}"
            );
            let group = if hybrid_server {
                "X25519MLKEM768"
            } else {
                "x25519"
            };
            assert!(line.ends_with(&format!("group={group}, stack=rustls-aws-lc")));
        } else {
            assert!(result.unwrap_err().contains("TLS handshake"));
            assert!(client.tls_evidence().is_none());
        }
        peer.await.unwrap();
    }
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
}
