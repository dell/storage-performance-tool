use serde_json::json;
use spt_driver_s3::{Client, ClientConfig, Object, RequestError, Visitor};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

async fn setup(version: u8, idle: u32) -> (TcpListener, Client) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = ClientConfig::from_config(&json!({"storage":{
        "net":{"node":{"addrs":["127.0.0.1"], "port":server.local_addr().unwrap().port()},
           "timeoutMilliSec": idle},
        "auth":{"version":version, "uid":"example", "secret":"sample"}
    }}))
    .unwrap();
    (server, config.client())
}

async fn request(reader: &mut BufReader<TcpStream>) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut head).await.unwrap() > 0);
    }
    head
}

#[tokio::test]
async fn signed_reuse_drains_every_body_and_counts_only_payload() {
    let (listener, mut client) = setup(4, 3000).await;
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        let head = request(&mut stream).await;
        assert!(head.starts_with(&format!(
            "PUT /bucket HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 0"
        )));
        assert!(!head.contains("Connection:"));
        assert!(head.contains("AWS4-HMAC-SHA256 Credential=example/"));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nABC")
            .await
            .unwrap();
        let head = request(&mut stream).await;
        assert!(head.starts_with("PUT /bucket/a%20b%3F%23%25/%C3%A9 HTTP/1.1\r\n"));
        assert!(head.contains("x-amz-content-sha256: UNSIGNED-PAYLOAD"));
        let mut body = vec![0; 2_000_000];
        stream.read_exact(&mut body).await.unwrap();
        assert!(body.iter().all(|&b| b == 99));
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        assert!(
            request(&mut stream)
                .await
                .starts_with("GET /bucket/obj HTTP/1.1")
        );
        sleep(Duration::from_millis(10)).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n20000;foo=bar\r\n")
            .await
            .unwrap();
        stream.write_all(&vec![42; 131072]).await.unwrap();
        stream
            .write_all(b"\r\n1\r\na\r\n0\r\nX-Checksum: done\r\n\r\n")
            .await
            .unwrap();
        request(&mut stream).await;
        stream
            .write_all(b"HTTP/1.1 403 private\r\nContent-Length: 7\r\n\r\nprivate")
            .await
            .unwrap();
        assert!(
            request(&mut stream)
                .await
                .starts_with("DELETE /bucket/obj HTTP/1.1")
        );
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut next = BufReader::new(listener.accept().await.unwrap().0);
        request(&mut next).await;
        next.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n1234")
            .await
            .unwrap();
    });
    client.connect().await.unwrap();
    assert!(client.tls_evidence().is_none());
    assert_eq!(client.request("PUT", "/bucket", b"").await.unwrap(), 0);
    assert_eq!(
        client
            .request("PUT", "/bucket/a b?#%/é", &vec![99; 2_000_000])
            .await
            .unwrap(),
        2_000_000
    );
    assert_eq!(
        client.request("GET", "/bucket/obj", b"").await.unwrap(),
        131073
    );
    assert!(client.ttfb_us() >= client.latency_us() && client.latency_us() > 0);
    assert_eq!(
        client
            .request("GET", "/bucket/private", b"")
            .await
            .unwrap_err(),
        "S3 GET returned HTTP 403"
    );
    assert_eq!(
        client.request("DELETE", "/bucket/obj", b"").await.unwrap(),
        0
    );
    assert_eq!(client.request("GET", "/bucket/obj", b"").await.unwrap(), 4);
    peer.await.unwrap();
}

#[derive(Default)]
struct Reply {
    version: String,
    body: Vec<u8>,
}

impl Visitor for Reply {
    fn header(&mut self, name: &str, value: &[u8]) {
        if name.eq_ignore_ascii_case("x-amz-version-id") {
            self.version = String::from_utf8(value.into()).unwrap();
        }
    }
    fn body(&mut self, part: &[u8]) {
        self.body.extend_from_slice(part);
    }
}

#[tokio::test]
async fn object_requests_carry_metadata_and_versions() {
    let (listener, mut client) = setup(4, 1000).await;
    let peer = tokio::spawn(async move {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        let head = request(&mut stream).await;
        assert!(head.starts_with("PUT /bucket/a HTTP/1.1\r\n"));
        assert!(head.contains("\r\nx-amz-meta-a:1\r\nx-amz-meta-b:2\r\n"));
        assert!(head.contains(
            "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-meta-a;x-amz-meta-b,"
        ));
        let mut body = [0; 4];
        stream.read_exact(&mut body).await.unwrap();
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nX-Amz-Version-Id: v+/1\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let head = request(&mut stream).await;
        assert!(head.starts_with("GET /bucket/a?versionId=v%2B%2F1 HTTP/1.1\r\n"));
        assert!(head.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date,"));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nda\r\n2\r\nta\r\n0\r\n\r\n")
            .await
            .unwrap();
        let head = request(&mut stream).await;
        assert!(head.starts_with("DELETE /bucket/a?versionId=null HTTP/1.1\r\n"));
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await
            .unwrap();
    });
    let headers =
        [("x-amz-meta-a", "1"), ("x-amz-meta-b", "2")].map(|(k, v)| (k.to_owned(), v.to_owned()));
    let mut object = Object {
        path: "/bucket/a",
        version: "",
        headers: &headers,
    };
    let mut put = Reply::default();
    let sent = client
        .request_object::<false>("PUT", object, b"data", &mut put)
        .await;
    assert_eq!(sent, Ok(4));
    assert_eq!(put.version, "v+/1");
    object.headers = &[];
    object.version = &put.version;
    let mut get = Reply::default();
    let read = client
        .request_object::<true>("GET", object, b"", &mut get)
        .await;
    assert_eq!(read, Ok(4));
    assert_eq!(get.body, b"data");
    assert!(client.ttfb_us() > 0);
    object.version = "null";
    let deleted = client
        .request_object::<true>("DELETE", object, b"", &mut Reply::default())
        .await;
    assert_eq!(deleted, Ok(0));
    peer.await.unwrap();
    object.path = "/bucket";
    let refused = client
        .request_object::<true>("PUT", object, b"", &mut Reply::default())
        .await;
    assert_eq!(refused, Err(RequestError::Transport));
}

#[tokio::test]
async fn typed_failure_uses_response_status_and_drains_the_error_body() {
    let (listener, mut client) = setup(4, 1000).await;
    let peer = tokio::spawn(async move {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        for reply in [
            "403 returned HTTP 503\r\nContent-Length: 7\r\n\r\nprivate",
            "503 returned HTTP 403\r\nContent-Length: 7\r\n\r\nprivate",
            "200 OK\r\nContent-Length: 1\r\n\r\nx",
        ] {
            request(&mut stream).await;
            stream
                .write_all(format!("HTTP/1.1 {reply}").as_bytes())
                .await
                .unwrap();
        }
    });
    for status in [403, 503] {
        let error = client
            .request_typed("GET", "/bucket/private", b"")
            .await
            .unwrap_err();
        assert_eq!(error, RequestError::Http(status));
        assert_eq!(error.to_string(), format!("HTTP {status}"));
    }
    assert_eq!(client.request_typed("GET", "/bucket/a", b"").await, Ok(1));
    peer.await.unwrap();
}

#[tokio::test]
async fn cancellation_timeout_and_truncation_force_fresh_connections() {
    let (listener, mut client) = setup(2, 500).await;
    let (sent, received) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut first = BufReader::new(listener.accept().await.unwrap().0);
        let head = request(&mut first).await;
        assert!(head.contains("Authorization: AWS example:") && head.contains("\r\nDate: "));
        sent.send(()).unwrap();
        let mut stalled = BufReader::new(listener.accept().await.unwrap().0);
        request(&mut stalled).await;
        stalled
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nx")
            .await
            .unwrap();
        for reply in [
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nx",
            "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nContent-Length: 1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx",
        ] {
            let mut stream = BufReader::new(listener.accept().await.unwrap().0);
            request(&mut stream).await;
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    let path = "/bucket/obj";
    tokio::select! {
        r = client.request("GET",path,b"") => panic!("unexpected {r:?}"),
        ready = received => ready.unwrap(),
    }
    let error = client.request("GET", path, b"").await.unwrap_err();
    assert!(error.contains("timed out"), "{error}");
    assert!(
        client
            .request("GET", path, b"")
            .await
            .unwrap_err()
            .contains("truncated")
    );
    assert!(
        client
            .request("GET", path, b"")
            .await
            .unwrap_err()
            .contains("206")
    );
    assert_eq!(client.request("GET", path, b"").await.unwrap(), 1);
    timeout(Duration::from_secs(1), peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn reject_invalid_operations_before_network_access() {
    let (listener, mut client) = setup(4, 200).await;
    for (method, path, body) in [
        ("GET", "/bucket", ""),
        ("DELETE", "/bucket", ""),
        ("GET", "bucket/key", ""),
        ("GET", "/bucket/key", "body"),
        ("PUT", "//key", ""),
        ("HEAD", "/bucket/key", "body"),
        ("GET", "/bucket\r\n/obj", ""),
        ("GET", "/bucket/", ""),
    ] {
        assert!(client.request(method, path, body.as_bytes()).await.is_err());
    }
    assert!(
        client
            .request("PUT", &format!("/bucket/{}", "a".repeat(1025)), b"")
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn bucket_head_uses_status_and_ignores_representation_length() {
    let (listener, mut client) = setup(4, 1000).await;
    let peer = tokio::spawn(async move {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        for status in [404, 403, 500, 200, 200] {
            let head = request(&mut stream).await;
            assert!(head.starts_with("HEAD /bucket HTTP/1.1\r\n"));
            assert!(head.contains("Content-Length: 0\r\n"));
            assert!(head.contains("Authorization: AWS4-HMAC-SHA256"));
            stream
                .write_all(
                    format!("HTTP/1.1 {status} Status\r\nContent-Length: 42\r\n\r\n").as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    assert!(!client.bucket_exists("/bucket").await.unwrap());
    assert!(
        client
            .bucket_exists("/bucket")
            .await
            .unwrap_err()
            .contains("403")
    );
    assert!(
        client
            .bucket_exists("/bucket")
            .await
            .unwrap_err()
            .contains("500")
    );
    assert!(client.bucket_exists("/bucket").await.unwrap());
    assert_eq!(client.request("HEAD", "/bucket", &[]).await.unwrap(), 0);
    peer.await.unwrap();
}

#[tokio::test]
async fn replace_idle_socket_but_never_replay_an_in_flight_write() {
    let (listener, mut client) = setup(4, 500).await;
    let (retired, closed) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut first = BufReader::new(listener.accept().await.unwrap().0);
        assert!(request(&mut first).await.starts_with("GET /bucket/a "));
        first
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\na")
            .await
            .unwrap();
        sleep(Duration::from_millis(10)).await;
        first.shutdown().await.unwrap();
        retired.send(()).unwrap();
        let mut second = BufReader::new(listener.accept().await.unwrap().0);
        assert!(request(&mut second).await.starts_with("PUT /bucket/b "));
        assert_eq!(second.read_u8().await.unwrap(), b'b');
        second
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        assert!(request(&mut second).await.starts_with("PUT /bucket/c "));
        assert_eq!(second.read_u8().await.unwrap(), b'c');
        // Simulate the server losing the response after committing a PUT.
        drop(second);
        let mut third = BufReader::new(listener.accept().await.unwrap().0);
        assert!(request(&mut third).await.starts_with("GET /bucket/d "));
        third
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nd")
            .await
            .unwrap();
    });
    assert_eq!(client.request("GET", "/bucket/a", b"").await.unwrap(), 1);
    closed.await.unwrap();
    sleep(Duration::from_millis(10)).await;
    assert_eq!(client.request("PUT", "/bucket/b", b"b").await.unwrap(), 1);
    assert_eq!(
        client.request_typed("PUT", "/bucket/c", b"c").await,
        Err(RequestError::Transport)
    );
    assert_eq!(client.request("GET", "/bucket/d", b"").await.unwrap(), 1);
    timeout(Duration::from_secs(1), peer)
        .await
        .unwrap()
        .unwrap();
}

#[cfg(feature = "rdma")]
#[path = "http/rdma.rs"]
mod rdma;
