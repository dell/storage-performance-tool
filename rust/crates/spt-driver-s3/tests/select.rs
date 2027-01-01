//! Where the requests of several clients go, and on which connections.
use serde_json::{Value, json};
use spt_driver_s3::{Client, ClientConfig};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// A server that notes the connection and the headers of each request.
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<(usize, String)>>>,
    /// How long each connection took to end after its last request.
    ended: Arc<Mutex<Vec<Duration>>>,
}

impl Server {
    async fn new(answer: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Self {
            port: listener.local_addr().unwrap().port(),
            seen: Arc::default(),
            ended: Arc::default(),
        };
        let (seen, ended) = (server.seen.clone(), server.ended.clone());
        tokio::spawn(async move {
            let mut connection = 0;
            loop {
                let mut stream = BufReader::new(listener.accept().await.unwrap().0);
                let (seen, ended) = (seen.clone(), ended.clone());
                tokio::spawn(async move {
                    let mut last = Instant::now();
                    loop {
                        let mut head = String::new();
                        while !head.ends_with("\r\n\r\n") {
                            // A client that is gone may reset its connection.
                            if !stream.read_line(&mut head).await.is_ok_and(|n| n > 0) {
                                return ended.lock().unwrap().push(last.elapsed());
                            }
                        }
                        seen.lock().unwrap().push((connection, head));
                        last = Instant::now();
                        stream.write_all(answer.as_bytes()).await.unwrap();
                    }
                });
                connection += 1;
            }
        });
        server
    }

    fn connections(&self) -> Vec<usize> {
        self.seen.lock().unwrap().iter().map(|(n, _)| *n).collect()
    }

    /// The values of a header in all requests.
    fn header(&self, name: &str) -> Vec<String> {
        let seen = self.seen.lock().unwrap();
        let line = |head: &str| {
            head.lines().find_map(|line| {
                line.strip_prefix(name)?
                    .strip_prefix(": ")
                    .map(str::to_owned)
            })
        };
        seen.iter()
            .map(|(_, head)| line(head).unwrap_or_default())
            .collect()
    }
}

const FINE: &str = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

fn config(addrs: &[String], endpoint: Value) -> ClientConfig {
    ClientConfig::from_config(&json!({"storage":{
        "net":{"node":{"addrs":addrs}, "endpoint":endpoint, "timeoutMilliSec":3000},
        "auth":{"version":4, "uid":"example", "secret":"sample"}
    }}))
    .unwrap()
}

async fn get(client: &mut Client) {
    assert_eq!(client.request("GET", "/bucket/object", b"").await, Ok(2));
}

fn summary(config: &ClientConfig) -> String {
    let all = config.summary();
    all.into_iter()
        .map(|(level, text)| format!("{level} {text}"))
        .collect()
}

/// An address where nobody listens.
async fn nobody() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    listener.local_addr().unwrap().to_string()
}

#[tokio::test]
async fn clients_share_the_connections_to_each_address() {
    let servers = [Server::new(FINE).await, Server::new(FINE).await];
    let addrs = servers
        .each_ref()
        .map(|server| format!("127.0.0.1:{}", server.port));
    let config = config(&addrs, json!({"selection":"round-robin"}));
    let (mut one, mut two) = (config.client(), config.client());
    for _ in 0..3 {
        get(&mut one).await;
    }
    for _ in 0..3 {
        get(&mut two).await;
    }
    for (server, addr) in servers.iter().zip(&addrs) {
        assert_eq!(server.connections(), [0, 0, 0]);
        assert_eq!(server.header("Host"), vec![addr.clone(); 3]);
    }
    let text = summary(&config);
    assert!(
        text.ends_with("; connections new=2 reused=4 failed=0 cancelled=0 closed=2"),
        "{text}"
    );

    // What does not belong to the operations has connections, turns and counts
    // of its own.
    let apart = config.apart();
    let mut client = apart.client();
    get(&mut client).await;
    get(&mut client).await;
    get(&mut client).await;
    assert_eq!(servers[0].connections(), [0, 0, 0, 1, 2]);
    assert_eq!(servers[1].connections(), [0, 0, 0, 1]);
    assert!(summary(&config).contains("new=2 reused=4 "));
    assert!(summary(&apart).contains("new=3 reused=0 "));
}

#[tokio::test]
async fn an_address_that_cannot_be_reached_is_not_skipped() {
    let server =
        Server::new("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok").await;
    let addrs = [format!("127.0.0.1:{}", server.port), nobody().await];
    let config = config(
        &addrs,
        json!({"selection":"round-robin", "hostname":"S3.example."}),
    );
    let mut client = config.client();
    for _ in 0..2 {
        get(&mut client).await;
        assert!(client.request("GET", "/bucket/object", b"").await.is_err());
    }
    // An attempt that no request has used has no effect on later ones.
    get(&mut client).await;
    client.prepare().await;
    client.prepare().await;
    get(&mut client).await;
    // The server closes each connection, and all have the same name.
    assert_eq!(server.connections(), [0, 1, 2, 3]);
    assert_eq!(
        server.header("Host"),
        vec![format!("s3.example:{}", server.port); 4]
    );
    let text = summary(&config);
    assert!(
        text.ends_with("; connections new=4 reused=0 failed=3 cancelled=0 closed=4"),
        "{text}"
    );
}

#[tokio::test]
async fn a_request_goes_to_the_endpoint_that_it_has_selected() {
    // The first node closes each connection before it gets a request.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            drop(listener.accept().await.unwrap());
        }
    });
    let server = Server::new(FINE).await;
    let addrs = [port, server.port].map(|port| format!("127.0.0.1:{port}"));
    let config = config(&addrs, json!({"selection":"round-robin"}));
    let mut client = config.client();
    for _ in 0..2 {
        client.prepare().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(client.request("GET", "/bucket/object", b"").await.is_err());
        client.prepare().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        get(&mut client).await;
    }
    assert_eq!(server.connections(), [0, 0]);
    let text = summary(&config);
    assert!(
        text.ends_with("; connections new=3 reused=1 failed=0 cancelled=0 closed=3"),
        "{text}"
    );
}

#[tokio::test]
async fn the_server_closes_the_connection_of_a_looked_up_address() {
    let server = Server::new(FINE).await;
    let addrs = [format!("s3.localhost:{}", server.port)];
    let config = config(
        &addrs,
        json!({"selection":"per-request-dns", "dns":{"server":"127.0.0.1"}}),
    );
    let mut client = config.client();
    let start = Instant::now();
    get(&mut client).await;
    get(&mut client).await;
    // Nobody waits for that.
    assert!(start.elapsed() < Duration::from_millis(900));
    assert_eq!(server.connections(), [0, 1]);
    assert_eq!(server.header("Host"), vec![addrs[0].clone(); 2]);
    assert_eq!(server.header("Connection"), ["close", "close"]);
    // Nor for ever.
    while server.ended.lock().unwrap().len() < 2 {
        assert!(start.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        server
            .ended
            .lock()
            .unwrap()
            .iter()
            .all(|time| *time > Duration::from_millis(900))
    );
    let text = summary(&config);
    assert!(
        text.contains(&format!(
            "{{127.0.0.1:{}=2}}; connections new=2 ",
            server.port
        )),
        "{text}"
    );
    assert!(text.contains("DNS lookups=2 failures={} latency"), "{text}");
}

#[tokio::test]
async fn each_client_keeps_its_endpoint_while_it_can() {
    let servers = [Server::new(FINE).await, Server::new(FINE).await];
    let mut addrs = servers
        .each_ref()
        .map(|server| format!("127.0.0.1:{}", server.port))
        .to_vec();
    let all = config(&addrs, json!({}));
    let mut clients = [all.client(), all.client(), all.client()];
    for _ in 0..2 {
        for client in &mut clients {
            get(client).await;
        }
    }
    assert_eq!(servers[0].connections(), [0, 1, 0, 1]);
    assert_eq!(servers[1].connections(), [0, 0]);
    assert!(!all.selects() && summary(&all).is_empty());

    // It goes on to the next one, and signs for it.
    addrs.insert(0, nobody().await);
    let some = config(&addrs, json!({}));
    let mut client = some.client();
    get(&mut client).await;
    get(&mut client).await;
    assert_eq!(servers[0].connections()[4..], [2, 2]);
    assert_eq!(servers[0].header("Host")[4..], [&*addrs[1], &*addrs[1]]);
    let text = summary(&some);
    assert!(
        text.starts_with(&format!(
            "WARN 1 attempt(s) to connect to {} failed",
            addrs[0]
        )),
        "{text}"
    );

    let none = config(&[nobody().await, nobody().await], json!({}));
    let mut client = none.client();
    client.prepare().await;
    // The request finds out at once.
    assert!(client.request("GET", "/bucket/object", b"").await.is_err());
}
