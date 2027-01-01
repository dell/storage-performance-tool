use super::*;
use rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::JoinHandle,
    time::timeout,
};
use tokio_rustls::TlsAcceptor;

const KNOWN: [&str; 2] = ["store.test", "other.test"];

fn tls() -> (TlsAcceptor, RootCertStore) {
    let names = KNOWN.map(String::from).to_vec();
    let pair = rcgen::generate_simple_self_signed(names).unwrap();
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
    (TlsAcceptor::from(Arc::new(config)), roots)
}

async fn head(stream: &mut BufReader<Box<dyn Stream>>) -> String {
    let mut text = String::new();
    while !text.ends_with("\r\n\r\n") {
        assert_ne!(stream.read_line(&mut text).await.unwrap(), 0, "{text}");
    }
    text
}

/// A listener that gives one answer per connection, and then the heads of all
/// requests. An empty answer waits until the client leaves.
async fn serve(
    acceptor: Option<TlsAcceptor>,
    tunnel: bool,
    answers: Vec<Vec<u8>>,
) -> (SocketAddr, JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut heads = Vec::new();
        for answer in answers {
            let accepted = timeout(Duration::from_secs(5), listener.accept()).await;
            let mut stream: Box<dyn Stream> = Box::new(accepted.unwrap().unwrap().0);
            if tunnel {
                let mut outer = BufReader::new(stream);
                heads.push(head(&mut outer).await);
                outer
                    .write_all(b"HTTP/1.1 200 Connected\r\n\r\n")
                    .await
                    .unwrap();
                stream = outer.into_inner();
            }
            if let Some(acceptor) = &acceptor {
                let Ok(inner) = acceptor.accept(stream).await else {
                    continue;
                };
                stream = Box::new(inner);
            }
            let mut stream = BufReader::new(stream);
            heads.push(head(&mut stream).await);
            if answer.is_empty() {
                let end = timeout(Duration::from_secs(5), stream.read_u8()).await;
                assert!(end.unwrap().is_err());
            } else {
                // A client may leave before it has all of it.
                let _ = stream.write_all(&answer).await;
                let _ = stream.shutdown().await;
            }
        }
        heads
    });
    (address, server)
}

fn answer(status: &str, headers: &str, body: &str) -> Vec<u8> {
    let length = body.len();
    format!("HTTP/1.1 {status}\r\nContent-Length: {length}\r\n{headers}\r\n{body}").into()
}

fn redirect(place: &str) -> Vec<u8> {
    answer("302 Found", &format!("Location: {place}\r\n"), "")
}

async fn get(client: &Client, url: &str, most: usize) -> Result<Answer, Error> {
    let allowed = |url: &Url| url.port().is_none() && KNOWN.contains(&url.host_str().unwrap());
    let get = Get {
        url: &Url::parse(url).unwrap(),
        headers: &[
            (header::AUTHORIZATION, "Bearer secret"),
            (header::ACCEPT, "text/plain"),
        ],
        most,
        redirects: 2,
        allowed: &allowed,
    };
    timeout(Duration::from_secs(5), client.get(&get))
        .await
        .expect("an end")
}

#[tokio::test]
async fn files_are_whole_and_not_too_large() {
    let (acceptor, roots) = tls();
    let chunks =
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\n123\r\n2\r\n45\r\n0\r\n\r\n";
    let (address, server) = serve(
        Some(acceptor),
        false,
        vec![
            answer("200 OK", "", "12345"),
            chunks.into(),
            answer("200 OK", "", "12345"),
            chunks.into(),
            b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n12".to_vec(),
            answer("403 Forbidden", "Retry-After: 7\r\n", &"x".repeat(9999)),
            b"nonsense".to_vec(),
        ],
    )
    .await;
    let client = Client::local("spt/6", roots, address);
    let url = "https://store.test/a/b?c=d#e";
    for _ in 0..2 {
        assert_eq!(get(&client, url, 5).await.unwrap().body, b"12345");
    }
    for error in [Error::TooLarge(4), Error::TooLarge(4), Error::Incomplete] {
        assert_eq!(get(&client, url, 4).await.err(), Some(error));
    }
    let refused = get(&client, url, 4).await.unwrap();
    assert_eq!((refused.status.as_u16(), refused.body.len()), (403, 4096));
    assert_eq!(refused.headers["retry-after"], "7");
    assert_eq!(get(&client, url, 4).await.err(), Some(Error::Protocol));
    for head in server.await.unwrap() {
        assert!(head.starts_with("GET /a/b?c=d HTTP/1.1\r\n"), "{head}");
        for line in [
            "host: store.test",
            "user-agent: spt/6",
            "accept: text/plain",
        ] {
            assert!(
                head.to_lowercase().contains(&format!("{line}\r\n")),
                "{head}"
            );
        }
    }
}

#[tokio::test]
async fn a_redirect_leads_only_where_it_may() {
    let (acceptor, roots) = tls();
    let (address, server) = serve(
        Some(acceptor),
        false,
        vec![
            redirect("../next"),
            redirect("https://other.test/last"),
            answer("200 OK", "", "here"),
            redirect("http://store.test/"),
            redirect("https://third.test/"),
            redirect("https://store.test.example/"),
            redirect("https://user@store.test/"),
            redirect("https://store.test:8443/"),
            redirect("ftp://store.test/"),
            redirect("https://store.test/a\r\nLocation: https://store.test/b"),
            answer("302 Found", "", ""),
            redirect("/a"),
            redirect("/b"),
            redirect("/c"),
        ],
    )
    .await;
    let client = Client::local("spt", roots, address);
    let url = "https://store.test/first/one";
    assert_eq!(get(&client, url, 9).await.unwrap().body, b"here");
    for _ in 0..9 {
        assert_eq!(get(&client, url, 9).await.err(), Some(Error::Redirect));
    }
    let heads = server.await.unwrap();
    assert_eq!(heads.len(), 14);
    assert!(heads[1].starts_with("GET /next HTTP/1.1\r\n") && heads[1].contains("secret"));
    // The token is not for everybody.
    assert!(heads[2].starts_with("GET /last HTTP/1.1\r\n") && !heads[2].contains("secret"));
}

#[tokio::test]
async fn tls_needs_a_certificate_for_the_host() {
    let ((acceptor, _), (_, foreign)) = (tls(), tls());
    let (address, server) = serve(Some(acceptor), false, vec![answer("200 OK", "", ""); 2]).await;
    let client = Client::local("spt", foreign, address);
    let url = "https://store.test/";
    assert_eq!(get(&client, url, 9).await.err(), Some(Error::Tls));
    let client = Client::local("spt", RootCertStore::empty(), address);
    assert_eq!(
        get(&client, url, 9).await.err(),
        Some(Error::NoCertificates)
    );
    assert!(server.await.unwrap().is_empty());
}

#[tokio::test]
async fn whoever_gives_up_closes_the_connection() {
    let (address, server) = serve(None, false, vec![Vec::new()]).await;
    let client = Client::local("spt", RootCertStore::empty(), address);
    let wait = Duration::from_millis(300);
    assert!(
        timeout(wait, get(&client, "http://store.test/", 9))
            .await
            .is_err()
    );
    assert_eq!(server.await.unwrap().len(), 1);
}

#[test]
fn some_servers_need_no_proxy() {
    let has = |list: &str, url: &str| {
        let url = Url::parse(url).unwrap();
        let port = url.port_or_known_default().unwrap();
        Direct::new(list).has(&url.host().unwrap(), port)
    };
    for (list, url) in [
        ("*", "http://192.0.2.1/"),
        ("a.test, *", "http://[2001:db8::1]/"),
        ("store.test:8443", "https://store.test:8443/"),
        (".Store.test:80", "http://a.store.test/"),
        ("*.store.test:80", "http://a.store.test/"),
        ("192.0.2.1:9000,b", "http://192.0.2.1:9000/"),
        ("[2001:db8::1]:443", "https://[2001:db8:0::1]/"),
    ] {
        assert!(has(list, url), "{list} {url}");
    }
    for (list, url) in [
        ("", "http://192.0.2.1/"),
        ("store.test:8443", "https://store.test/"),
        ("store.test:443", "https://mystore.test/"),
        ("192.0.2.1:9000", "http://192.0.2.10:9000/"),
        ("2001:db8::1:443", "https://[2001:db8::1]/"),
        ("store.test:port,:80", "http://store.test/"),
    ] {
        assert!(!has(list, url), "{list} {url}");
    }
}

#[tokio::test]
async fn a_proxy_gets_every_request_that_is_not_for_this_host() {
    let (acceptor, roots) = tls();
    let by = |address: SocketAddr, roots: &RootCertStore| Client {
        proxies: Matcher::builder()
            .all(format!("http://user:word@{address}"))
            .no("other.test")
            .build(),
        address: None,
        ..Client::local("spt", roots.clone(), address)
    };
    let (address, server) = serve(Some(acceptor), true, vec![answer("200 OK", "", "far")]).await;
    let client = by(address, &roots);
    assert_eq!(
        get(&client, "https://store.test/x", 9).await.unwrap().body,
        b"far"
    );
    let heads = server.await.unwrap();
    assert!(
        heads[0].starts_with("CONNECT store.test:443 HTTP/1.1\r\n"),
        "{heads:?}"
    );
    assert!(heads[0].contains("Basic dXNlcjp3b3Jk") && !heads[0].contains("secret"));
    assert!(heads[1].starts_with("GET /x HTTP/1.1\r\n") && !heads[1].contains("dXNlcjp3b3Jk"));

    let (address, server) = serve(None, false, vec![answer("200 OK", "", "near")]).await;
    let client = by(address, &roots);
    assert_eq!(
        get(&client, "http://store.test/y?z", 9).await.unwrap().body,
        b"near"
    );
    let heads = server.await.unwrap();
    assert!(
        heads[0].starts_with("GET http://store.test/y?z HTTP/1.1\r\n"),
        "{heads:?}"
    );
    assert!(heads[0].contains("Basic dXNlcjp3b3Jk"));

    let (address, server) = serve(None, false, vec![answer("200 OK", "", "own")]).await;
    let get = Get {
        url: &Url::parse(&format!("http://{address}/")).unwrap(),
        headers: &[],
        most: 9,
        redirects: 0,
        allowed: &|_| true,
    };
    assert_eq!(client.get(&get).await.unwrap().body, b"own");
    assert!(server.await.unwrap()[0].starts_with("GET / HTTP/1.1\r\n"));

    let (address, server) = serve(None, false, vec![answer("403 Forbidden", "", "no")]).await;
    let client = by(address, &roots);
    let refused = super::tests::get(&client, "https://store.test/", 9).await;
    assert_eq!(refused.err(), Some(Error::Proxy));
    drop(server);
}
