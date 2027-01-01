//! What a server can answer to a ranged read, with the cases of
//! RangeResponseValidatorTest in v5.
use serde_json::json;
use spt_core::range::Span;
use spt_driver_s3::{ClientConfig, RequestError, range::Reply};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

/// Answer a read of the bytes 4 to 6 with `answer`. Also the payload that
/// came, and whether the connection can have another request.
async fn ask(mut reply: Reply, answer: &[u8]) -> (Result<(), RequestError>, Reply, bool) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = json!({"storage":{"net":{
        "node":{"addrs":["127.0.0.1"], "port":server.local_addr().unwrap().port()},
        "timeoutMilliSec": 200},
        "auth":{"version":4, "uid":"example", "secret":"sample"}}});
    let mut client = ClientConfig::from_config(&config).unwrap().client();
    client.connect().await.unwrap();
    let mut stream = BufReader::new(server.accept().await.unwrap().0);
    let peer = async {
        let mut head = String::new();
        while !head.ends_with("\r\n\r\n") {
            assert!(stream.read_line(&mut head).await.unwrap() > 0);
        }
        assert!(head.starts_with("GET /bucket/a%20b HTTP/1.1\r\n"), "{head}");
        assert!(head.contains("\r\nRange: bytes=4-6\r\n"), "{head}");
        assert!(head.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date,"));
        stream.write_all(answer).await.unwrap();
        if !answer.ends_with(b"\n ") {
            return Some(stream);
        }
        drop(stream);
        None
    };
    let mut version = String::new();
    assert!(!reply.was_sent());
    let (result, _stream) = tokio::join!(
        client.read_range("/bucket/a b", &mut version, &mut reply),
        peer
    );
    assert!(reply.was_sent());
    (result, reply, client.try_reuse())
}

fn span() -> Span {
    Span::new(4, 3).unwrap()
}

async fn read(answer: &[u8]) -> (Result<(), RequestError>, u64, bool) {
    let (result, reply, reuse) = ask(Reply::new(span()), answer).await;
    (result, reply.received(), reuse)
}

async fn answer(head: &str, body: &str) -> (Result<(), RequestError>, u64, bool) {
    read(format!("HTTP/1.1 {head}\r\n\r\n{body}").as_bytes()).await
}

fn refused(reason: &'static str) -> Result<(), RequestError> {
    Err(RequestError::Range(reason))
}

const RANGE: &str = "its Content-Range is not the requested one";
const LENGTH: &str = "its Content-Length is not that of the range";
const SIZE: &str = "the object does not have the size that its list says";
const FRAMING: &str = "it is not valid HTTP";

#[tokio::test]
async fn the_size_of_the_object_can_be_another_one() {
    for range in [
        "bytes 4-6/7",
        "bytes 4-6/100",
        "bytes 4-6/*",
        "\t BYTES 004-006/010 \t",
    ] {
        let head = format!("206 Partial Content\r\nContent-Range: {range}\r\nContent-Length: 3");
        assert_eq!(answer(&head, "abc").await, (Ok(()), 3, true), "{range}");
    }
}

#[tokio::test]
async fn a_part_belongs_to_an_object_of_its_size() {
    for (size, versions, expected, version) in [
        ("10", "x-amz-version-id: v1\r\n", Ok(()), "v1"),
        (
            "*",
            "x-amz-version-id: v1\r\nx-amz-version-id: v2\r\n",
            Err(RequestError::Unnamed),
            "",
        ),
        ("11", "", refused(SIZE), ""),
        ("7", "", refused(SIZE), ""),
    ] {
        let answer = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 4-6/{size}\r\n{versions}Content-Length: 3\r\n\r\nabc"
        );
        let (result, mut reply, _) = ask(Reply::of_part(span(), 10), answer.as_bytes()).await;
        assert_eq!((result, &*reply.version()), (expected, version), "{size}");
    }
}

#[tokio::test]
async fn another_range_does_not_count() {
    for range in [
        "bytes 0-2/10",
        "bytes 4-7/10",
        "bytes 4-6/6",
        "bytes */10",
        "bytes 4-/10",
        "bytes -6/10",
        "bytes +4-6/10",
        "bytes 4-6/9223372036854775808",
        "bytes 4-6/10, bytes 4-6/10",
        "bytes  4-6/10",
        "bytes\t4-6/10",
        "bytes 4 -6/10",
        "bytes 4-6/",
        "byte 4-6/10",
        "",
        "bytes 4-6/10\r\nContent-Range: bytes 4-6/10",
    ] {
        let head = format!("206 Partial Content\r\nContent-Range: {range}\r\nContent-Length: 3");
        let expected = (refused(RANGE), 0, false);
        assert_eq!(answer(&head, "abc").await, expected, "{range}");
    }
    let head = "206 Partial Content\r\nContent-Length: 3";
    assert_eq!(answer(head, "abc").await, (refused(RANGE), 0, false));
}

#[tokio::test]
async fn an_error_differs_from_an_ignored_range() {
    for status in [301, 403, 404, 416, 500, 504] {
        let head = format!("{status} Status\r\nContent-Length: 100");
        let expected = (Err(RequestError::Http(status)), 0, false);
        assert_eq!(answer(&head, "").await, expected);
    }
    // Here it is not even clear what the server says.
    let head = "503 Status\r\nContent-Length: bad";
    assert_eq!(answer(head, "").await, (refused(FRAMING), 0, false));
    for status in [200, 201, 204] {
        let head = format!("{status} Status\r\nContent-Range: bytes 4-6/10\r\nContent-Length: 0");
        let expected = (refused("its status is not 206"), 0, false);
        assert_eq!(answer(&head, "").await, expected);
    }
}

#[tokio::test]
async fn the_framing_has_to_fit() {
    for (fields, body, expected) in [
        ("Content-Length: 2", "ab", (refused(LENGTH), 0, false)),
        ("Content-Length: 4", "abcd", (refused(LENGTH), 0, false)),
        (
            "Content-Length: 3\r\nContent-Length: 3",
            "abc",
            (refused(FRAMING), 0, false),
        ),
        ("Content-Length: 3,3", "abc", (refused(FRAMING), 0, false)),
        ("Content-Length: +3", "abc", (refused(FRAMING), 0, false)),
        (
            "Content-Length: 3\r\nTransfer-Encoding: chunked",
            "3\r\nabc\r\n0\r\n\r\n",
            (refused(FRAMING), 0, false),
        ),
        (
            "Transfer-Encoding: chunked",
            "1\r\na\r\n2\r\nbc\r\n0\r\n\r\n",
            (Ok(()), 3, true),
        ),
        (
            "Transfer-Encoding: chunked",
            "2\r\nab\r\n0\r\n\r\n",
            (refused("it ended too early"), 2, false),
        ),
        (
            "Transfer-Encoding: chunked",
            "2\r\nab\r\n9\r\nabcdefghi",
            (refused("it has too many bytes"), 11, false),
        ),
        (
            "Transfer-Encoding: chunked",
            "3\r\nabcxx",
            (refused(FRAMING), 3, false),
        ),
        (
            "Content-Length: 3\r\nContent-Type: Multipart/Byteranges; boundary=x",
            "abc",
            (refused("it has several parts"), 0, false),
        ),
    ] {
        let head = format!("206 Partial Content\r\nContent-Range: bytes 4-6/10\r\n{fields}");
        assert_eq!(answer(&head, body).await, expected, "{fields} {body}");
    }
}

#[tokio::test]
async fn a_lost_connection_is_not_an_answer() {
    let head = "206 Partial Content\r\nContent-Range: bytes 4-6/10\r\nContent-Length: 3";
    // The server sends no more, and the client stops to wait.
    let expected = (Err(RequestError::Transport), 2, false);
    assert_eq!(answer(head, "ab").await, expected);
    // Here it closes the connection.
    let expected = (Err(RequestError::Transport), 2, false);
    assert_eq!(answer(head, "\n ").await, expected);
    assert_eq!(read(b"\n ").await.0, refused(FRAMING));
    assert_eq!(read(b"").await, (Err(RequestError::Transport), 0, false));
}
