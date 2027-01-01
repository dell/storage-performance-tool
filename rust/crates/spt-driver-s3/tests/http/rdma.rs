use super::*;

#[tokio::test]
async fn proposals_require_preconnect_and_trust_only_final_response_headers() {
    use spt_driver_s3::{
        Object,
        rdma::{
            Error,
            Operation::{Get, Put},
            Policy, Receipt, Token,
        },
    };
    let strict = Policy::default();
    let fallback = Policy {
        fallback: true,
        ..strict
    };
    let legacy = Policy {
        allow_missing_bytes_header: true,
        ..strict
    };
    let ok = Ok(Receipt::Transferred {
        bytes: 64,
        assumed: false,
    });
    let protocol = Err(Error::Protocol);
    let cases = [
        (Put, strict, "200 OK", "X-Amz-Rdma-Reply: 200\r\n", "", ok),
        (
            Put,
            strict,
            "204 No Content",
            "x-amz-rdma-reply: 204\r\n",
            "",
            ok,
        ),
        (Put, fallback, "200 OK", "", "", Err(Error::Declined)),
        (
            Put,
            fallback,
            "200 OK",
            "x-amz-rdma-reply: 501\r\n",
            "err",
            Err(Error::Declined),
        ),
        (
            Put,
            strict,
            "200 OK",
            "x-amz-rdma-reply: 200\r\n",
            "err",
            protocol,
        ),
        (
            Get,
            strict,
            "200 OK",
            "x-amz-rdma-reply: 206\r\nx-amz-rdma-bytes-transferred: 64\r\n",
            "",
            ok,
        ),
        (
            Get,
            strict,
            "200 OK",
            "x-amz-rdma-reply: 200\r\n",
            "",
            protocol,
        ),
        (
            Get,
            legacy,
            "200 OK",
            "x-amz-rdma-reply: 200\r\n",
            "",
            Ok(Receipt::Transferred {
                bytes: 64,
                assumed: true,
            }),
        ),
        (
            Get,
            legacy,
            "200 OK",
            "x-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: -64\r\n",
            "",
            protocol,
        ),
        (
            Get,
            legacy,
            "200 OK",
            "x-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: 65\r\n",
            "",
            protocol,
        ),
        (
            Get,
            legacy,
            "200 OK",
            "x-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: 64\r\nx-amz-rdma-bytes-transferred: 64\r\n",
            "",
            protocol,
        ),
        (
            Get,
            strict,
            "200 OK",
            "x-amz-rdma-reply: 200\r\nx-amz-rdma-bytes-transferred: 64\r\n",
            "x",
            protocol,
        ),
        (
            Get,
            fallback,
            "200 OK",
            "x-amz-rdma-reply: 501\r\n",
            "data",
            Ok(Receipt::HttpFallback { bytes: 4 }),
        ),
        (
            Get,
            fallback,
            "200 OK",
            "",
            "data",
            Ok(Receipt::HttpFallback { bytes: 4 }),
        ),
        (
            Get,
            fallback,
            "202 Accepted",
            "",
            "data",
            Err(Error::Http(202)),
        ),
        (
            Get,
            fallback,
            "204 No Content",
            "",
            "",
            Err(Error::Http(204)),
        ),
        (Get, strict, "200 OK", "", "data", Err(Error::Declined)),
        (
            Get,
            fallback,
            "200 OK",
            "x-amz-rdma-reply: 501\r\nx-amz-rdma-reply: 200\r\n",
            "",
            protocol,
        ),
        (
            Get,
            fallback,
            "200 OK",
            "x-amz-rdma-reply: +200\r\n",
            "",
            protocol,
        ),
        (
            Get,
            fallback,
            "200 OK",
            "x-amz-rdma-reply: 500\r\n",
            "",
            protocol,
        ),
        (
            Get,
            fallback,
            "403 Denied",
            "x-amz-rdma-reply: 200\r\n",
            "private",
            Err(Error::Http(403)),
        ),
    ];
    let (listener, mut client) = setup(4, 3000).await;
    let token = Token::new(42, 64, 7, 0, 2, 1).unwrap();
    assert_eq!(
        client
            .propose(Put, Object::plain("/b/k"), &[], &token, strict, &mut ())
            .await,
        Err(Error::Transport)
    );
    assert_eq!(
        client
            .propose(Put, Object::plain("/b"), &[], &token, strict, &mut ())
            .await,
        Err(Error::InvalidPath)
    );
    let peer = tokio::spawn(async move {
        let mut stream = BufReader::new(listener.accept().await.unwrap().0);
        for (op, _, status, fields, body, _) in cases {
            let head = request(&mut stream).await;
            let method = if op == Get { "GET" } else { "PUT" };
            assert!(head.starts_with(&format!("{method} /b/k%20ey HTTP/1.1\r\n")));
            assert!(head.contains("Content-Length: 0\r\n"));
            assert!(head.contains("x-amz-rdma-token:000000000000002a:00000040:"));
            assert!(head.contains(";x-amz-rdma-token, Signature="));
            let reply = format!(
                "HTTP/1.1 103 Early Hints\r\nx-amz-rdma-reply: 501\r\n\r\nHTTP/1.1 {status}\r\n{fields}Content-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
        let head = request(&mut stream).await;
        assert!(!head.contains("rdma-token"));
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
    });
    client.connect().await.unwrap();
    for (op, policy, _, _, _, expected) in cases {
        assert_eq!(
            client
                .propose(op, Object::plain("/b/k ey"), &[], &token, policy, &mut ())
                .await,
            expected
        );
    }
    assert_eq!(client.request("GET", "/b/k", &[]).await.unwrap(), 2);
    peer.await.unwrap();
}
