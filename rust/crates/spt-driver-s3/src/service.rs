//! Requests to another service of AWS than S3 that belong to a step, with JSON
//! documents. They are signed with version 4 as all of those services want it:
//! with the digest of the document, and a path that is encoded once more.
use crate::{
    Client, RequestError, encode,
    options::Made,
    signing::{Credentials, EMPTY_HASH, Secret, Unmade, hex256},
};
use aws_lc_rs::{digest, hmac};
use spt_core::format_amz_utc;
use spt_http::Visitor;
use std::{fmt::Write, time::SystemTime};

const JSON: &str = "application/json";

#[derive(Clone, Copy, Debug)]
pub struct Call<'a> {
    /// As it is in a signature.
    pub service: &'a str,
    pub method: &'a str,
    /// Encoded, like the query, which has its arguments in alphabetical order.
    pub path: &'a str,
    pub query: &'a str,
    pub body: &'a [u8],
}

/// A whole answer, whatever its status is.
#[derive(Debug, Default)]
pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
}

/// Keeps a payload of a limited size.
#[derive(Debug, Default)]
pub struct Kept {
    pub body: Vec<u8>,
    most: usize,
    too_long: bool,
}

impl Kept {
    pub fn up_to(most: usize) -> Self {
        Self {
            most,
            ..Self::default()
        }
    }

    pub fn is_too_long(&self) -> bool {
        self.too_long
    }
}

impl Visitor for Kept {
    fn header(&mut self, _: &str, _: &[u8]) {}

    fn body(&mut self, part: &[u8]) {
        self.too_long |= part.len() > self.most - self.body.len();
        if !self.too_long {
            self.body.extend_from_slice(part);
        }
    }

    fn refuses(&self) -> bool {
        self.too_long
    }
}

/// Append `text` as one part of a path, or as a name or value of a query.
pub fn encode_part(text: &str, out: &mut String) {
    encode::<false>(text, out);
}

impl Client {
    /// Send a request to the service at the endpoint of this client, and keep
    /// up to `most` bytes of the answer.
    pub async fn call(&mut self, call: Call<'_>, most: usize) -> Result<Reply, RequestError> {
        (self.latency_us, self.ttfb_us) = (0, 0);
        self.acquire::<false>().await?;
        head(&self.credentials, call, SystemTime::now(), &mut self.head)?;
        let mut kept = Kept::up_to(most);
        let response = self.exchange(call.body, &mut kept).await?;
        Ok(Reply {
            status: response.status,
            body: kept.body,
        })
    }
}

fn hash(text: &[u8]) -> String {
    hex::encode(digest::digest(&digest::SHA256, text).as_ref())
}

fn head(
    credentials: &Credentials,
    call: Call<'_>,
    now: SystemTime,
    out: &mut String,
) -> Result<(), Unmade> {
    let Credentials {
        uid,
        region,
        host,
        fixed,
        key,
        options,
    } = credentials;
    let Secret::V4(secret) = key else {
        return Err(Unmade("needs version 4 of the signature"));
    };
    let Call {
        service,
        method,
        path,
        query,
        body,
    } = call;
    let live = options.as_ref().and_then(|options| options.live.as_ref());
    let made = live.map_or(Ok(Made::default()), |live| live.headers().map_err(Unmade))?;
    let (timestamp, day) = format_amz_utc(now);
    let timestamp = std::str::from_utf8(&timestamp).expect("ASCII UTC");
    let day = std::str::from_utf8(&day).expect("ASCII date");
    let digest = if body.is_empty() {
        EMPTY_HASH.to_owned()
    } else {
        hash(body)
    };

    out.clear();
    let (length, question) = (body.len(), if query.is_empty() { "" } else { "?" });
    write!(out, "{method} {path}{question}{query} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {length}\r\n{fixed}{}Content-Type: {JSON}\r\n", made.lines).unwrap();

    let own = options.iter().flat_map(|options| &options.signed);
    let own = own.chain(&made.signed);
    let mut signed: Vec<_> = own.map(|(k, v)| (k.as_str(), v.as_str())).collect();
    signed.extend([
        ("content-type", JSON),
        ("host", host),
        ("x-amz-content-sha256", &digest),
        ("x-amz-date", timestamp),
    ]);
    signed.sort_unstable();
    let names: Vec<_> = signed.iter().map(|(name, _)| *name).collect();
    let names = names.join(";");
    let mut text = format!("{method}\n");
    encode::<true>(path, &mut text);
    write!(text, "\n{query}\n").unwrap();
    for (name, value) in signed {
        writeln!(text, "{name}:{value}").unwrap();
    }
    write!(text, "\n{names}\n{digest}").unwrap();
    let scope = format!("{day}/{region}/{service}/aws4_request");
    let text = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        hash(text.as_bytes())
    );
    let parts = [day, region, service, "aws4_request"];
    let key = parts.iter().fold(secret.clone(), |key, part| {
        hmac::Key::new(
            hmac::HMAC_SHA256,
            hmac::sign(&key, part.as_bytes()).as_ref(),
        )
    });
    let signature = hex256(hmac::sign(&key, text.as_bytes()).as_ref());
    let signature = std::str::from_utf8(&signature).expect("hex");
    write!(out, "x-amz-date: {timestamp}\r\nx-amz-content-sha256: {digest}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={uid}/{scope}, SignedHeaders={names}, Signature={signature}\r\n\r\n").unwrap();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options::Options;
    use std::{
        sync::Arc,
        time::{Duration, UNIX_EPOCH},
    };

    #[test]
    fn a_path_is_encoded_twice_and_a_document_is_signed() {
        // Derived independently with Python hashlib and hmac.
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let own = ("x-amz-own".to_owned(), "a b".to_owned());
        for (own, signature) in [
            (
                vec![],
                "26a787cd63715b7df8c87b3c079676a040f91e204f09f010d7cbc1a0c0f8316f",
            ),
            (
                vec![own],
                "8a069b51a7c79e6eb02c456043a0ad19adbf5b6b6e768d6e03e03359b62ee1a2",
            ),
        ] {
            let options = (!own.is_empty()).then(|| Options {
                signed: own,
                ..Options::default()
            });
            let credentials = Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(4, "sample").unwrap(),
                options: options.map(Arc::new),
            };
            let mut path = "/tables/".to_owned();
            encode_part("arn:aws:s3tables:a/b", &mut path);
            let call = Call {
                service: "s3tables",
                method: "PUT",
                path: &path,
                query: "a=1&b=x%2Fy",
                body: br#"{"name":"t"}"#,
            };
            let mut out = String::new();
            head(&credentials, call, time, &mut out).unwrap();
            assert!(out.starts_with("PUT /tables/arn%3Aaws%3As3tables%3Aa%2Fb?a=1&b=x%2Fy HTTP/1.1\r\nHost: example.org:9000\r\nContent-Length: 12\r\nUser-Agent: spt\r\nContent-Type: application/json\r\n"), "{out}");
            assert!(
                out.contains(&format!("Signature={signature}\r\n\r\n")),
                "{out}"
            );
        }
    }

    #[test]
    fn a_long_answer_is_refused() {
        let mut kept = Kept::up_to(3);
        kept.body(b"abc");
        assert!(!kept.refuses() && kept.body == b"abc");
        kept.body(b"d");
        assert!(kept.refuses() && kept.is_too_long());
    }
}
