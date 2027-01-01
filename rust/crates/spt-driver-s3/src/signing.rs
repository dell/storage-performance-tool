//! Path-style S3 signing. The request target and Host are final before
//! signing. Only the daily V4 key changes on a connection.

use aws_lc_rs::{digest, hmac};
use base64::{Engine, engine::general_purpose::STANDARD};
use httpdate::HttpDate;
use spt_core::format_amz_utc;
use std::fmt::{self, Display, Write};
use std::time::SystemTime;

const EMPTY_HASH: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const V4_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

pub(super) struct Credentials {
    pub uid: String,
    pub region: String,
    pub host: String,
    /// Header lines that every request has and that nobody signs.
    pub fixed: String,
    pub key: Secret,
}

#[derive(Clone)]
pub(super) enum Secret {
    V2(hmac::Key),
    V4(hmac::Key),
}

impl Secret {
    pub fn new(version: i32, secret: &str) -> Result<Self, String> {
        match version {
            2 => Ok(Self::V2(hmac::Key::new(
                hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY,
                secret.as_bytes(),
            ))),
            4 => Ok(Self::V4(hmac::Key::new(
                hmac::HMAC_SHA256,
                format!("AWS4{secret}").as_bytes(),
            ))),
            _ => Err("storage.auth.version must be 2 or 4".into()),
        }
    }
}

#[derive(Default)]
pub(super) struct Signer {
    cached: Option<([u8; 8], hmac::Key)>,
    scratch: String,
}

fn derive(key: &hmac::Key, value: &[u8]) -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, hmac::sign(key, value).as_ref())
}

fn hex256(value: &[u8]) -> [u8; 64] {
    let mut out = [0; 64];
    hex::encode_to_slice(value, &mut out).expect("SHA-256 is 32 bytes");
    out
}

/// Ordinary requests specialize to a byte count with no extra headers.
pub(super) trait Payload {
    const EXTRA: bool = false;
    fn length(&self) -> usize;
    /// Names of the signed headers in alphabetical order.
    fn signed(&self) -> impl Display {
        V4_HEADERS
    }
    fn extra(&self, _out: &mut String, _end: &str) {}
    /// Headers that are not signed.
    fn unsigned(&self, _out: &mut String) {}
    /// The digest of a payload that is not an object. This has to be signed.
    fn document(&self) -> Option<&str> {
        None
    }
    /// What follows the path in the request line.
    fn query(&self) -> Option<Query<'_>> {
        None
    }
}

#[derive(Clone, Copy)]
pub(super) struct Query<'a> {
    /// Encoded, with the parameters in alphabetical order.
    pub encoded: &'a str,
    /// A name and a raw value, the only part that version 2 signs.
    pub resource: (&'static str, &'a str),
}

impl Payload for usize {
    fn length(&self) -> usize {
        *self
    }
}

/// A request without a payload, for the bytes `first` to `last` of an object.
pub(super) struct Part {
    pub first: u64,
    pub last: u64,
}

impl Payload for Part {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        0
    }

    // As in v5 and the AWS SDKs.
    fn unsigned(&self, out: &mut String) {
        write!(out, "Range: bytes={}-{}\r\n", self.first, self.last).unwrap();
    }
}

/// `headers` have lower-case names after `x-amz-date`, in order.
pub(super) struct Extended<'a> {
    pub length: usize,
    pub query: Option<Query<'a>>,
    pub headers: &'a [(String, String)],
}

/// An XML document with its digest, for the operation that `query` names.
pub(super) struct Document<'a> {
    pub length: usize,
    pub query: Query<'a>,
    pub md5: &'a str,
}

const XML: &str = "application/xml";

impl Payload for Document<'_> {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        self.length
    }

    fn signed(&self) -> impl Display {
        "content-md5;content-type;host;x-amz-content-sha256;x-amz-date"
    }

    fn document(&self) -> Option<&str> {
        Some(self.md5)
    }

    fn query(&self) -> Option<Query<'_>> {
        Some(self.query)
    }
}

pub(super) struct Names<'a>(pub &'a [(String, String)]);

impl Display for Names<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(V4_HEADERS)?;
        self.0.iter().try_for_each(|(name, _)| write!(f, ";{name}"))
    }
}

impl Payload for Extended<'_> {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        self.length
    }

    fn signed(&self) -> impl Display {
        Names(self.headers)
    }

    fn extra(&self, out: &mut String, end: &str) {
        for part in self.headers.iter().flat_map(|(k, v)| [k, ":", v, end]) {
            out.push_str(part);
        }
    }

    fn query(&self) -> Option<Query<'_>> {
        self.query
    }
}

impl Signer {
    pub fn headers<P: Payload>(
        &mut self,
        credentials: &Credentials,
        method: &str,
        path: &str,
        payload: P,
        now: SystemTime,
        out: &mut String,
    ) {
        let Credentials {
            uid,
            region,
            host,
            fixed,
            key,
        } = credentials;
        let length = payload.length();
        let signed = payload.signed();
        out.clear();
        let query = payload.query();
        if P::EXTRA {
            write!(out, "{method} {path}").unwrap();
            if let Some(query) = query {
                write!(out, "?{}", query.encoded).unwrap();
            }
            write!(
                out,
                " HTTP/1.1\r\nHost: {host}\r\nContent-Length: {length}\r\n{fixed}"
            )
            .unwrap();
            if let Some(md5) = payload.document() {
                write!(out, "Content-MD5: {md5}\r\nContent-Type: {XML}\r\n").unwrap();
            }
            payload.extra(out, "\r\n");
            payload.unsigned(out);
        } else {
            write!(
                out,
                "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {length}\r\n{fixed}"
            )
            .unwrap();
        }
        let buf = &mut self.scratch;
        buf.clear();
        match key {
            Secret::V2(secret) => {
                let date = HttpDate::from(now);
                if P::EXTRA {
                    let (md5, kind) = payload.document().map_or(("", ""), |md5| (md5, XML));
                    write!(buf, "{method}\n{md5}\n{kind}\n{date}\n").unwrap();
                    payload.extra(buf, "\n");
                    buf.push_str(path);
                    if let Some(Query { resource, .. }) = query {
                        buf.extend([resource.0, resource.1]);
                    }
                } else {
                    write!(buf, "{method}\n\n\n{date}\n{path}").unwrap();
                }
                let signature = hmac::sign(secret, buf.as_bytes());
                write!(out, "Date: {date}\r\nAuthorization: AWS {uid}:").unwrap();
                STANDARD.encode_string(signature.as_ref(), out);
                out.push_str("\r\n\r\n");
            }
            Secret::V4(secret) => {
                let (timestamp, day) = format_amz_utc(now);
                let timestamp = std::str::from_utf8(&timestamp).expect("ASCII UTC");
                let date = std::str::from_utf8(&day).expect("ASCII date");
                let hash_header = if length == 0 {
                    EMPTY_HASH
                } else {
                    "UNSIGNED-PAYLOAD"
                };
                if P::EXTRA {
                    write!(buf, "{method}\n{path}\n").unwrap();
                    if let Some(query) = query {
                        buf.push_str(query.encoded);
                    }
                    buf.push('\n');
                    if let Some(md5) = payload.document() {
                        write!(buf, "content-md5:{md5}\ncontent-type:{XML}\n").unwrap();
                    }
                    write!(
                        buf,
                        "host:{host}\nx-amz-content-sha256:{hash_header}\nx-amz-date:{timestamp}\n"
                    )
                    .unwrap();
                    payload.extra(buf, "\n");
                    write!(buf, "\n{signed}\n{hash_header}").unwrap();
                } else {
                    write!(buf, "{method}\n{path}\n\nhost:{host}\nx-amz-content-sha256:{hash_header}\nx-amz-date:{timestamp}\n\n{signed}\n{hash_header}").unwrap();
                }
                let hash = hex256(digest::digest(&digest::SHA256, buf.as_bytes()).as_ref());
                let hash = std::str::from_utf8(&hash).expect("hex");
                buf.clear();
                write!(
                    buf,
                    "AWS4-HMAC-SHA256\n{timestamp}\n{date}/{region}/s3/aws4_request\n{hash}"
                )
                .unwrap();
                if self
                    .cached
                    .as_ref()
                    .is_none_or(|(cached, _)| cached != &day)
                {
                    let daily = derive(secret, &day);
                    let regional = derive(&daily, region.as_bytes());
                    let service = derive(&regional, b"s3");
                    self.cached = Some((day, derive(&service, b"aws4_request")));
                }
                let key = &self.cached.as_ref().expect("daily key set").1;
                let signature = hex256(hmac::sign(key, buf.as_bytes()).as_ref());
                let signature = std::str::from_utf8(&signature).expect("hex");
                write!(out, "x-amz-date: {timestamp}\r\nx-amz-content-sha256: {hash_header}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={uid}/{date}/{region}/s3/aws4_request, SignedHeaders={signed}, Signature={signature}\r\n\r\n").unwrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn a_path_stays_in_its_line() {
        let mut out = String::new();
        crate::encode::<true>("/b\r\n ?/ü", &mut out);
        assert_eq!(out, "/b%0D%0A%20%3F/%C3%BC");
    }

    #[test]
    fn a_range_is_sent_without_a_signature() {
        let credentials = |version| Credentials {
            uid: "user".into(),
            region: "us-east-1".into(),
            host: "localhost".into(),
            fixed: "User-Agent: spt\r\n".into(),
            key: Secret::new(version, "secret").unwrap(),
        };
        for version in [2, 4] {
            let (mut ranged, mut whole) = (String::new(), String::new());
            let credentials = credentials(version);
            let part = Part { first: 3, last: 9 };
            let mut signer = Signer::default();
            signer.headers(&credentials, "GET", "/b/k", part, UNIX_EPOCH, &mut ranged);
            signer.headers(&credentials, "GET", "/b/k", 0, UNIX_EPOCH, &mut whole);
            assert!(ranged.contains("\r\nRange: bytes=3-9\r\n"));
            assert_eq!(ranged.replace("Range: bytes=3-9\r\n", ""), whole);
        }
    }

    #[test]
    fn a_document_is_signed_with_its_digest_and_type() {
        // Derived independently with Python hashlib and hmac.
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let md5 = "1B2M2Y8AsgTpgAmY7PhCfg==";
        for (version, expected) in [
            (2, "AWS user:6LRc5ItSySPyOdW3OQHI4oc+ZWI=\r\n"),
            (
                4,
                "5e792c7ebb963fd7168267e39b36fc8122a99fb52ceb6d140673bb3dbf83e0b9",
            ),
        ] {
            let credentials = Credentials {
                uid: "user".into(),
                region: "us-east-1".into(),
                host: "localhost:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(version, "secret").unwrap(),
            };
            let query = Query {
                encoded: "delete=",
                resource: ("?delete", ""),
            };
            let payload = Document {
                length: 8,
                query,
                md5,
            };
            let mut out = String::new();
            Signer::default().headers(&credentials, "POST", "/b", payload, time, &mut out);
            assert!(out.starts_with("POST /b?delete= HTTP/1.1\r\n"), "{out}");
            assert!(out.contains("\r\nContent-MD5: 1B2M2Y8AsgTpgAmY7PhCfg==\r\n"));
            assert!(out.contains("\r\nContent-Type: application/xml\r\n"));
            assert!(out.contains(expected), "{out}");
        }
    }

    #[test]
    fn versions_and_metadata_are_signed() {
        // Derived independently with Python hashlib and hmac.
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let headers = [("x-amz-meta-a", "1"), ("x-amz-meta-b", "two")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()));
        let mut signer = Signer::default();
        let mut out = String::new();
        let id = Some(("versionId=a%2Fb%3D", ("?versionId=", "a/b=")));
        for (version, length, id, count, expected) in [
            (
                4,
                8,
                None,
                2,
                "81d7b4e72eef318feba8a5c986f6395f10b79fb323ce876c0a099d26809ec694",
            ),
            (
                4,
                0,
                id,
                0,
                "0444b26cb135a4a042d44f8cb74fd99bcef714942821551d4af5203ec91e396f",
            ),
            (
                4,
                8,
                id,
                2,
                "2928fe951aa3bc8215f73c73442f12db7e4402c6b911a86c1b64d37a1bc6a24a",
            ),
            (2, 8, None, 2, "sJayRCTPOQajVCzFTkP+ddgXuA4="),
            (2, 8, id, 2, "ZSnFvL1bpXWtAD4xUGXJKnjXtBo="),
            (2, 0, id, 0, "qWXGX0NCGRJb/qFMvrdRb9fCT+o="),
        ] {
            let creds = Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(version, "sample").unwrap(),
            };
            let request = Extended {
                length,
                query: id.map(|(encoded, resource)| Query { encoded, resource }),
                headers: &headers[..count],
            };
            signer.headers(&creds, "PUT", "/bucket/k%20ey", request, time, &mut out);
            assert!(out.ends_with(&format!("{expected}\r\n\r\n")), "{out}");
            let target = match id {
                Some((encoded, _)) => {
                    format!("PUT /bucket/k%20ey?{encoded} HTTP/1.1\r\n")
                }
                None => "PUT /bucket/k%20ey HTTP/1.1\r\n".into(),
            };
            assert!(out.starts_with(&target));
            assert_eq!(
                out.contains("\r\nx-amz-meta-a:1\r\nx-amz-meta-b:two\r\n"),
                count == 2
            );
        }
    }

    #[test]
    fn listings_are_signed_with_their_query() {
        // Derived independently with Python hashlib and hmac.
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut signer = Signer::default();
        let (mut out, mut encoded) = (String::new(), String::new());
        for (version, versions, expected) in [
            (
                4,
                false,
                "6bfd29b3edb514e18847ed3b0bf76185f6fe88db3c8f5f318343b4f175cf081e",
            ),
            (
                4,
                true,
                "931756a5cc455afff33dc1abaf1c0820c06bbd68537bf4c0b45cfd8d9f59d1e1",
            ),
            (2, false, "VqBj6MjXO99sdhQHCkAkeDIqe/g="),
            (2, true, "JeER9Oiruk3jZD8GglA22ZCSdUY="),
        ] {
            let creds = Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(version, "sample").unwrap(),
            };
            let request = crate::list::Request {
                prefix: "a/b",
                delimiter: "",
                versions,
                max_keys: 1000,
                position: &Default::default(),
            };
            let payload = Extended {
                length: 0,
                query: Some(request.query(&mut encoded)),
                headers: &[],
            };
            signer.headers(&creds, "GET", "/bucket", payload, time, &mut out);
            assert!(out.ends_with(&format!("{expected}\r\n\r\n")), "{out}");
            let target = if versions {
                "max-keys=1000&prefix=a%2Fb&versions="
            } else {
                "list-type=2&max-keys=1000&prefix=a%2Fb"
            };
            assert!(out.starts_with(&format!("GET /bucket?{target} HTTP/1.1\r\n")));
        }
    }

    #[test]
    fn independent_hmac_vectors_and_daily_rollover() {
        // Fixed vectors derived independently with Python hashlib and hmac.
        let mut c = Credentials {
            uid: "example".into(),
            region: "eu-west-2".into(),
            host: "example.org:9000".into(),
            fixed: "User-Agent: spt\r\n".into(),
            key: Secret::new(2, "sample").unwrap(),
        };
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut signer = Signer::default();
        let mut out = String::new();
        signer.headers(&c, "PUT", "/bucket/k%20ey", 8, time, &mut out);
        assert!(out.ends_with("Date: Tue, 14 Nov 2023 22:13:20 GMT\r\nAuthorization: AWS example:4QBNW3R8HSJO2u3zYqIbjt6kuJk=\r\n\r\n"));
        c.key = Secret::new(4, "sample").unwrap();
        for (method, length, offset, expected) in [
            (
                "PUT",
                8,
                0,
                "401885176a4159e92c27abe3f82c6d69d0eef2c5fcb5cbef5c405cada5e750ec",
            ),
            (
                "GET",
                0,
                0,
                "8349faf1a87ef6b1c074036fb904877029ee770b5442e8f769b27b9006340504",
            ),
            (
                "GET",
                0,
                86400,
                "aa37ab44b5974a78a5d17b21a1e14ab844214e8215d671cae3c0ce1f526f4756",
            ),
        ] {
            signer.headers(
                &c,
                method,
                "/bucket/k%20ey",
                length,
                time + Duration::from_secs(offset),
                &mut out,
            );
            assert!(out.ends_with(&format!("Signature={expected}\r\n\r\n")));
            assert!(!out.contains("\r\nDate:"));
        }
    }
}
