//! Path-style S3 signing. The request target and Host are final before
//! signing. Only the daily V4 key changes on a connection.

use aws_lc_rs::{digest, hmac};
use base64::{Engine, engine::general_purpose::STANDARD};
use httpdate::HttpDate;
use spt_core::format_amz_utc;
use std::fmt::Write;
use std::time::SystemTime;

const EMPTY_HASH: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const V4_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

pub(super) struct Credentials {
    pub uid: String,
    pub region: String,
    pub host: String,
    pub agent: String,
    pub key: Secret,
}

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

impl Signer {
    pub fn headers(
        &mut self,
        credentials: &Credentials,
        method: &str,
        path: &str,
        length: usize,
        now: SystemTime,
        out: &mut String,
    ) {
        let Credentials {
            uid,
            region,
            host,
            agent,
            key,
        } = credentials;
        out.clear();
        write!(out, "{method} {path} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {length}\r\nUser-Agent: {agent}\r\n").unwrap();
        let buf = &mut self.scratch;
        buf.clear();
        match key {
            Secret::V2(secret) => {
                let date = HttpDate::from(now);
                write!(buf, "{method}\n\n\n{date}\n{path}").unwrap();
                let signature = hmac::sign(secret, buf.as_bytes());
                write!(out, "Date: {date}\r\nAuthorization: AWS {uid}:").unwrap();
                STANDARD.encode_string(signature.as_ref(), out);
                out.push_str("\r\n\r\n");
            }
            Secret::V4(secret) => {
                let (timestamp, day) = format_amz_utc(now);
                let timestamp = std::str::from_utf8(&timestamp).expect("ASCII UTC");
                let date = std::str::from_utf8(&day).expect("ASCII date");
                let payload = if length == 0 {
                    EMPTY_HASH
                } else {
                    "UNSIGNED-PAYLOAD"
                };
                write!(buf, "{method}\n{path}\n\nhost:{host}\nx-amz-content-sha256:{payload}\nx-amz-date:{timestamp}\n\n{V4_HEADERS}\n{payload}").unwrap();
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
                write!(out, "x-amz-date: {timestamp}\r\nx-amz-content-sha256: {payload}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={uid}/{date}/{region}/s3/aws4_request, SignedHeaders={V4_HEADERS}, Signature={signature}\r\n\r\n").unwrap();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn independent_hmac_vectors_and_daily_rollover() {
        // Fixed vectors derived independently with Python hashlib and hmac.
        let mut c = Credentials {
            uid: "example".into(),
            region: "eu-west-2".into(),
            host: "example.org:9000".into(),
            agent: "spt".into(),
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
