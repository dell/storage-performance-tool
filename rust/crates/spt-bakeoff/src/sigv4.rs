//! Exact v5.17.4 AWS Signature Version 4 request builder (`S3StorageDriver.java`).
//!
//! Wire invariants matched:
//! - Path-style HTTP/1.1 (`PUT /<bucket>/<key>`, `GET /<bucket>/<key>`)
//! - NO `Connection` header and NO `Date` header (stripped by `S3StorageDriver.java:435-436, 3328-3339`)
//! - Signed headers strictly `host;x-amz-content-sha256;x-amz-date` (`S3StorageDriver.java:3406-3424`)
//! - `x-amz-content-sha256`: `UNSIGNED-PAYLOAD` for PUT (`len > 0`), empty SHA-256 for GET / `len == 0`
//! - Per-thread daily signing key cache (`SigningKeyCreateFunction`)

use aws_lc_rs::{digest, hmac};
use spt_core::{OpType, format_amz_utc};
use std::io::Write;
use std::time::SystemTime;

pub const EMPTY_BODY_SHA256: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
pub const DEFAULT_USER_AGENT: &str = "spt/6.0.0-alpha.0";

#[derive(Clone)]
pub struct SigV4Credentials {
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub host_header: String,
}

/// Per-connection / per-thread daily signing key cache (zero allocations in steady state).
pub struct SigV4Signer {
    creds: SigV4Credentials,
    cached_day: [u8; 8],
    cached_key: Option<hmac::Key>,
    canonical_buf: Vec<u8>,
    string_to_sign_buf: Vec<u8>,
}

impl SigV4Signer {
    pub fn new(creds: SigV4Credentials) -> Self {
        Self {
            creds,
            cached_day: [0u8; 8],
            cached_key: None,
            canonical_buf: Vec::with_capacity(512),
            string_to_sign_buf: Vec::with_capacity(256),
        }
    }

    fn signing_key(&mut self, day: &[u8; 8]) -> &hmac::Key {
        if self.cached_key.is_none() || &self.cached_day != day {
            let mut k_secret = Vec::with_capacity(4 + self.creds.secret_key.len());
            k_secret.extend_from_slice(b"AWS4");
            k_secret.extend_from_slice(self.creds.secret_key.as_bytes());

            let k_date = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &k_secret), day);
            let k_region = hmac::sign(
                &hmac::Key::new(hmac::HMAC_SHA256, k_date.as_ref()),
                self.creds.region.as_bytes(),
            );
            let k_service =
                hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, k_region.as_ref()), b"s3");
            let k_signing = hmac::sign(
                &hmac::Key::new(hmac::HMAC_SHA256, k_service.as_ref()),
                b"aws4_request",
            );

            self.cached_day = *day;
            self.cached_key = Some(hmac::Key::new(hmac::HMAC_SHA256, k_signing.as_ref()));
        }
        self.cached_key.as_ref().expect("signing key populated")
    }

    /// Computes `(amz_date, payload_hash, auth_header_value)` without allocating on steady-state calls
    /// when formatting directly into `out`.
    pub fn write_http1_request_headers(
        &mut self,
        op_type: OpType,
        uri_path: &str,
        content_len: usize,
        out: &mut Vec<u8>,
    ) {
        let method = match op_type {
            OpType::Create | OpType::Update => "PUT",
            OpType::Read => "GET",
            OpType::Stat => "HEAD",
            OpType::Delete => "DELETE",
            _ => "GET",
        };
        let payload_hash = if matches!(op_type, OpType::Create | OpType::Update) && content_len > 0
        {
            UNSIGNED_PAYLOAD
        } else {
            EMPTY_BODY_SHA256
        };

        let (amz_date, day) = format_amz_utc(SystemTime::now());
        let amz_date_str = std::str::from_utf8(&amz_date).expect("ascii");
        let day_str = std::str::from_utf8(&day).expect("ascii");

        // 1. Canonical Request (only host, x-amz-content-sha256, x-amz-date signed)
        self.canonical_buf.clear();
        let _ = write!(
            &mut self.canonical_buf,
            "{method}\n{uri_path}\n\nhost:{}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date_str}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_hash}",
            self.creds.host_header
        );
        let canonical_hash = digest::digest(&digest::SHA256, &self.canonical_buf);
        let mut canonical_hex = [0u8; 64];
        hex::encode_to_slice(canonical_hash.as_ref(), &mut canonical_hex).expect("hex 64");
        let canonical_hex_str = std::str::from_utf8(&canonical_hex).expect("ascii");

        // 2. String to Sign
        self.string_to_sign_buf.clear();
        let _ = write!(
            &mut self.string_to_sign_buf,
            "AWS4-HMAC-SHA256\n{amz_date_str}\n{day_str}/{}/s3/aws4_request\n{canonical_hex_str}",
            self.creds.region
        );

        // 3. Signature using cached daily key
        let mut sts_copy = [0u8; 256];
        let sts_len = self.string_to_sign_buf.len();
        sts_copy[..sts_len].copy_from_slice(&self.string_to_sign_buf);
        let key = self.signing_key(&day);
        let sig = hmac::sign(key, &sts_copy[..sts_len]);
        let mut sig_hex = [0u8; 64];
        hex::encode_to_slice(sig.as_ref(), &mut sig_hex).expect("hex 64");
        let sig_hex_str = std::str::from_utf8(&sig_hex).expect("ascii");

        // 4. Write exact HTTP/1.1 request head (no Connection, no Date header)
        out.clear();
        let _ = write!(
            out,
            "{method} {uri_path} HTTP/1.1\r\nHost: {}\r\nContent-Length: {content_len}\r\nUser-Agent: {DEFAULT_USER_AGENT}\r\nx-amz-date: {amz_date_str}\r\nx-amz-content-sha256: {payload_hash}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={}/{day_str}/{}/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig_hex_str}\r\n\r\n",
            self.creds.host_header, self.creds.access_key, self.creds.region
        );
    }

    /// Computes header tuples for hyper-based arm R3 with identical SigV4 semantics.
    pub fn build_hyper_headers(
        &mut self,
        op_type: OpType,
        uri_path: &str,
        content_len: usize,
    ) -> (String, &'static str, String) {
        let method = match op_type {
            OpType::Create | OpType::Update => "PUT",
            OpType::Read => "GET",
            _ => "GET",
        };
        let payload_hash = if matches!(op_type, OpType::Create | OpType::Update) && content_len > 0
        {
            UNSIGNED_PAYLOAD
        } else {
            EMPTY_BODY_SHA256
        };
        let (amz_date, day) = format_amz_utc(SystemTime::now());
        let amz_date_str = std::str::from_utf8(&amz_date).expect("ascii").to_string();
        let day_str = std::str::from_utf8(&day).expect("ascii");

        self.canonical_buf.clear();
        let _ = write!(
            &mut self.canonical_buf,
            "{method}\n{uri_path}\n\nhost:{}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date_str}\n\nhost;x-amz-content-sha256;x-amz-date\n{payload_hash}",
            self.creds.host_header
        );
        let canonical_hash = digest::digest(&digest::SHA256, &self.canonical_buf);
        let mut canonical_hex = [0u8; 64];
        hex::encode_to_slice(canonical_hash.as_ref(), &mut canonical_hex).expect("hex 64");
        let canonical_hex_str = std::str::from_utf8(&canonical_hex).expect("ascii");

        self.string_to_sign_buf.clear();
        let _ = write!(
            &mut self.string_to_sign_buf,
            "AWS4-HMAC-SHA256\n{amz_date_str}\n{day_str}/{}/s3/aws4_request\n{canonical_hex_str}",
            self.creds.region
        );
        let mut sts_copy = [0u8; 256];
        let sts_len = self.string_to_sign_buf.len();
        sts_copy[..sts_len].copy_from_slice(&self.string_to_sign_buf);
        let key = self.signing_key(&day);
        let sig = hmac::sign(key, &sts_copy[..sts_len]);
        let mut sig_hex = [0u8; 64];
        hex::encode_to_slice(sig.as_ref(), &mut sig_hex).expect("hex 64");
        let sig_hex_str = std::str::from_utf8(&sig_hex).expect("ascii");

        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{day_str}/{}/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig_hex_str}",
            self.creds.access_key, self.creds.region
        );
        (amz_date_str, payload_hash, auth)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headers_omit_connection_and_date_and_sign_only_host_and_x_amz() {
        let mut signer = SigV4Signer::new(SigV4Credentials {
            access_key: "testkey".into(),
            secret_key: "testsecret".into(),
            region: "us-east-1".into(),
            host_header: "127.0.0.1:8333".into(),
        });
        let mut buf = Vec::new();
        signer.write_http1_request_headers(OpType::Create, "/bucket/obj1", 4096, &mut buf);
        let text = String::from_utf8(buf).unwrap();
        assert!(text.starts_with("PUT /bucket/obj1 HTTP/1.1\r\n"));
        assert!(!text.contains("\r\nConnection:"));
        assert!(!text.contains("\r\nDate:"));
        assert!(text.contains("x-amz-content-sha256: UNSIGNED-PAYLOAD\r\n"));
        assert!(text.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="));

        let mut get_buf = Vec::new();
        signer.write_http1_request_headers(OpType::Read, "/bucket/obj1", 0, &mut get_buf);
        let get_text = String::from_utf8(get_buf).unwrap();
        assert!(get_text.contains(&format!("x-amz-content-sha256: {EMPTY_BODY_SHA256}\r\n")));
    }
}
