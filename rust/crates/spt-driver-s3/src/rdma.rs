//! S3 control messages for a registered whole-object GET or PUT. The
//! transport owns the registration for the lifetime of the request.
use super::{Client, signing::Payload};
use std::time::SystemTime;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Get,
    Put,
}

#[derive(Clone, Copy, Default)]
pub struct Policy {
    pub fallback: bool,
    pub allow_missing_bytes_header: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    Transferred { bytes: u32, assumed: bool },
    HttpFallback { bytes: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Quarantined,
    InvalidPath,
    Transport,
    Http(u16),
    Declined,
    Protocol,
}

/// A remote memory capability. Keep it out of diagnostics, including Debug.
pub struct Token {
    value: String,
    bytes: u32,
}

impl Token {
    pub fn new(
        address: u64,
        bytes: u32,
        key: u32,
        lid: u16,
        number: u32,
        gid: u128,
    ) -> Option<Self> {
        if number > 0xff_ffff {
            return None;
        }
        let value =
            format!("{address:016x}:{bytes:08x}:{key:08x}:{lid:04x}:{number:06x}:1:{gid:032x}");
        Some(Self { value, bytes })
    }

    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl Payload for &Token {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        0
    }

    fn signed(&self) -> impl std::fmt::Display {
        "host;x-amz-content-sha256;x-amz-date;x-amz-rdma-token"
    }

    fn extra(&self, out: &mut String, end: &str) {
        out.push_str("x-amz-rdma-token:");
        out.push_str(&self.value);
        out.push_str(end);
    }
}

#[derive(Default)]
struct Reply {
    status: Option<Result<u32, Error>>,
    bytes: Option<Result<u32, Error>>,
}

impl spt_http::Visitor for Reply {
    fn header(&mut self, name: &str, raw: &[u8]) {
        let field = if name.eq_ignore_ascii_case("x-amz-rdma-reply") {
            &mut self.status
        } else if name.eq_ignore_ascii_case("x-amz-rdma-bytes-transferred") {
            &mut self.bytes
        } else {
            return;
        };
        let value = raw.trim_ascii();
        // Never choose between conflicting claims, or treat invalid as absent.
        *field = Some(
            if field.is_some() || value.len() > 19 || !value.iter().all(u8::is_ascii_digit) {
                Err(Error::Protocol)
            } else {
                std::str::from_utf8(value)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error::Protocol)
            },
        );
    }
}

impl Reply {
    fn classify(
        self,
        op: Operation,
        requested: u32,
        body: u64,
        policy: Policy,
    ) -> Result<Receipt, Error> {
        match self.status.transpose()? {
            None | Some(501) => {
                return if op == Operation::Get && policy.fallback {
                    Ok(Receipt::HttpFallback { bytes: body })
                } else {
                    Err(Error::Declined)
                };
            }
            Some(200 | 204 | 206) if body == 0 => {}
            _ => return Err(Error::Protocol),
        }
        let assumed = match op {
            Operation::Put => false,
            Operation::Get => match self.bytes.transpose()? {
                Some(n) if n == requested => false,
                None if policy.allow_missing_bytes_header => true,
                _ => return Err(Error::Protocol),
            },
        };
        Ok(Receipt::Transferred {
            bytes: requested,
            assumed,
        })
    }
}

impl Client {
    /// Send one signed proposal on a preconnected client with no HTTP payload. A refusal never
    /// replays the request. A fallback read accounts for its HTTP body only.
    pub async fn propose(
        &mut self,
        op: Operation,
        path: &str,
        token: &Token,
        policy: Policy,
    ) -> Result<Receipt, Error> {
        let method = match op {
            Operation::Get => "GET",
            Operation::Put => "PUT",
        };
        if self
            .prepare_path(method, path, &[])
            .map_err(|_| Error::InvalidPath)?
        {
            return Err(Error::InvalidPath);
        }
        self.signer.headers(
            &self.config.credentials,
            method,
            &self.path,
            token,
            SystemTime::now(),
            &mut self.head,
        );
        let mut reply = Reply::default();
        let response = self
            .connection
            .request_connected_visited(self.head.as_bytes(), &[], &mut reply)
            .await
            .map_err(|_| Error::Transport)?;
        self.latency_us = response.latency_us;
        self.ttfb_us = response.ttfb_us;
        if !(200..300).contains(&response.status) {
            return Err(Error::Http(response.status));
        }
        match reply.classify(op, token.bytes, response.bytes, policy)? {
            // An object read over HTTP follows the rules of every other GET.
            Receipt::HttpFallback { .. } if response.status != 200 => {
                Err(Error::Http(response.status))
            }
            receipt => Ok(receipt),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signing::{Credentials, Secret, Signer};
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn signed_empty_body_includes_the_remote_key() {
        // Independent Python hashlib/hmac vectors for the wire token.
        let token = Token::new(0xabcd, 64, 0x12345678, 7, 0x1234, 0xffffc0000207).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut signer = Signer::default();
        let mut out = String::new();
        for (version, method, expected) in [
            (
                2,
                "PUT",
                "Authorization: AWS example:LcUDEMPb/ybT7X9sD/myH+ZHAwM=",
            ),
            (
                4,
                "PUT",
                "Signature=8c25851abcbec5c32372cd3b83dc3b61c042ffcf925bc41669a1a0503e170157",
            ),
            (
                4,
                "GET",
                "Signature=a198057b3ff3895f56f75da5251865d6f7e77bdc5a091f87f3739ba46707b6e8",
            ),
        ] {
            let creds = Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                agent: "spt".into(),
                key: Secret::new(version, "sample").unwrap(),
            };
            signer.headers(&creds, method, "/bucket/k%20ey", &token, now, &mut out);
            assert!(out.ends_with(&format!("{expected}\r\n\r\n")));
            assert!(out.contains("\r\nContent-Length: 0\r\n"));
            assert!(out.contains(&format!("\r\nx-amz-rdma-token:{}\r\n", token.as_str())));
        }
    }
}
