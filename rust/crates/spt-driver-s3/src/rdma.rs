//! S3 control messages for a registered whole-object GET or PUT. The
//! transport owns the registration for the lifetime of the request.
use super::{
    Client, Object, RequestError, Visitor,
    signing::Unmade,
    signing::{Extended, Names, Payload, Query},
};
use std::{fmt, time::SystemTime};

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
    /// See [RequestError::Expression](crate::RequestError::Expression).
    Expression(&'static str),
}

impl From<Unmade> for Error {
    fn from(Unmade(what): Unmade) -> Self {
        Self::Expression(what)
    }
}

impl From<Error> for RequestError {
    fn from(error: Error) -> Self {
        match error {
            Error::Quarantined | Error::InvalidPath | Error::Transport => Self::Transport,
            Error::Http(status) => Self::Http(status),
            Error::Declined => Self::RdmaDeclined,
            Error::Protocol => Self::RdmaProtocol,
            Error::Expression(what) => Self::Expression(what),
        }
    }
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

    pub fn bytes(&self) -> u32 {
        self.bytes
    }
}

/// A request whose payload moves outside of HTTP.
#[derive(Clone, Copy)]
struct Proposal<'a> {
    /// With the content as its body, which the request does not have.
    object: Extended<'a>,
    token: &'a Token,
}

struct Signed<'a>(Names<'a>);

impl fmt::Display for Signed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{};x-amz-rdma-token", self.0)
    }
}

impl Payload for Proposal<'_> {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        0
    }

    fn content(&self) -> &[u8] {
        self.object.content()
    }

    fn sha256(&self) -> Option<&[u8; 32]> {
        self.object.sha256()
    }

    fn signed(&self) -> impl fmt::Display {
        Signed(Names(self.object.headers))
    }

    fn each<'a>(&'a self, visit: &mut impl FnMut(&'a str, &'a str)) {
        self.object.each(visit);
        visit("x-amz-rdma-token", &self.token.value);
    }

    fn query(&self) -> Option<Query<'_>> {
        self.object.query()
    }
}

struct Reply<'a, V> {
    status: Option<Result<u32, Error>>,
    bytes: Option<Result<u32, Error>>,
    visit: &'a mut V,
}

impl<V: Visitor> Visitor for Reply<'_, V> {
    fn body(&mut self, part: &[u8]) {
        self.visit.body(part);
    }

    fn header(&mut self, name: &str, raw: &[u8]) {
        self.visit.header(name, raw);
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

impl<V> Reply<'_, V> {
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
    /// `content` is that of the registered memory if the service reads it.
    /// `visit` sees the reply, but never content that moved over RDMA.
    pub async fn propose(
        &mut self,
        op: Operation,
        object: Object<'_>,
        content: &[u8],
        token: &Token,
        policy: Policy,
        visit: &mut impl Visitor,
    ) -> Result<Receipt, Error> {
        let result = self.offer(op, object, content, token, policy, visit).await;
        let moved = result.map_err(RequestError::from);
        let _ = self.traced(moved, |receipt| match *receipt {
            Receipt::Transferred { bytes, .. } => bytes.into(),
            Receipt::HttpFallback { bytes } => bytes,
        });
        result
    }

    async fn offer(
        &mut self,
        op: Operation,
        object: Object<'_>,
        content: &[u8],
        token: &Token,
        policy: Policy,
        visit: &mut impl Visitor,
    ) -> Result<Receipt, Error> {
        let method = match op {
            Operation::Get => "GET",
            Operation::Put => "PUT",
        };
        self.prepare_object(method, object.path, object.version, &[])
            .map_err(|_| Error::InvalidPath)?;
        if op == Operation::Put
            && let Some(tracer) = &mut self.tracer
        {
            tracer.body = token.bytes.into();
        }
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            Proposal {
                object: object.extend(content, &mut self.query),
                token,
            },
            SystemTime::now(),
            &mut self.head,
        )?;
        let mut reply = Reply {
            status: None,
            bytes: None,
            visit,
        };
        let sent = self.converse(&[], &mut reply).await;
        let response = sent.map_err(|_| Error::Transport)?;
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
    use crate::signing::{Credentials, Secret, Signer, tests::both};
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn signed_empty_body_includes_the_remote_key() {
        // Independent Python hashlib/hmac vectors for the wire token.
        let token = Token::new(0xabcd, 64, 0x12345678, 7, 0x1234, 0xffffc0000207).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut signer = Signer::default();
        let mut out = String::new();
        let meta = [("x-amz-meta-a", "1"), ("x-amz-meta-b", "two")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()));
        for (version, method, id, headers, expected) in [
            (2, "PUT", "", 0, "LcUDEMPb/ybT7X9sD/myH+ZHAwM="),
            (2, "PUT", "", 2, "/GEGTNaU6pz00YeQcwd7kCpGtG8="),
            (2, "GET", "a/b=", 0, "pLF2jyTagrgktjkMl8gHIgC7yc4="),
            (
                4,
                "PUT",
                "",
                0,
                "8c25851abcbec5c32372cd3b83dc3b61c042ffcf925bc41669a1a0503e170157",
            ),
            (
                4,
                "GET",
                "",
                0,
                "a198057b3ff3895f56f75da5251865d6f7e77bdc5a091f87f3739ba46707b6e8",
            ),
            (
                4,
                "PUT",
                "",
                2,
                "76510d6f0d0ee9c6e9fecb033ab3230aff957f40255404f6ccd845d018d9ebd8",
            ),
            (
                4,
                "GET",
                "a/b=",
                0,
                "96ac6781e95e0e14c90eb67887fe352b2a927b0c414efe6cfb243dd80df8c289",
            ),
        ] {
            let creds = Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(version, "sample").unwrap(),
                options: None,
            };
            let object = Object {
                path: "",
                version: id,
                headers: &meta[..headers],
                sha256: None,
                part: None,
            };
            let mut encoded = String::new();
            let proposal = Proposal {
                object: object.extend(b"content", &mut encoded),
                token: &token,
            };
            both(
                &mut signer,
                &creds,
                method,
                "/bucket/k%20ey",
                proposal,
                now,
                &mut out,
            );
            let scheme = ["AWS example:", "Signature="][usize::from(version == 4)];
            assert!(
                out.ends_with(&format!("{scheme}{expected}\r\n\r\n")),
                "{out}"
            );
            assert!(out.contains("\r\nContent-Length: 0\r\n"));
            assert!(out.contains(&format!("\r\nx-amz-rdma-token:{}\r\n", token.as_str())));
            assert_eq!(out.contains("?versionId=a%2Fb%3D HTTP/1.1"), !id.is_empty());
            assert_eq!(out.contains("\r\nx-amz-meta-a:1\r\n"), headers > 0);
        }
    }
}
