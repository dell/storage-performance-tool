//! Path-style S3 signing. The request target and Host are final before
//! signing. Only the daily V4 key changes on a connection.

use crate::options::{Checksum, Made, Options};
use aws_lc_rs::{digest, hmac};
use base64::{Engine, engine::general_purpose::STANDARD};
use httpdate::HttpDate;
use spt_core::format_amz_utc;
use std::collections::HashMap;
use std::fmt::{self, Display, Write};
use std::sync::Arc;
use std::time::SystemTime;

pub(super) const EMPTY_HASH: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const V4_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

pub(super) struct Credentials {
    pub uid: String,
    pub region: String,
    pub host: String,
    /// Header lines that every request has and that nobody signs.
    pub fixed: String,
    pub key: Secret,
    /// What few steps add, if this one does.
    pub options: Option<Arc<Options>>,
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

/// The key of the last day.
type Daily = Option<([u8; 8], hmac::Key)>;

#[derive(Default)]
pub(super) struct Signer {
    cached: Daily,
    scratch: String,
    /// The same for each of several users.
    users: HashMap<usize, Daily>,
}

fn derive(key: &hmac::Key, value: &[u8]) -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, hmac::sign(key, value).as_ref())
}

pub(super) fn hex256(value: &[u8]) -> [u8; 64] {
    let mut out = [0; 64];
    hex::encode_to_slice(value, &mut out).expect("SHA-256 is 32 bytes");
    out
}

/// Why a request cannot be made. Only expressions in the settings can have
/// such a value.
#[derive(Debug)]
pub(super) struct Unmade(pub &'static str);

/// Ordinary requests specialize to a byte count with no extra headers.
pub(super) trait Payload {
    const EXTRA: bool = false;
    /// Whether the request is for an object or bucket as such, and so has the
    /// arguments of the step.
    const WHOLE: bool = true;
    fn length(&self) -> usize;
    /// What the service stores, also if it moves outside of the request.
    fn content(&self) -> &[u8] {
        &[]
    }
    /// The digest of that if it is known.
    fn sha256(&self) -> Option<&[u8; 32]> {
        None
    }
    /// Names of the signed headers in alphabetical order.
    fn signed(&self) -> impl Display {
        V4_HEADERS
    }
    /// Whether all of those come before `x-amz-date` in that order.
    const EARLY: bool = false;
    /// Visit the additional headers in this order.
    fn each<'a>(&'a self, _visit: &mut impl FnMut(&'a str, &'a str)) {}
    fn extra(&self, out: &mut String, end: &str) {
        self.each(&mut |name, value| {
            for part in [name, ":", value, end] {
                out.push_str(part);
            }
        });
    }
    /// Headers that are not signed.
    fn unsigned(&self, _out: &mut String) {}
    /// The digest of a payload that is not an object. This has to be signed.
    fn document(&self) -> Option<&str> {
        None
    }
    /// The content type of such a payload, if the request has to name it.
    fn kind(&self) -> Option<&str> {
        None
    }
    /// What follows the path in the request line.
    fn query(&self) -> Option<Query<'_>> {
        None
    }
    /// Whether parts with checksums will follow.
    fn starts_upload(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy)]
pub(super) struct Query<'a> {
    /// Encoded, with the parameters in alphabetical order.
    pub encoded: &'a str,
    /// A name and a raw value, the only part that version 2 signs.
    pub resource: (&'static str, &'a str),
}

impl Payload for &[u8] {
    fn length(&self) -> usize {
        self.len()
    }

    fn content(&self) -> &[u8] {
        self
    }
}

/// A request without a payload, for the bytes `first` to `last` of an object.
#[derive(Clone, Copy)]
pub(super) struct Part<'a> {
    pub first: u64,
    pub last: u64,
    pub query: Option<Query<'a>>,
}

impl Payload for Part<'_> {
    const EXTRA: bool = true;
    const WHOLE: bool = false;

    fn length(&self) -> usize {
        0
    }

    // As in v5 and the AWS SDKs.
    fn unsigned(&self, out: &mut String) {
        write!(out, "Range: bytes={}-{}\r\n", self.first, self.last).unwrap();
    }

    fn query(&self) -> Option<Query<'_>> {
        self.query
    }
}

/// A request for some parts of an object, or to replace them by `body`.
#[derive(Clone, Copy)]
pub(super) struct Pieces<'a> {
    pub body: &'a [u8],
    pub range: Option<&'a str>,
    pub query: Option<Query<'a>>,
}

impl Payload for Pieces<'_> {
    const EXTRA: bool = true;

    fn length(&self) -> usize {
        self.body.len()
    }

    fn content(&self) -> &[u8] {
        self.body
    }

    fn unsigned(&self, out: &mut String) {
        if let Some(range) = self.range {
            write!(out, "Range: bytes={range}\r\n").unwrap();
        }
    }

    fn query(&self) -> Option<Query<'_>> {
        self.query
    }
}

/// A request without a payload, for a copy of the object at the encoded path
/// `source`, which can have arguments.
#[derive(Clone, Copy)]
pub(super) struct Copied<'a>(pub &'a str);

impl Payload for Copied<'_> {
    const EXTRA: bool = true;
    const EARLY: bool = true;

    fn length(&self) -> usize {
        0
    }

    fn signed(&self) -> impl Display {
        "host;x-amz-content-sha256;x-amz-copy-source;x-amz-date"
    }

    fn each<'a>(&'a self, visit: &mut impl FnMut(&'a str, &'a str)) {
        visit("x-amz-copy-source", self.0);
    }
}

/// `headers` have lower-case names after `x-amz-date`, in order.
#[derive(Clone, Copy)]
pub(super) struct Extended<'a> {
    pub body: &'a [u8],
    pub sha256: Option<&'a [u8; 32]>,
    pub query: Option<Query<'a>>,
    pub headers: &'a [(String, String)],
}

/// An XML document with its digest, for the operation that `query` names.
#[derive(Clone, Copy)]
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

    fn kind(&self) -> Option<&str> {
        Some(XML)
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
        self.body.len()
    }

    fn content(&self) -> &[u8] {
        self.body
    }

    fn sha256(&self) -> Option<&[u8; 32]> {
        self.sha256
    }

    fn signed(&self) -> impl Display {
        Names(self.headers)
    }

    fn each<'a>(&'a self, visit: &mut impl FnMut(&'a str, &'a str)) {
        self.headers.iter().for_each(|(k, v)| visit(k, v));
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
    ) -> Result<(), Unmade> {
        let Credentials {
            uid,
            region,
            host,
            fixed,
            key,
            options,
        } = credentials;
        if let Some(options) = options {
            return self.optional(credentials, options, method, path, &payload, now, out);
        }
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
                write!(out, "Content-MD5: {md5}\r\n").unwrap();
            }
            if let Some(kind) = payload.kind() {
                write!(out, "Content-Type: {kind}\r\n").unwrap();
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
                    let md5 = payload.document().unwrap_or_default();
                    let kind = payload.kind().unwrap_or_default();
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
                        writeln!(buf, "content-md5:{md5}").unwrap();
                    }
                    if let Some(kind) = payload.kind() {
                        writeln!(buf, "content-type:{kind}").unwrap();
                    }
                    writeln!(buf, "host:{host}\nx-amz-content-sha256:{hash_header}").unwrap();
                    if P::EARLY {
                        payload.extra(buf, "\n");
                    }
                    writeln!(buf, "x-amz-date:{timestamp}").unwrap();
                    if !P::EARLY {
                        payload.extra(buf, "\n");
                    }
                    write!(buf, "\n{signed}\n{hash_header}").unwrap();
                } else {
                    write!(buf, "{method}\n{path}\n\nhost:{host}\nx-amz-content-sha256:{hash_header}\nx-amz-date:{timestamp}\n\n{signed}\n{hash_header}").unwrap();
                }
                let signature = signature(buf, &mut self.cached, secret, region, timestamp, day);
                let signature = std::str::from_utf8(&signature).expect("hex");
                write!(out, "x-amz-date: {timestamp}\r\nx-amz-content-sha256: {hash_header}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={uid}/{date}/{region}/s3/aws4_request, SignedHeaders={signed}, Signature={signature}\r\n\r\n").unwrap();
            }
        }
        Ok(())
    }
}

/// Sign the canonical request in `buf`.
#[inline(always)]
fn signature(
    buf: &mut String,
    cached: &mut Daily,
    secret: &hmac::Key,
    region: &str,
    timestamp: &str,
    day: [u8; 8],
) -> [u8; 64] {
    let hash = hex256(digest::digest(&digest::SHA256, buf.as_bytes()).as_ref());
    let hash = std::str::from_utf8(&hash).expect("hex");
    let date = std::str::from_utf8(&day).expect("ASCII date");
    buf.clear();
    write!(
        buf,
        "AWS4-HMAC-SHA256\n{timestamp}\n{date}/{region}/s3/aws4_request\n{hash}"
    )
    .unwrap();
    if cached.as_ref().is_none_or(|(cached, _)| cached != &day) {
        let daily = derive(secret, &day);
        let regional = derive(&daily, region.as_bytes());
        let service = derive(&regional, b"s3");
        *cached = Some((day, derive(&service, b"aws4_request")));
    }
    let key = &cached.as_ref().expect("daily key set").1;
    hex256(hmac::sign(key, buf.as_bytes()).as_ref())
}

impl Signer {
    /// [Self::headers] with the options of a step.
    #[cold]
    #[allow(clippy::too_many_arguments)]
    fn optional<P: Payload>(
        &mut self,
        credentials: &Credentials,
        options: &Options,
        method: &str,
        path: &str,
        payload: &P,
        now: SystemTime,
        out: &mut String,
    ) -> Result<(), Unmade> {
        let Credentials {
            region,
            host,
            fixed,
            ..
        } = credentials;
        let length = payload.length();
        let query = payload.query();
        let object = path[1..].contains('/');
        let (mut made, mut own) = (Made::default(), None);
        if let Some(live) = &options.live {
            if P::WHOLE && query.is_none() {
                own = live.arguments().map_err(Unmade)?;
            }
            made = live.headers().map_err(Unmade)?;
        }
        let arguments = own.as_ref().or(options.arguments.as_ref());
        let arguments = arguments.filter(|_| P::WHOLE && query.is_none());
        let method = if options.head && P::WHOLE && object && method == "GET" {
            "HEAD"
        } else {
            method
        };
        let kind = made.content_type.as_ref().or(options.content_type.as_ref());
        let kind = payload.kind().or(kind.map(String::as_str));
        // Of the data of an object, and not of what a request says about it.
        let data = object && method == "PUT" && payload.document().is_none();
        let checksum = options.checksum.filter(|_| data);
        let checksum = if payload.starts_upload() {
            let kind = options.checksum.and_then(Checksum::algorithm);
            kind.map(|kind| ("x-amz-checksum-algorithm", kind.to_owned()))
        } else {
            checksum.map(|kind| {
                let text = kind.of(payload.content(), payload.sha256());
                (kind.header(), text)
            })
        };
        let (md5, checksum) = match &checksum {
            Some((name, text)) if *name == Checksum::Md5.header() => (Some(text.as_str()), None),
            other => (payload.document(), other.as_ref()),
        };

        out.clear();
        write!(out, "{method} {path}").unwrap();
        if let Some(query) = query {
            write!(out, "?{}", query.encoded).unwrap();
        } else if let Some(arguments) = arguments {
            write!(out, "?{}", arguments.sent).unwrap();
        }
        write!(
            out,
            " HTTP/1.1\r\nHost: {host}\r\nContent-Length: {length}\r\n{fixed}{}",
            made.lines
        )
        .unwrap();
        for (name, value) in [("Content-MD5", md5), ("Content-Type", kind)] {
            if let Some(value) = value {
                write!(out, "{name}: {value}\r\n").unwrap();
            }
        }
        payload.extra(out, "\r\n");
        if let Some((name, value)) = checksum {
            write!(out, "{name}:{value}\r\n").unwrap();
        }
        payload.unsigned(out);

        // As `x-amz-*`, by which version 2 knows them.
        let mut signed: Vec<(&str, &str)> = Vec::with_capacity(16);
        let own = options.signed.iter().chain(&made.signed);
        signed.extend(own.map(|(k, v)| (k.as_str(), v.as_str())));
        payload.each(&mut |name, value| signed.push((name, value)));
        signed.extend(checksum.map(|(name, value)| (*name, value.as_str())));

        let user = options.users.as_ref().map(|users| users.of(path));
        let (uid, key, cached) = match user {
            Some(Some(user)) => {
                let cached = self.users.entry(user.number).or_default();
                (&user.uid, &user.key, cached)
            }
            None => (&credentials.uid, &credentials.key, &mut self.cached),
            // As in v5, nobody signs for a path that has no user.
            Some(None) => {
                write!(out, "Date: {}\r\n\r\n", HttpDate::from(now)).unwrap();
                return Ok(());
            }
        };
        let buf = &mut self.scratch;
        buf.clear();
        match key {
            Secret::V2(secret) => {
                signed.sort_unstable();
                let date = HttpDate::from(now);
                let (md5, kind) = (md5.unwrap_or_default(), kind.unwrap_or_default());
                writeln!(buf, "{method}\n{md5}\n{kind}\n{date}").unwrap();
                for (name, value) in signed {
                    writeln!(buf, "{name}:{value}").unwrap();
                }
                buf.push_str(path);
                if let Some(Query { resource, .. }) = query {
                    buf.extend([resource.0, resource.1]);
                } else if let Some(arguments) = arguments {
                    buf.push_str(&arguments.resource);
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
                signed.extend([
                    ("host", host.as_str()),
                    ("x-amz-content-sha256", hash_header),
                    ("x-amz-date", timestamp),
                ]);
                signed.extend(md5.map(|md5| ("content-md5", md5)));
                signed.extend(kind.map(|kind| ("content-type", kind)));
                signed.sort_unstable();
                let arguments = arguments.map(|arguments| arguments.signed.as_str());
                let query = query.map(|query| query.encoded).or(arguments);
                writeln!(buf, "{method}\n{path}\n{}", query.unwrap_or_default()).unwrap();
                for (name, value) in &signed {
                    writeln!(buf, "{name}:{value}").unwrap();
                }
                let names: Vec<_> = signed.iter().map(|(name, _)| *name).collect();
                let names = names.join(";");
                write!(buf, "\n{names}\n{hash_header}").unwrap();
                let signature = signature(buf, cached, secret, region, timestamp, day);
                let signature = std::str::from_utf8(&signature).expect("hex");
                write!(out, "x-amz-date: {timestamp}\r\nx-amz-content-sha256: {hash_header}\r\nAuthorization: AWS4-HMAC-SHA256 Credential={uid}/{date}/{region}/s3/aws4_request, SignedHeaders={names}, Signature={signature}\r\n\r\n").unwrap();
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::options::{Arguments, Live, Rules, Users};
    use std::time::{Duration, UNIX_EPOCH};

    fn joined(all: &[(&str, &str)]) -> String {
        let all: Vec<_> = all.iter().map(|(k, v)| format!("{k}={v}")).collect();
        all.join("&")
    }

    /// A step without options sends the same with the code for those.
    pub(crate) fn both<P: Payload + Copy>(
        signer: &mut Signer,
        credentials: &Credentials,
        method: &str,
        path: &str,
        payload: P,
        now: SystemTime,
        out: &mut String,
    ) {
        let with_options = Credentials {
            uid: credentials.uid.clone(),
            region: credentials.region.clone(),
            host: credentials.host.clone(),
            fixed: credentials.fixed.clone(),
            key: credentials.key.clone(),
            options: Some(Arc::default()),
        };
        let mut other = String::new();
        signer
            .headers(&with_options, method, path, payload, now, &mut other)
            .unwrap();
        signer
            .headers(credentials, method, path, payload, now, out)
            .unwrap();
        assert_eq!(*out, other);
    }

    #[test]
    fn options_are_sent_and_signed() {
        // Derived independently with Python hashlib and hmac.
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let arguments = [("b", "x/y"), ("a", "1")];
        let own = [("x-amz-storage-class", "A B"), ("x-amz-acl", "private")];
        let meta = [("x-amz-meta-a".to_owned(), "1".to_owned())];
        let mut signer = Signer::default();
        let mut out = String::new();
        for (version, signatures) in [
            (
                2,
                [
                    "VX3MmyQcGnhMVRYsL7NWePfbmD0=",
                    "Rk4ZVXHM5y2KK8yMPCFIRMefZ3Y=",
                    "wkVo5khOEIbZLtirZWxF0R0E0gM=",
                ],
            ),
            (
                4,
                [
                    "2b00cf1ec64ceeeac758085a6a187c2b7fc9bbbb0a539e98a33c0fa0b1f8be66",
                    "449ce72f8f1b4e3dd134f5b5b4f65ce84cdbd55038ef1a4dc48ffdf36357658b",
                    "0ccefe0458d246bb763a0a4ce757e24cc262255f71d115b35a17c23c9788c48a",
                ],
            ),
        ] {
            let credentials = |checksum, users| Credentials {
                uid: "example".into(),
                region: "eu-west-2".into(),
                host: "example.org:9000".into(),
                fixed: "User-Agent: spt\r\n".into(),
                key: Secret::new(version, "sample").unwrap(),
                options: Some(Arc::new(Options {
                    signed: own.map(|(k, v)| (k.into(), v.into())).into(),
                    content_type: Some("text/plain".into()),
                    arguments: Some(Arguments::new(joined(&arguments)).unwrap()),
                    checksum: Some(checksum),
                    users,
                    live: None,
                    head: true,
                })),
            };
            // The same, as what expressions give.
            let lively = |mut fixed: Credentials| {
                let options = Arc::get_mut(fixed.options.as_mut().unwrap()).unwrap();
                let headers = [
                    ("x-amz-%{'acl'}", "${'private'}"),
                    ("X-Amz-Storage-Class", "A #{'B'}"),
                    ("content-type", "text/${'plain'}"),
                ];
                let arguments = [("b", "${'x/y'}"), ("a", "${this.last()}%{1}")];
                let rules = Rules::new(version, true);
                let live = Live::parse(&headers, &arguments, &rules).unwrap();
                options.live = Some(Arc::new(live));
                (options.signed, options.content_type, options.arguments) = Default::default();
                fixed
            };
            for plain in [
                credentials(Checksum::Crc32, None),
                lively(credentials(Checksum::Crc32, None)),
            ] {
                let created = Extended {
                    body: b"Hello world",
                    sha256: None,
                    query: None,
                    headers: &meta,
                };
                let object = "/bucket/k%20ey";
                signer
                    .headers(&plain, "PUT", object, created, time, &mut out)
                    .unwrap();
                assert!(out.starts_with("PUT /bucket/k%20ey?b=x/y&a=1 HTTP/1.1\r\n"));
                assert!(out.contains("\r\nContent-Type: text/plain\r\n"));
                assert!(out.contains("\r\nContent-Length: 11\r\n"));
                assert!(out.contains("\r\nx-amz-checksum-crc32:i9aeUg==\r\n"));
                assert!(out.contains("\r\nx-amz-meta-a:1\r\n"));
                assert!(
                    out.ends_with(&format!("{}\r\n\r\n", signatures[0])),
                    "{out}"
                );

                let none = &[][..];
                signer
                    .headers(&plain, "GET", object, none, time, &mut out)
                    .unwrap();
                assert!(out.starts_with("HEAD /bucket/k%20ey?b=x/y&a=1 HTTP/1.1\r\n"));
                assert!(!out.contains("checksum"));
                assert!(
                    out.ends_with(&format!("{}\r\n\r\n", signatures[1])),
                    "{out}"
                );
                signer
                    .headers(&plain, "GET", "/bucket", none, time, &mut out)
                    .unwrap();
                assert!(out.starts_with("GET /bucket?b=x/y&a=1 HTTP/1.1\r\n"));
                let part = Part {
                    first: 0,
                    last: 4,
                    query: None,
                };
                signer
                    .headers(&plain, "GET", object, part, time, &mut out)
                    .unwrap();
                assert!(out.starts_with("GET /bucket/k%20ey HTTP/1.1\r\n"));
            }

            let users = Users::parse("bucket/u,example,other", version).unwrap();
            let several = credentials(Checksum::Md5, Some(users));
            let body = &b"Hello world"[..];
            signer
                .headers(&several, "PUT", "/bucket/u/k", body, time, &mut out)
                .unwrap();
            assert!(out.contains("\r\nContent-MD5: PiWWCnnbxptnTNTsZ6csYg==\r\n"));
            assert!(
                out.ends_with(&format!("{}\r\n\r\n", signatures[2])),
                "{out}"
            );
            signer
                .headers(&several, "PUT", "/bucket/v", body, time, &mut out)
                .unwrap();
            assert!(!out.contains("Authorization"));
            assert!(out.ends_with("\r\nDate: Tue, 14 Nov 2023 22:13:20 GMT\r\n\r\n"));
        }
    }

    #[test]
    fn version_2_signs_the_arguments_that_name_a_resource() {
        // Derived independently with Python hashlib and hmac.
        let arguments = [
            ("website", "x%2By"),
            ("own", "1"),
            ("response-content-type", "a/b"),
            ("acl", ""),
        ];
        let credentials = Credentials {
            uid: "example".into(),
            region: "us-east-1".into(),
            host: "example.org:9000".into(),
            fixed: "User-Agent: spt\r\n".into(),
            key: Secret::new(2, "sample").unwrap(),
            options: Some(Arc::new(Options {
                arguments: Some(Arguments::new(joined(&arguments)).unwrap()),
                ..Options::default()
            })),
        };
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let (path, mut out) = ("/bucket/k", String::new());
        Signer::default()
            .headers(&credentials, "GET", path, &[][..], time, &mut out)
            .unwrap();
        assert!(out.starts_with(
            "GET /bucket/k?website=x%2By&own=1&response-content-type=a/b&acl= HTTP/1.1\r\n"
        ));
        assert!(
            out.ends_with("\r\nAuthorization: AWS example:Edjaz0m+lXYQbgklKDOR33gP1Zw=\r\n\r\n"),
            "{out}"
        );
    }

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
            options: None,
        };
        for version in [2, 4] {
            let (mut ranged, mut whole) = (String::new(), String::new());
            let credentials = credentials(version);
            let part = Part {
                first: 3,
                last: 9,
                query: None,
            };
            let mut signer = Signer::default();
            both(
                &mut signer,
                &credentials,
                "GET",
                "/b/k",
                part,
                UNIX_EPOCH,
                &mut ranged,
            );
            both(
                &mut signer,
                &credentials,
                "GET",
                "/b/k",
                &[][..],
                UNIX_EPOCH,
                &mut whole,
            );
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
                options: None,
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
            both(
                &mut Signer::default(),
                &credentials,
                "POST",
                "/b",
                payload,
                time,
                &mut out,
            );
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
                options: None,
            };
            let request = Extended {
                body: &b"Hello world"[..length],
                sha256: None,
                query: id.map(|(encoded, resource)| Query { encoded, resource }),
                headers: &headers[..count],
            };
            both(
                &mut signer,
                &creds,
                "PUT",
                "/bucket/k%20ey",
                request,
                time,
                &mut out,
            );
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
                options: None,
            };
            let request = crate::list::Request {
                prefix: "a/b",
                delimiter: "",
                versions,
                max_keys: 1000,
                position: &Default::default(),
            };
            let payload = Extended {
                body: &[],
                sha256: None,
                query: Some(request.query(&mut encoded)),
                headers: &[],
            };
            both(
                &mut signer,
                &creds,
                "GET",
                "/bucket",
                payload,
                time,
                &mut out,
            );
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
            options: None,
        };
        let time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut signer = Signer::default();
        let mut out = String::new();
        both(
            &mut signer,
            &c,
            "PUT",
            "/bucket/k%20ey",
            &[0; 8][..],
            time,
            &mut out,
        );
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
            both(
                &mut signer,
                &c,
                method,
                "/bucket/k%20ey",
                &[0; 8][..length],
                time + Duration::from_secs(offset),
                &mut out,
            );
            assert!(out.ends_with(&format!("Signature={expected}\r\n\r\n")));
            assert!(!out.contains("\r\nDate:"));
        }
    }
}
