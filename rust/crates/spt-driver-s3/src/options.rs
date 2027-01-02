//! What a step adds to its requests. Few steps add anything, and only their
//! requests come here.

use crate::signing::Secret;
use aws_lc_rs::digest;
use base64::{Engine, engine::general_purpose::STANDARD};
use crc_fast::{CrcAlgorithm, checksum};
use md5::{Digest, Md5};
use spt_config::Template;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Default)]
pub(super) struct Options {
    /// The signed ones of the own headers, with lower-case names. All of them
    /// are in [Credentials::fixed](crate::signing::Credentials) as well.
    pub signed: Vec<(String, String)>,
    /// Of every payload that does not have another one.
    pub content_type: Option<String>,
    /// Only for objects and buckets themselves.
    pub arguments: Option<Arguments>,
    pub checksum: Option<Checksum>,
    pub users: Option<Users>,
    /// Headers and arguments that can be different for each request.
    pub live: Option<Arc<Live>>,
    /// Ask for the headers of an object instead of all of it.
    pub head: bool,
}

/// The last part of a request target.
pub(super) struct Arguments {
    /// As in the settings.
    pub sent: String,
    /// What version 4 signs.
    pub signed: String,
    /// What version 2 signs after the path. It leaves the other ones out.
    pub resource: String,
}

impl Options {
    pub fn is_empty(&self) -> bool {
        self.signed.is_empty()
            && self.content_type.is_none()
            && self.arguments.is_none()
            && self.checksum.is_none()
            && self.users.is_none()
            && self.live.is_none()
            && !self.head
    }
}

impl Arguments {
    /// The names and values as they are sent.
    pub fn new(sent: String) -> Result<Self, &'static str> {
        if !sent.bytes().all(|b| b.is_ascii_graphic() && b != b'#') {
            return Err("needs percent-encoded names and values");
        }
        // A value can have further arguments.
        let parts = sent.split('&').filter(|part| !part.is_empty());
        let mut parts: Vec<_> = parts
            .map(|part| part.split_once('=').unwrap_or((part, "")))
            .map(|(name, value)| (decoded(name), decoded(value)))
            .collect();
        let mut resource = String::new();
        parts.sort_unstable();
        for (name, value) in &parts {
            let name = String::from_utf8_lossy(name);
            if OWN.iter().any(|own| own.eq_ignore_ascii_case(&name)) {
                return Err("has an argument that only SPT itself sends");
            }
            if SUBRESOURCES.contains(&&*name) {
                resource.push(if resource.is_empty() { '?' } else { '&' });
                resource.push_str(&name);
                if !value.is_empty() {
                    resource.push('=');
                    resource.push_str(&String::from_utf8_lossy(value));
                }
            }
        }
        let mut parts: Vec<_> = (parts.iter())
            .map(|(name, value)| (encoded(name), encoded(value)))
            .collect();
        parts.sort_unstable();
        let parts: Vec<_> = parts.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let signed = parts.join("&");
        Ok(Self {
            sent,
            signed,
            resource,
        })
    }
}

/// What a header of the settings is for a request.
pub(super) enum Header<'a> {
    /// The signer has its own.
    Known,
    Agent(&'a str),
    /// The type of the content, as it is signed.
    Type(String),
    /// The value to send, and the name and the value to sign if it is signed.
    Other(&'a str, Option<(String, String)>),
}

/// What has to be true of the headers of a request.
#[derive(Clone)]
pub(super) struct Rules {
    version: i32,
    /// SPT sends one of its own.
    has_checksum: bool,
    /// In lower case.
    names: Vec<String>,
}

pub(super) const SHIPPED_DATE: &str = "#{date:formatNowRfc1123()}%{date:formatNowRfc1123()}";

/// In lower case, as those with one of the prefixes in [PREFIXES].
const SET_BY_SPT: [&str; 12] = [
    "authorization",
    "connection",
    "content-length",
    "content-md5",
    "date",
    "expect",
    "host",
    "range",
    "transfer-encoding",
    "x-amz-content-sha256",
    "x-amz-copy-source",
    "x-amz-date",
];
const PREFIXES: [&str; 2] = ["x-amz-rdma-", "x-amz-meta-spt-integrity-"];

/// Whether it can be what the shipped value of this header becomes.
fn is_date(text: &str) -> bool {
    let parses = |text: &str| httpdate::parse_http_date(text).is_ok();
    parses(text)
        || (text.len() == 28
            && text.is_ascii()
            && text.as_bytes()[6] == b' '
            && parses(&format!("{}0{}", &text[..5], &text[5..])))
}

impl Rules {
    pub fn new(version: i32, has_checksum: bool) -> Self {
        Self {
            version,
            has_checksum,
            names: Vec::new(),
        }
    }

    /// SPT has one of its own with this name.
    pub fn reserve(&mut self, name: &str) {
        self.names.push(name.to_owned());
    }

    pub fn check<'a>(&mut self, name: &str, value: &'a str) -> Result<Header<'a>, &'static str> {
        const OWN: &str = "is set by SPT itself";
        let lower = name.to_ascii_lowercase();
        if self.names.contains(&lower) {
            return Err("is there twice");
        }
        let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
        if name.is_empty()
            || !name.bytes().all(token)
            || value.len() > 8192
            || !(value.bytes()).all(|b| b.is_ascii_graphic() || b" \t".contains(&b))
        {
            return Err("has characters that a header cannot have");
        }
        let value = value.trim();
        let plain = || value.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
        let header = match lower.as_str() {
            "connection" if value.eq_ignore_ascii_case("keep-alive") => Header::Known,
            // The signer has the time of each request.
            "date" if is_date(value) => Header::Known,
            "user-agent" if value.len() > 512 => return Err("is too long"),
            "user-agent" => Header::Agent(value),
            // What is signed for it does not depend on further spaces.
            "content-type" => Header::Type(plain()),
            own if SET_BY_SPT.contains(&own)
                || PREFIXES.iter().any(|prefix| lower.starts_with(prefix)) =>
            {
                return Err(OWN);
            }
            own if own.starts_with("x-amz-checksum-") && self.has_checksum => {
                return Err("cannot be combined with storage.checksum.enabled");
            }
            own if own.starts_with("x-amz-") => {
                let signed = if self.version == 4 {
                    plain()
                } else {
                    value.into()
                };
                Header::Other(value, Some((lower.clone(), signed)))
            }
            _ => Header::Other(value, None),
        };
        self.names.push(lower);
        Ok(header)
    }
}

pub(super) const ARGUMENTS: &str = "storage.net.http.uri.args";

/// Headers and arguments with expressions. They are evaluated for each request.
pub(super) struct Live {
    headers: Vec<(Template, Arc<Template>)>,
    arguments: Vec<(Template, Template)>,
    /// With the names of the other headers.
    rules: Rules,
}

/// What they are for one request.
#[derive(Default)]
pub(super) struct Made {
    /// All headers except the type of the content.
    pub lines: String,
    pub signed: Vec<(String, String)>,
    pub content_type: Option<String>,
}

fn now(text: &Template) -> Result<String, &'static str> {
    text.now().map_err(|_| "is too long")
}

impl Live {
    pub fn parse(
        headers: &[(&str, &str)],
        arguments: &[(&str, &str)],
        rules: &Rules,
    ) -> Result<Self, String> {
        // As in v5, headers with the same value take turns in its sequence.
        let mut known = HashMap::new();
        let headers = headers.iter().map(|&(name, value)| {
            let wrong = |what| format!("{what} in storage.net.http.headers.{name}");
            let name = Template::parse(name).map_err(wrong)?;
            if !known.contains_key(value) {
                known.insert(value, Arc::new(Template::parse(value).map_err(wrong)?));
            }
            Ok((name, known[value].clone()))
        });
        let headers = headers.collect::<Result<_, String>>()?;
        let arguments = arguments.iter().map(|&(name, value)| {
            let parse =
                |text| Template::parse(text).map_err(|what| format!("{what} in {ARGUMENTS}"));
            Ok((parse(name)?, parse(value)?))
        });
        Ok(Self {
            headers,
            arguments: arguments.collect::<Result<_, String>>()?,
            rules: rules.clone(),
        })
    }

    /// Whether they can be sent as they are now.
    pub fn check(&self) -> Result<(), String> {
        (self.headers()).map_err(|what| format!("a header in storage.net.http.headers {what}"))?;
        let arguments = self.arguments();
        arguments.map_err(|what| format!("{ARGUMENTS} {what}"))?;
        Ok(())
    }

    pub fn headers(&self) -> Result<Made, &'static str> {
        let mut rules = self.rules.clone();
        let mut made = Made::default();
        for (name, value) in &self.headers {
            let (name, value) = (now(name)?, now(value)?);
            let value = match rules.check(&name, &value)? {
                Header::Known => continue,
                Header::Type(value) => {
                    made.content_type = Some(value);
                    continue;
                }
                Header::Agent(value) => value,
                Header::Other(value, signed) => {
                    made.signed.extend(signed);
                    value
                }
            };
            made.lines.extend([&name, ": ", value, "\r\n"]);
        }
        Ok(made)
    }

    /// Only requests for objects and buckets themselves have them.
    pub fn arguments(&self) -> Result<Option<Arguments>, &'static str> {
        if self.arguments.is_empty() {
            return Ok(None);
        }
        let (mut names, mut all) = (Vec::new(), String::new());
        for (name, value) in &self.arguments {
            let (name, value) = (now(name)?, now(value)?);
            // A value can still have further arguments, also such with its name.
            let plain = decoded(&name);
            if names.contains(&plain) {
                return Err("is there twice");
            }
            names.push(plain);
            let more = if all.is_empty() { "" } else { "&" };
            all.extend([more, &name, "=", &value]);
        }
        Arguments::new(all).map(Some)
    }
}

/// The arguments that name a part of a bucket or an object, or another answer,
/// as v5 and botocore have them.
const SUBRESOURCES: [&str; 35] = [
    "accelerate",
    "acl",
    "analytics",
    "cors",
    "defaultObjectAcl",
    "delete",
    "inventory",
    "lifecycle",
    "location",
    "logging",
    "metrics",
    "notification",
    "object-lock",
    "partNumber",
    "policy",
    "replication",
    "requestPayment",
    "response-cache-control",
    "response-content-disposition",
    "response-content-encoding",
    "response-content-language",
    "response-content-type",
    "response-expires",
    "restore",
    "select",
    "select-type",
    "storageClass",
    "tagging",
    "torrent",
    "uploadId",
    "uploads",
    "versionId",
    "versioning",
    "versions",
    "website",
];

/// With one of these, a request is about something else than the object that
/// SPT counts it for. SPT sends them where a step needs them.
const OWN: [&str; 8] = [
    "delete",
    "partNumber",
    "tagging",
    "uploadId",
    "uploads",
    "versionId",
    "versioning",
    "versions",
];

/// Decoded as far as that is possible.
fn decoded(text: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        let pair = (first == b'%').then(|| tail.get(..2)).flatten();
        if let Some(byte) = pair.and_then(|pair| hex::decode(pair).ok()) {
            bytes.extend(byte);
            rest = &tail[2..];
        } else {
            bytes.push(first);
            rest = tail;
        }
    }
    bytes
}

/// As signing needs it.
fn encoded(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    crate::encode_bytes::<false>(bytes, &mut out);
    out
}

/// What tells the service whether it got the object as it was sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Checksum {
    Md5,
    Crc32,
    Crc32c,
    Crc64Nvme,
    Sha1,
    Sha256,
}

impl Checksum {
    /// The names in the settings.
    pub const ALL: [(&str, Self); 6] = [
        ("md5", Self::Md5),
        ("crc32", Self::Crc32),
        ("crc32c", Self::Crc32c),
        ("sha1", Self::Sha1),
        ("sha256", Self::Sha256),
        ("crc64-nvme", Self::Crc64Nvme),
    ];

    /// The one with this name in the settings.
    pub fn named(name: &str) -> Result<Self, String> {
        let mut all = Self::ALL.iter();
        let found = all.find(|(known, _)| *known == name);
        found.map(|(_, kind)| *kind).ok_or_else(|| {
            let all = Self::ALL.map(|(known, _)| known).join(", ");
            format!(
                "Invalid checksum algorithm at storage.checksum.algorithm, expected one of {all}"
            )
        })
    }

    /// In lower case, as it is signed.
    pub fn header(self) -> &'static str {
        match self {
            Self::Md5 => "content-md5",
            Self::Crc32 => "x-amz-checksum-crc32",
            Self::Crc32c => "x-amz-checksum-crc32c",
            Self::Crc64Nvme => "x-amz-checksum-crc64nvme",
            Self::Sha1 => "x-amz-checksum-sha1",
            Self::Sha256 => "x-amz-checksum-sha256",
        }
    }

    /// As the start of an upload names it, whose parts have it.
    pub fn algorithm(self) -> Option<&'static str> {
        self.element().map(|name| &name["Checksum".len()..])
    }

    /// Its element in the document that completes an upload. MD5 only protects
    /// each request with a header that every service knows, and the upload
    /// knows nothing of it. One that names MD5 would need other headers.
    pub fn element(self) -> Option<&'static str> {
        Some(match self {
            Self::Md5 => return None,
            Self::Crc32 => "ChecksumCRC32",
            Self::Crc32c => "ChecksumCRC32C",
            Self::Crc64Nvme => "ChecksumCRC64NVME",
            Self::Sha1 => "ChecksumSHA1",
            Self::Sha256 => "ChecksumSHA256",
        })
    }

    /// Of `content`, whose SHA-256 can be known already.
    pub fn of(self, content: &[u8], sha256: Option<&[u8; 32]>) -> String {
        let crc32 = |kind| STANDARD.encode((checksum(kind, content) as u32).to_be_bytes());
        match self {
            Self::Md5 => STANDARD.encode(Md5::digest(content)),
            Self::Crc32 => crc32(CrcAlgorithm::Crc32IsoHdlc),
            Self::Crc32c => crc32(CrcAlgorithm::Crc32Iscsi),
            Self::Crc64Nvme => {
                STANDARD.encode(checksum(CrcAlgorithm::Crc64Nvme, content).to_be_bytes())
            }
            Self::Sha1 => {
                STANDARD.encode(digest::digest(&digest::SHA1_FOR_LEGACY_USE_ONLY, content))
            }
            Self::Sha256 => match sha256 {
                Some(known) => STANDARD.encode(known),
                None => STANDARD.encode(digest::digest(&digest::SHA256, content)),
            },
        }
    }
}

/// Who signs a request.
#[derive(Clone)]
pub(super) struct User {
    /// Tells the daily keys of the users apart.
    pub number: usize,
    pub uid: String,
    pub key: Secret,
}

/// The users of `storage.auth.file` by the path of a request.
pub(super) struct Users {
    by_path: HashMap<String, User>,
    /// That of the first line for each bucket.
    of_buckets: HashMap<String, User>,
    first: User,
}

impl Users {
    /// Each line has a path, a user and its secret, which can have commas.
    pub fn parse(text: &str, version: i32) -> Result<Self, String> {
        let mut by_path = HashMap::new();
        let mut of_buckets = HashMap::new();
        let mut first = None;
        for (number, line) in text.lines().enumerate() {
            if line.is_empty() {
                continue;
            }
            let wrong = |what| format!("line {} {what}", number + 1);
            let mut fields = line.splitn(3, ',');
            let (Some(path), Some(uid), Some(secret)) =
                (fields.next(), fields.next(), fields.next())
            else {
                return Err(wrong("needs a path, a user and a secret"));
            };
            crate::config::check_user(uid, secret).map_err(|_| wrong("has an invalid user"))?;
            // As `item.output.path`, which does not need the first slash.
            let path = crate::encoded(&format!("/{}", path.trim_matches('/')));
            let user = User {
                number,
                uid: uid.into(),
                key: Secret::new(version, secret)?,
            };
            first.get_or_insert_with(|| user.clone());
            let bucket = path[1..].split('/').next().unwrap_or_default();
            let bucket = of_buckets.entry(format!("/{bucket}"));
            bucket.or_insert_with(|| user.clone());
            if path == "/" || by_path.insert(path, user).is_some() {
                return Err(wrong("has no path, or one that another line has"));
            }
        }
        Ok(Self {
            by_path,
            of_buckets,
            first: first.ok_or("has no users")?,
        })
    }

    pub fn len(&self) -> usize {
        self.by_path.len()
    }

    pub fn first(&self) -> &User {
        &self.first
    }

    /// The user of the longest path that has the object at this encoded one,
    /// or is its own. A bucket without a user is that of one of its objects.
    pub fn of(&self, mut path: &str) -> Option<&User> {
        if !path[1..].contains('/') {
            let own = self.by_path.get(path);
            return own.or_else(|| self.of_buckets.get(path));
        }
        loop {
            if let Some(user) = self.by_path.get(path) {
                return Some(user);
            }
            path = path.rsplit_once('/')?.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_checksums_are_those_of_v5() {
        // Derived independently with Python, from the polynomials of the CRCs.
        let hello = b"Hello world";
        for (name, expected) in [
            ("md5", "PiWWCnnbxptnTNTsZ6csYg=="),
            ("crc32", "i9aeUg=="),
            ("crc32c", "crUfeA=="),
            ("sha1", "e1AsOh9IyGCa4hLN+2Od7jlnP14="),
            ("sha256", "ZOyIygCyaOW6GjVnihtTFtIS9PNmskdyMlNKiuyjfzw="),
            ("crc64-nvme", "OOJZ0D8xKts="),
        ] {
            let (_, kind) = Checksum::ALL.iter().find(|(n, _)| *n == name).unwrap();
            assert_eq!(kind.of(hello, None), expected, "{name}");
        }
        assert_eq!(
            Checksum::Sha256.of(hello, Some(&[0; 32])),
            STANDARD.encode([0; 32])
        );
    }

    #[test]
    fn arguments_are_sent_as_they_are_and_signed_in_order() {
        let of = |all: &[(&'static str, &'static str)]| {
            let all: Vec<_> = all.iter().map(|(k, v)| format!("{k}={v}")).collect();
            Arguments::new(all.join("&"))
        };
        let all = of(&[("b", "x/y+z"), ("a", "%7e%2f%zz"), ("c", "1&a=0")]);
        let all = all.unwrap();
        assert_eq!(all.sent, "b=x/y+z&a=%7e%2f%zz&c=1&a=0");
        assert_eq!(all.signed, "a=0&a=~%2F%25zz&b=x%2Fy%2Bz&c=1");
        assert_eq!(all.resource, "");
        let all = of(&[
            ("website", "x%2By"),
            ("aclx", "1"),
            ("acl", ""),
            ("response-trace", "1"),
            ("response-expires", "1"),
        ]);
        let all = all.unwrap();
        assert_eq!(
            all.signed,
            "acl=&aclx=1&response-expires=1&response-trace=1&website=x%2By"
        );
        assert_eq!(all.resource, "?acl&response-expires=1&website=x+y");
        for bad in ["a b", "a#b", "ü", "a\r\nb"] {
            assert!(of(&[("a", bad)]).is_err());
            assert!(of(&[(bad, "a")]).is_err());
        }
        // Those that change what a request is about.
        for (name, value) in [
            ("versionId", "1"),
            ("versionid", "1"),
            ("version%49d", "1"),
            ("a", "1&tagging"),
            ("uploadId", "1"),
        ] {
            assert!(of(&[(name, value)]).is_err(), "{name}={value}");
        }
    }

    #[test]
    fn the_longest_path_has_the_user() {
        let users = Users::parse("/b,one,s,1\nb/a b/,two,s\n\n/c/d,three,s\n", 4).unwrap();
        let of = |path| users.of(path).map(|user| user.uid.as_str());
        assert_eq!(users.len(), 3);
        assert_eq!(of("/b"), Some("one"));
        assert_eq!(of("/b/a/k"), Some("one"));
        assert_eq!(of("/b/a%20b/k"), Some("two"));
        assert_eq!(of("/bb/k"), None);
        assert_eq!(of("/c"), Some("three"));
        assert_eq!(of("/c/e"), None);
        assert_eq!(of("/d"), None);
        assert_eq!(of("/c/d/e/f"), Some("three"));
        for bad in [
            "",
            "\n",
            "/a,b",
            "/a,,s",
            "/a,b,",
            ",b,s",
            "/a,b,s\na,c,s",
            "/a,b:c,s",
        ] {
            let reason = Users::parse(bad, 2).err().unwrap();
            assert!(!reason.contains(",s"), "{reason}");
        }
    }

    #[test]
    fn expressions_follow_the_rules_of_the_other_headers() {
        let mut rules = Rules::new(4, false);
        rules.check("X-Fixed", "1").unwrap();
        let live = Live::parse;
        let count = "${this.last() + 1}%{0}";
        let (own, signed) = (format!("a  {count}"), format!("b   {count} "));
        let headers = [
            ("X-%{'n'}", own.as_str()),
            ("x-amz-meta-n", signed.as_str()),
            ("content-type", "text/${string:format('%s', 'plain')}"),
        ];
        let all = live(&headers, &[("n", count), ("a", "b")], &rules).unwrap();
        for n in 1..=2 {
            let made = all.headers().unwrap();
            assert_eq!(
                made.lines,
                format!("X-n: a  {n}\r\nx-amz-meta-n: b   {n}\r\n")
            );
            let signed = ("x-amz-meta-n".to_owned(), format!("b {n}"));
            assert_eq!(made.signed, [signed]);
            assert_eq!(made.content_type.as_deref(), Some("text/plain"));
            let arguments = all.arguments().unwrap().unwrap();
            assert_eq!(arguments.sent, format!("n={n}&a=b"));
            assert_eq!(arguments.signed, format!("a=b&n={n}"));
        }
        for (name, value) in [
            ("X-${'Fixed'}", "1"),
            ("X-${' '}", "1"),
            ("${'Host'}", "a"),
            ("X-Amz-Date", "${1}"),
            ("X-A", "a${lineSep}X-B: b"),
            ("X-A", "${'\u{e9}'}"),
        ] {
            let all = live(&[(name, value)], &[], &rules).unwrap();
            assert!(all.headers().is_err(), "{name}: {value}");
            assert!(all.check().is_err());
        }
        let long = (
            "a",
            "${string:format('%09000d', 1)}${string:format('%09000d', 2)}",
        );
        for bad in [
            &[("a", "${' '}")][..],
            &[("${'upload'}s", "1")],
            &[("a", "${'1&tagging'}")],
            &[("x-${3}", "1"), ("x%2D3", "2")],
            &[long],
        ] {
            assert!(live(&[], bad, &rules).unwrap().check().is_err(), "{bad:?}");
        }
        assert!(live(&[], &[long][..1], &rules).is_ok());
        let wrong = live(&[("X-A", "${b}")], &[], &rules).err().unwrap();
        assert!(wrong.contains("storage.net.http.headers.X-A"), "{wrong}");
    }
}
