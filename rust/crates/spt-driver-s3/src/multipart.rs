//! The requests of an upload in several parts, and what their answers say, as
//! the S3 driver of v5 has it.

use crate::{
    Client, Named, Object, RequestError, encode,
    list::{next, reader},
    sdk::What,
    signing::{Names, Payload, Query},
};
use quick_xml::{escape::resolve_predefined_entity, events::Event};
use spt_http::Visitor;
use std::{fmt::Display, fmt::Write, time::SystemTime};

/// What an answer says is at its start. The rest does not matter.
const MAX_BYTES: usize = 64 << 10;
/// So much of it is enough to recognize it.
const EXCERPT: usize = 200;
/// The longest code that a log shows.
const MAX_CODE: usize = 64;
/// Errors that can go away by themselves.
const PASSING: [&str; 4] = [
    "InternalError",
    "ServiceUnavailable",
    "SlowDown",
    "RequestTimeout",
];

/// A part of an object, which an upload puts together.
#[derive(Clone, Copy)]
pub struct Part<'a> {
    /// The first one has 1.
    pub number: u32,
    /// The raw ID of the upload.
    pub upload: &'a str,
}

impl Part<'_> {
    pub(super) fn query<'b>(&self, text: &'b mut String) -> Query<'b> {
        query(text, Some(self.number), self.upload)
    }
}

/// `text` gets the encoded arguments, and after those what version 2 signs.
fn query<'a>(text: &'a mut String, number: Option<u32>, upload: &str) -> Query<'a> {
    text.clear();
    let mut of = |start: &str, add: fn(&str, &mut String)| {
        text.push_str(start);
        if let Some(number) = number {
            write!(text, "partNumber={number}&").unwrap();
        }
        text.push_str("uploadId=");
        add(upload, text);
        text.len()
    };
    let end = of("", encode::<false>);
    of("?", |upload, text| text.push_str(upload));
    let (encoded, resource) = text.split_at(end);
    Query {
        encoded,
        resource: ("", resource),
    }
}

/// A request about an upload, which has none of the object's data.
#[derive(Clone, Copy)]
pub enum Action<'a> {
    /// Start one. The object gets these headers, whose lower-case names come
    /// after `x-amz-date` and are in alphabetical order.
    Start { headers: &'a [(String, String)] },
    /// Put these parts, which begin with the first one, together. Their
    /// [document] is the request.
    Complete {
        upload: &'a str,
        document: &'a str,
        parts: &'a [&'a Receipt],
    },
    /// Drop all of it.
    Abort { upload: &'a str },
}

/// What the target said about a part that it has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Receipt {
    etag: String,
    /// With the name of its element in the document.
    checksum: Option<(&'static str, String)>,
}

impl Receipt {
    pub fn etag(&self) -> &str {
        &self.etag
    }

    pub fn checksum(&self) -> Option<&str> {
        self.checksum.as_ref().map(|(_, value)| &**value)
    }

    /// What it adds to the memory that an upload needs.
    pub fn is_empty(&self) -> bool {
        self.etag.is_empty()
    }
}

/// What completes an upload of these parts, as v5 writes it.
pub fn document<'a>(parts: impl Iterator<Item = (u32, &'a Receipt)>) -> String {
    let mut text = String::from("<CompleteMultipartUpload>\n");
    for (number, receipt) in parts {
        write!(
            text,
            "\t<Part>\n\t\t<PartNumber>{number}</PartNumber>\n\t\t<ETag>"
        )
        .unwrap();
        escape(&receipt.etag, &mut text);
        text.push_str("</ETag>");
        if let Some((name, value)) = &receipt.checksum {
            write!(text, "\n\t\t<{name}>").unwrap();
            escape(value, &mut text);
            write!(text, "</{name}>").unwrap();
        }
        text.push_str("\n\t</Part>\n");
    }
    text.push_str("</CompleteMultipartUpload>");
    text
}

/// An ETag has quotes, which are plain text there.
fn escape(text: &str, out: &mut String) {
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            c => out.push(c),
        }
    }
}

struct Errand<'a> {
    length: usize,
    headers: &'a [(String, String)],
    query: Query<'a>,
    starts: bool,
}

impl Payload for Errand<'_> {
    const EXTRA: bool = true;
    const WHOLE: bool = false;

    fn length(&self) -> usize {
        self.length
    }

    fn signed(&self) -> impl Display {
        Names(self.headers)
    }

    fn each<'a>(&'a self, visit: &mut impl FnMut(&'a str, &'a str)) {
        self.headers.iter().for_each(|(k, v)| visit(k, v));
    }

    fn query(&self) -> Option<Query<'_>> {
        Some(self.query)
    }

    fn starts_upload(&self) -> bool {
        self.starts
    }
}

/// Why the target did not complete an upload, although its status said so.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// For a log.
    pub code: String,
    /// Whether another upload may do better.
    pub passes: bool,
}

/// The answer to one of these requests.
#[derive(Default)]
pub struct Reply {
    pub named: Named,
    etag: Option<String>,
    tagged: bool,
    checksum: Option<String>,
    /// The header and the element of the checksum that a part has.
    wanted: Option<(&'static str, &'static str)>,
    body: Vec<u8>,
    /// A status that says that the request has failed.
    failed: Option<u16>,
    refusal: Option<Refusal>,
}

impl Visitor for Reply {
    fn status(&mut self, status: u16) {
        self.failed = (!(200..300).contains(&status)).then_some(status);
    }

    fn header(&mut self, name: &str, raw: &[u8]) {
        let text = || String::from_utf8_lossy(raw.trim_ascii()).into_owned();
        if name.eq_ignore_ascii_case("etag") {
            (self.etag, self.tagged) = (Some(text()), true);
        } else if self
            .wanted
            .is_some_and(|(header, _)| name.eq_ignore_ascii_case(header))
        {
            self.checksum = Some(text());
        } else {
            self.named.header(name, raw);
        }
    }

    fn body(&mut self, mut part: &[u8]) {
        if self.body.is_empty() {
            // S3 keeps a connection open with spaces.
            part = part.trim_ascii_start();
        }
        while !part.is_empty() {
            if self.body.len() == MAX_BYTES && !self.make_room() {
                return;
            }
            let room = MAX_BYTES - self.body.len();
            let (now, rest) = part.split_at(part.len().min(room));
            self.body.extend_from_slice(now);
            part = rest;
        }
    }
}

impl Reply {
    /// Whether the document of a good answer about a copy says that there is none.
    pub(super) fn copied(&self) -> Result<(), RequestError> {
        refusal(&self.body).map_or(Ok(()), |Refusal { passes, .. }| {
            Err(RequestError::NotCopied { passes })
        })
    }

    /// What the answer says about the object.
    pub(super) fn into_named(self) -> Named {
        self.named
    }

    /// Forget what is before the first element, which can be long. `false` if
    /// there is nothing.
    fn make_room(&mut self) -> bool {
        let done = self.body.len() - skip(&self.body).len();
        if done > 0 {
            self.body.drain(..done);
            return true;
        }
        let Some(start) = OPEN.iter().find(|start| self.body.starts_with(start)) else {
            return false;
        };
        // All that matters of it is its end, which may have begun.
        self.body.drain(start.len()..self.body.len() - 2);
        true
    }

    /// Whether the target has said what its name for a part is. Without one,
    /// nobody can complete the upload.
    pub fn check_part(&self) -> Result<(), RequestError> {
        let named = self.etag.as_ref().is_some_and(|etag| !etag.is_empty());
        named.then_some(()).ok_or(RequestError::NoETag)
    }

    /// What completing the upload needs to know about the part.
    pub fn receipt(&mut self) -> Receipt {
        let checksum = self.checksum.take();
        Receipt {
            etag: self.etag.take().unwrap_or_default(),
            checksum: self.wanted.map(|(_, element)| element).zip(checksum),
        }
    }

    /// Whether there was an ETag at all, for [RequestError::NoETag].
    pub fn has_etag(&self) -> bool {
        self.tagged
    }

    /// For [RequestError::NoUpload].
    pub fn beginning(&self) -> String {
        let text = String::from_utf8_lossy(&self.body);
        text.chars().take(EXCERPT).collect()
    }

    /// The target has begun to say that it refuses the request.
    pub fn is_refused(&self) -> bool {
        self.failed.is_some()
    }

    /// The ID of the upload that was started.
    pub fn upload(&self) -> Result<String, RequestError> {
        // [Self::make_room] can have left something odd before the document.
        let id = element(skip(&self.body), "UploadId");
        id.filter(|id| self.failed.is_none() && !id.trim().is_empty())
            .ok_or(RequestError::NoUpload)
    }

    /// Only after [RequestError::Refused].
    pub fn refusal(&mut self) -> Option<Refusal> {
        self.refusal.take()
    }
}

/// The text of the first element with this name. What follows it may be
/// missing or cut in the middle of a character.
fn element(text: &[u8], name: &str) -> Option<String> {
    let mut reader = reader(text.utf8_chunks().next()?.valid());
    let mut found: Option<String> = None;
    loop {
        let part = match next(&mut reader)? {
            Event::Start(tag) if found.is_none() => {
                if tag.local_name().into_inner() == name {
                    found = Some(String::new());
                }
                continue;
            }
            Event::End(_) if found.is_some() => return found,
            Event::Start(_) | Event::Eof => return None,
            Event::Text(text) => text.xml10_content(),
            Event::CData(text) => text.xml10_content(),
            Event::GeneralRef(name) => match name.resolve_char_ref().ok()? {
                Some(c) => c.to_string().into(),
                None => resolve_predefined_entity(&name)?.into(),
            },
            _ => continue,
        };
        if let Some(found) = &mut found {
            found.push_str(&part);
        }
    }
}

/// How a declaration and a comment start.
const OPEN: [&[u8]; 2] = [b"<?", b"<!--"];

/// What follows all the spaces, declarations and comments at the beginning
/// that have an end.
fn skip(text: &[u8]) -> &[u8] {
    let mut rest = text;
    loop {
        rest = rest.trim_ascii_start();
        let after = |start: &[u8], end: &[u8]| {
            let inside = rest.strip_prefix(start)?;
            Some(&inside[find(inside, end)? + end.len()..])
        };
        let next = rest
            .strip_prefix(b"\xEF\xBB\xBF")
            .or_else(|| after(OPEN[0], b"?>"))
            .or_else(|| after(OPEN[1], b"-->"));
        match next {
            Some(next) => rest = next,
            None => return rest,
        }
    }
}

/// A document from its first element on. None if it ends before that, or has
/// something there that S3 never sends.
fn root(text: &[u8]) -> Option<&[u8]> {
    let rest = skip(text);
    (!rest.starts_with(b"<!") && !rest.starts_with(OPEN[0])).then_some(rest)
}

/// Whether an answer with a good status is an error document. S3 can find out
/// late that it cannot complete an upload or a copy, and keeps the connection
/// open with spaces until then. As in v5, an answer without any element is a good one.
fn refusal(body: &[u8]) -> Option<Refusal> {
    let unreadable = || Refusal {
        code: "(unreadable)".into(),
        passes: true,
    };
    let Some(document) = root(body) else {
        return Some(unreadable());
    };
    let rest = document.strip_prefix(b"<")?;
    let Some(end) = rest.iter().position(|b| b" \t\r\n/>".contains(b)) else {
        return Some(unreadable());
    };
    let name = &rest[..end];
    if name.rsplit(|b| *b == b':').next() != Some(b"Error") {
        return None;
    }
    let code = element(document, "Code").unwrap_or_default();
    let code = code.trim();
    let plain = |c: char| c.is_ascii_alphanumeric() || "._-".contains(c);
    let (code, passes) = match code {
        "" => ("(missing)", true),
        _ if code.len() <= MAX_CODE && code.chars().all(plain) => (code, PASSING.contains(&code)),
        _ => ("(unreadable)", false),
    };
    Some(Refusal {
        code: code.into(),
        passes,
    })
}

fn find(text: &[u8], what: &[u8]) -> Option<usize> {
    text.windows(what.len()).position(|part| part == what)
}

impl Client {
    /// For the answer to an offer of a part, which another request makes.
    #[cfg_attr(not(feature = "rdma"), allow(dead_code))]
    pub fn expect_part(&self, reply: &mut Reply) {
        let options = self.credentials.options.as_ref();
        let checksum = match &self.config.sdk {
            Some(sdk) => Some(sdk.checksum()),
            None => options.and_then(|options| options.checksum),
        };
        reply.wanted = checksum.and_then(|kind| Some((kind.header(), kind.element()?)));
    }

    /// Put `content` at the target as a part of the object at `path`.
    pub async fn put_part<const ACQUIRED: bool>(
        &mut self,
        path: &str,
        part: Part<'_>,
        content: &[u8],
        reply: &mut Reply,
    ) -> Result<u64, RequestError> {
        self.expect_part(reply);
        let object = Object {
            part: Some(part),
            ..Object::plain(path)
        };
        self.request_object::<ACQUIRED>("PUT", object, content, reply)
            .await
    }

    /// Start, complete or abort an upload of the object at `path`.
    pub async fn manage_upload<const ACQUIRED: bool>(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        let done = self.errand::<ACQUIRED>(path, action, reply).await;
        self.traced(done, |()| 0)
    }

    async fn errand<const ACQUIRED: bool>(
        &mut self,
        path: &str,
        action: Action<'_>,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        self.prepare_object("PUT", path, "", &[])?;
        if self.sender.is_some() {
            let what = match action {
                Action::Start { headers } => What::Start { headers },
                Action::Complete { upload, parts, .. } => What::Complete { upload, parts },
                Action::Abort { upload } => What::Abort { upload },
            };
            let response = self.delegate(path, Some(what), reply).await?;
            return judge(response.status, action, reply);
        }
        self.acquire::<ACQUIRED>().await?;
        let (method, query, body, headers) = match action {
            Action::Start { headers } => {
                let all = Query {
                    encoded: "uploads=",
                    resource: ("?uploads", ""),
                };
                ("POST", all, "", headers)
            }
            Action::Complete {
                upload, document, ..
            } => {
                let query = query(&mut self.query, None, upload);
                ("POST", query, document, &[] as &[_])
            }
            Action::Abort { upload } => {
                ("DELETE", query(&mut self.query, None, upload), "", &[] as _)
            }
        };
        let errand = Errand {
            length: body.len(),
            headers,
            query,
            starts: matches!(action, Action::Start { .. }),
        };
        self.signer.headers(
            &self.credentials,
            method,
            &self.path,
            errand,
            SystemTime::now(),
            &mut self.head,
        )?;
        let status = self.exchange(body.as_bytes(), reply).await?.status;
        judge(status, action, reply)
    }
}

/// Whether the target has done it.
fn judge(status: u16, action: Action<'_>, reply: &mut Reply) -> Result<(), RequestError> {
    if !(200..300).contains(&status) {
        return Err(RequestError::Http(status));
    }
    match action {
        Action::Start { .. } => reply.upload().map(drop),
        Action::Complete { .. } => match refusal(&reply.body) {
            Some(refusal) => {
                let passes = refusal.passes;
                reply.refusal = Some(refusal);
                Err(RequestError::Refused { passes })
            }
            None => Ok(()),
        },
        Action::Abort { .. } => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_arguments_of_a_part_are_signed_as_they_are() {
        let mut text = String::from("old");
        let part = Part {
            number: 10,
            upload: "a/b+c~d",
        };
        let Query { encoded, resource } = part.query(&mut text);
        assert_eq!(encoded, "partNumber=10&uploadId=a%2Fb%2Bc~d");
        assert_eq!(resource, ("", "?partNumber=10&uploadId=a/b+c~d"));
        let Query { encoded, resource } = query(&mut text, None, "x=");
        assert_eq!((encoded, resource.1), ("uploadId=x%3D", "?uploadId=x="));
    }

    #[test]
    fn a_document_has_each_part_as_the_target_named_it() {
        let receipt = |etag: &str, checksum: Option<&str>| Receipt {
            etag: etag.into(),
            checksum: checksum.map(|text| ("ChecksumCRC32", text.into())),
        };
        let parts = [receipt("\"ab-1\"", None), receipt("<&>", Some("i9aeUg=="))];
        assert_eq!(
            document((1..).zip(&parts)),
            "<CompleteMultipartUpload>\n\
             \t<Part>\n\t\t<PartNumber>1</PartNumber>\n\t\t<ETag>\"ab-1\"</ETag>\n\t</Part>\n\
             \t<Part>\n\t\t<PartNumber>2</PartNumber>\n\t\t<ETag>&lt;&amp;&gt;</ETag>\n\
             \t\t<ChecksumCRC32>i9aeUg==</ChecksumCRC32>\n\t</Part>\n</CompleteMultipartUpload>"
        );
    }

    #[test]
    fn an_upload_has_the_id_of_the_answer() {
        let answer = |status, text: &[u8]| {
            let mut reply = Reply::default();
            reply.status(status);
            reply.body(text);
            reply.upload().ok()
        };
        let id = |text: &[u8]| answer(200, text);
        let root = |inside: &str| {
            format!(
                "<?xml version=\"1.0\"?>\n<InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>b</Bucket><Key>UploadId</Key>{inside}</InitiateMultipartUploadResult>"
            )
        };
        for (text, expected) in [
            (root("<UploadId>a+b/c=</UploadId>"), Some("a+b/c=")),
            (root("<UploadId>a&amp;&#98;</UploadId>"), Some("a&b")),
            (root("<a:UploadId>1</a:UploadId>"), Some("1")),
            ("<a><UploadId>1</UploadId><b>".into(), Some("1")),
            (root("<UploadId/>"), None),
            (root("<UploadId> </UploadId>"), None),
            (root("<UploadId>1<a/></UploadId>"), None),
            (root(""), None),
            ("<UploadId>cut".into(), None),
            ("".into(), None),
        ] {
            assert_eq!(id(text.as_bytes()).as_deref(), expected, "{text}");
        }
        // The answer may have been cut anywhere.
        assert_eq!(
            id(b"<a><UploadId>1</UploadId><b>\xC3").as_deref(),
            Some("1")
        );
        assert_eq!(id(b"<a><UploadId>\xC3"), None);
        // Whatever a long comment has where the buffer is full.
        let comments = (0..3).map(|n| format!("<!--{}é!-->", "x".repeat(MAX_BYTES - 8 + n)));
        let other = format!("<?s {}   ?>", "x".repeat(MAX_BYTES - 7));
        for start in comments.chain([other]) {
            let text = root("<UploadId>1</UploadId>").replace("<?xml version=\"1.0\"?>", &start);
            assert_eq!(id(text.as_bytes()).as_deref(), Some("1"));
        }
        // No upload has started, whatever it says.
        assert_eq!(answer(500, b"<a><UploadId>1</UploadId></a>"), None);
    }

    #[test]
    fn a_completed_upload_can_be_refused_late() {
        let of = |text: &str| refusal(text.as_bytes()).map(|r| (r.code, r.passes));
        let found = |code: &str, passes| Some((code.to_owned(), passes));
        for (text, expected) in [
            ("", None),
            (" \n ", None),
            (
                "<CompleteMultipartUploadResult><Code>a</Code></CompleteMultipartUploadResult>",
                None,
            ),
            ("<Errors><Code>InternalError</Code></Errors>", None),
            ("OK", None),
            ("<?xml version=\"1.0\"?>\n", None),
            ("<a:ErrorResult/>", None),
            // Nobody can tell what these are.
            ("<Error", found("(unreadable)", true)),
            ("<", found("(unreadable)", true)),
            ("<?xml version=\"1.0\"", found("(unreadable)", true)),
            ("<!-- <Error/>", found("(unreadable)", true)),
            ("<!DOCTYPE html><html/>", found("(unreadable)", true)),
            (
                "\u{feff}<?xml version=\"1.0\"?><!-- > --><?a <b?>\n<!----> <s3:Error><Code>InvalidPart</Code></s3:Error>",
                found("InvalidPart", false),
            ),
            (
                "  \r\n<?xml version=\"1.0\"?>\n<Error><Code> InternalError </Code></Error>",
                found("InternalError", true),
            ),
            (
                "<Error><Code>SlowDown</Code></Error>",
                found("SlowDown", true),
            ),
            (
                "<Error a='b'><Code>InvalidPart</Code></Error>",
                found("InvalidPart", false),
            ),
            ("<Error><Code></Code></Error>", found("(missing)", true)),
            ("<Error/>", found("(missing)", true)),
            (
                "<e:Error><e:Key>k</e:Key><e:Code>InvalidPart</e:Code></e:Error>",
                found("InvalidPart", false),
            ),
            (
                "<e:Error><e:Code></e:Code>a<b/></e:Error>",
                found("(missing)", true),
            ),
            (
                "<s3:Error xmlns:s3='urn:s3'><!-- <s3:Code>Wrong</s3:Code> --><s3:Code xmlns:s3='urn:s3'>AccessDenied</s3:Code></s3:Error>",
                found("AccessDenied", false),
            ),
            ("<Error><Code>Cut", found("(missing)", true)),
            (
                "<Error><Code>a b</Code></Error>",
                found("(unreadable)", false),
            ),
        ] {
            assert_eq!(of(text), expected, "{text}");
        }
        let long = format!("<Error><Code>{}</Code></Error>", "a".repeat(65));
        assert_eq!(of(&long), found("(unreadable)", false));
        let gap = " ".repeat(4 << 10);
        for start in ["", "<?xml version=\"1.0\"?>"] {
            let late = format!("{start}{gap}<Error>{gap}<Code>a</Code></Error>");
            assert_eq!(of(&late), found("a", false));
        }
        // However long it takes, and however the answer comes.
        for start in ["", "<?xml version=\"1.0\"?>", "<!-- a -->\n"] {
            let mut reply = Reply::default();
            reply.body(start.as_bytes());
            for n in [MAX_BYTES, MAX_BYTES - 1, 3 * MAX_BYTES] {
                reply.body(" ".repeat(n).as_bytes());
            }
            reply.body(b" \n<Err");
            reply.body(b"or><Code>a</Code></Error>");
            reply.body("b".repeat(MAX_BYTES).as_bytes());
            assert_eq!(refusal(&reply.body).unwrap().code, "a", "{start}");
        }
        // Wherever the buffer is full, and however long a comment is.
        let good = "<CompleteMultipartUploadResult/>";
        let bad = "<Error><Code>a</Code></Error>";
        let notes = ["<!-- > -- -> -->", "<?a ? > ?>", "<!---->"].map(str::to_owned);
        let long = [1, 2, 3].map(|n| format!("<!--{}-->", "-a".repeat(MAX_BYTES / 2 * n)));
        for note in notes.iter().chain(&long) {
            for before in MAX_BYTES - note.len().min(20) - 1..MAX_BYTES + 2 {
                let start = format!("<?xml?>{}{note}", " ".repeat(before - 7));
                for (end, expected) in [(good, None), (bad, found("a", false))] {
                    let mut reply = Reply::default();
                    reply.body(start.as_bytes());
                    reply.body(end.as_bytes());
                    let refusal = refusal(&reply.body).map(|r| (r.code, r.passes));
                    assert_eq!(refusal, expected, "{before} {end}");
                }
            }
        }
        for open in ["<!--", "<?a", "<!DOCTYPE"] {
            let mut reply = Reply::default();
            reply.body(open.as_bytes());
            reply.body(" ".repeat(3 * MAX_BYTES).as_bytes());
            reply.body(good.as_bytes());
            assert_eq!(refusal(&reply.body).unwrap().code, "(unreadable)");
        }
    }

    #[test]
    fn a_part_needs_its_etag() {
        let mut reply = Reply {
            wanted: Some(("x-amz-checksum-sha1", "ChecksumSHA1")),
            ..Reply::default()
        };
        assert_eq!(reply.check_part(), Err(RequestError::NoETag));
        reply.header("ETAG", b"  ");
        assert_eq!(reply.check_part(), Err(RequestError::NoETag));
        reply.header("ETag", b" \"a\" ");
        assert_eq!(reply.check_part(), Ok(()));
        reply.header("X-Amz-Checksum-SHA1", b" s ");
        reply.header("x-amz-checksum-crc32", b"c");
        let receipt = reply.receipt();
        assert_eq!(receipt.etag, "\"a\"");
        assert_eq!(receipt.checksum, Some(("ChecksumSHA1", "s".into())));
    }
}
