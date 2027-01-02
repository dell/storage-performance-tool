//! Several parts of an object in one request, or all of it, whose content
//! somebody knows. Like [crate::range], this takes only an answer with exactly
//! what was requested.
use super::{
    Client, Named, RequestError, encode, multipart::Reply, named, range::content_range, sdk::What,
    signing,
};
use spt_core::range::Span;
use spt_http::{Cause, Fault, Response, Visitor};
use std::time::SystemTime;

/// Finds the first byte of an object that is not what it should be, in some of
/// its bytes from the first argument on.
pub type Check<'a> = &'a mut dyn FnMut(u64, &[u8]) -> Option<u64>;

pub struct Pieces<'a> {
    /// What the Range header says after `bytes=`. None for the whole object.
    pub range: Option<&'a str>,
    pub task: Task<'a>,
}

pub enum Task<'a> {
    /// Replace these parts of the object by the same number of bytes, which
    /// have the order of the parts.
    Write(&'a [u8]),
    /// Get these parts, which have the order of the object and do not overlap.
    /// An object without any bytes has none.
    Read(&'a [Span], Option<Check<'a>>),
    /// Have the service make the object, as a copy of another one.
    Copy(Source<'a>),
}

#[derive(Clone, Copy)]
pub struct Source<'a> {
    pub path: &'a str,
    /// Empty for the current one.
    pub version: &'a str,
    /// As far as anybody knows.
    pub size: u64,
}

/// What comes next in an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// The line in front of a part, or the last one.
    Boundary,
    /// The lines about a part.
    Head,
    Data,
    /// Nothing.
    End,
}

/// Longer than any line about a part that makes sense.
const LINE: usize = 1024;

const HEAD: &str = "one of its parts has no proper head";
const RANGES: &str = "its ranges are not the requested ones";
const EARLY: &str = "it ended too early";
const SEVERAL: &str = "it says in several ways which ranges it has";

struct Answer<'a> {
    status: u16,
    /// The status of a good answer.
    wanted: u16,
    missing: Vec<Span>,
    check: Option<Check<'a>>,
    stage: Stage,
    /// The part that comes next, or its first byte without an answer yet.
    part: Option<Span>,
    at: u64,
    left: u64,
    /// In front of each part, if there are several ones.
    boundary: Option<Vec<u8>>,
    line: Vec<u8>,
    failure: Option<RequestError>,
    named: Named,
}

impl<'a> Answer<'a> {
    fn new(range: bool, spans: &[Span], check: Option<Check<'a>>) -> Self {
        let mut answer = Self {
            status: 0,
            wanted: if range { 206 } else { 200 },
            missing: spans.to_vec(),
            check,
            stage: Stage::Boundary,
            part: None,
            at: 0,
            left: 0,
            boundary: None,
            line: Vec::new(),
            failure: None,
            named: Named::default(),
        };
        if !range {
            answer.part = spans.first().copied();
            answer.begin();
        }
        answer
    }

    fn fail(&mut self, reason: &'static str) {
        self.failure.get_or_insert(RequestError::Range(reason));
    }

    /// A Content-Range header of the answer, or of one of its parts.
    fn range(&mut self, value: &[u8]) {
        match content_range(value) {
            Some((span, _)) if self.part.is_none() => self.part = Some(span),
            _ => self.fail("it has no proper Content-Range"),
        }
    }

    /// The bytes of the next part follow. As HTTP has it, a server can put
    /// several ranges into one, with what is between them.
    fn begin(&mut self) {
        let Some(part) = self.part.take() else {
            self.stage = Stage::End;
            return;
        };
        let (first, last) = (part.first(), part.last());
        let from = self.missing.iter().position(|span| span.first() == first);
        let to = self.missing.iter().position(|span| span.last() == last);
        let (Some(from), Some(to)) = (from, to) else {
            return self.fail(RANGES);
        };
        // The end is not before the beginning, so this is no empty range.
        self.missing.drain(from..=to);
        (self.at, self.left) = (first, part.length());
        self.stage = Stage::Data;
    }

    fn data(&mut self, data: &[u8]) {
        if let Some(check) = &mut self.check
            && let Some(at) = check(self.at, data)
        {
            self.failure.get_or_insert(RequestError::Differs(at));
        }
        self.at += data.len() as u64;
        self.left -= data.len() as u64;
        if self.left == 0 {
            self.stage = match &self.boundary {
                Some(_) => Stage::Boundary,
                None => Stage::End,
            };
        }
    }

    /// Without the line break.
    fn line(&mut self, line: &[u8]) {
        if self.stage == Stage::Head {
            if line.is_empty() {
                match &self.part {
                    Some(_) => self.begin(),
                    None => self.fail(HEAD),
                }
            } else if let Some(colon) = line.iter().position(|b| *b == b':') {
                let (name, value) = line.split_at(colon);
                if name.eq_ignore_ascii_case(b"content-range") {
                    self.range(&value[1..]);
                }
            } else {
                self.fail(HEAD);
            }
            return;
        }
        let boundary = self.boundary.as_deref().unwrap_or_default();
        match line.trim_ascii_end().strip_prefix(boundary) {
            Some(b"") => self.stage = Stage::Head,
            Some(b"--") => self.stage = Stage::End,
            // A break is in front of each boundary.
            _ if line.is_empty() => {}
            _ => self.fail("it has something else between its parts"),
        }
    }

    fn end(&mut self, result: Result<(), Fault>) -> Result<(), RequestError> {
        let invalid = |reason| Err(RequestError::Range(reason));
        let several = self.status == self.wanted && self.boundary.is_some();
        if several && result.is_ok() && self.failure.is_none() {
            // The last line needs no break.
            if self.stage != Stage::End && !self.line.is_empty() {
                let line = std::mem::take(&mut self.line);
                self.line(line.trim_ascii_end());
            }
            if self.stage != Stage::End {
                self.fail(EARLY);
            }
        }
        match result {
            Err(fault) => match (fault.cause, self.failure) {
                (Cause::Framing, _) => invalid("it is not valid HTTP"),
                (Cause::Io, _) => Err(RequestError::Transport),
                (Cause::Refused, _) if self.status != self.wanted => invalid(match self.wanted {
                    206 => "its status is not 206",
                    _ => "its status is not 200",
                }),
                (Cause::Refused, Some(reason)) => Err(reason),
                (Cause::Refused, None) => invalid("it has no Content-Range"),
            },
            Ok(()) if self.status != self.wanted => Err(RequestError::Http(self.status)),
            Ok(()) => match self.failure {
                Some(reason) => Err(reason),
                // Its list says that the object has more.
                None if self.wanted == 200 && self.left > 0 => Err(RequestError::Differs(self.at)),
                None if self.left > 0 || !self.missing.is_empty() => invalid(EARLY),
                None => Ok(()),
            },
        }
    }
}

impl Visitor for Answer<'_> {
    fn status(&mut self, status: u16) {
        self.status = status;
    }

    fn header(&mut self, name: &str, value: &[u8]) {
        self.named.header(name, value);
        if self.status != 206 {
            return;
        }
        // Any of them alone says which bytes follow.
        let known = self.part.is_some() || self.boundary.is_some();
        if name.eq_ignore_ascii_case("content-range") {
            match known {
                false => self.range(value),
                true => self.fail(SEVERAL),
            }
        } else if name.eq_ignore_ascii_case("content-type")
            && let Some(boundary) = boundary(value)
        {
            match known {
                false => self.boundary = Some(boundary),
                true => self.fail(SEVERAL),
            }
        }
    }

    fn body(&mut self, mut data: &[u8]) {
        if self.status != self.wanted {
            return;
        }
        if self.boundary.is_none() && self.part.is_some() {
            self.begin();
        }
        while !data.is_empty() && self.failure.is_none() {
            match self.stage {
                Stage::Data => {
                    let size = self.left.min(data.len() as u64) as usize;
                    let (now, rest) = data.split_at(size);
                    self.data(now);
                    data = rest;
                }
                Stage::End if self.boundary.is_some() => return,
                Stage::End if self.wanted == 200 => {
                    self.failure = Some(RequestError::Differs(self.at));
                }
                Stage::End => self.fail("it has too many bytes"),
                Stage::Boundary | Stage::Head => {
                    let end = data.iter().position(|b| *b == b'\n');
                    let (now, rest) = data.split_at(end.map_or(data.len(), |end| end + 1));
                    data = rest;
                    if self.line.len() + now.len() > LINE {
                        return self.fail(HEAD);
                    }
                    self.line.extend_from_slice(now);
                    if end.is_some() {
                        let line = std::mem::take(&mut self.line);
                        self.line(line.trim_ascii_end());
                    }
                }
            }
        }
    }

    fn refuses(&self) -> bool {
        // All of an error has to come for the next request on the connection.
        let good = match self.status {
            206 => {
                let known = self.boundary.is_some() || self.part.is_some();
                self.wanted == 206 && (known || self.stage != Stage::Boundary)
            }
            200..300 => self.wanted == self.status,
            _ => true,
        };
        !good || self.failure.is_some()
    }
}

/// What is in front of each part if the answer has this content type.
fn boundary(value: &[u8]) -> Option<Vec<u8>> {
    let value = std::str::from_utf8(value).ok()?;
    let mut all = value.split(';').map(str::trim);
    if !all.next()?.eq_ignore_ascii_case("multipart/byteranges") {
        return None;
    }
    let text = all.find_map(|one| {
        let (name, text) = one.split_once('=')?;
        let named = name.trim_end().eq_ignore_ascii_case("boundary");
        named.then(|| text.trim_start().trim_matches('"'))
    })?;
    (!text.is_empty()).then(|| format!("--{text}").into_bytes())
}

impl Client {
    /// Do this with the object at `path`, or with this version of it, on the
    /// connection from before. Afterwards `version` is that of a good answer,
    /// if the step works with versions. This ends with the number of bytes
    /// that were wanted.
    pub async fn request_pieces(
        &mut self,
        path: &str,
        version: &mut String,
        pieces: Pieces<'_>,
    ) -> Result<u64, RequestError> {
        let Pieces { range, task } = pieces;
        if let Task::Copy(source) = task {
            return self.copy(path, version, source).await;
        }
        let special = self.config.special.as_ref();
        let versions = special.is_some_and(|special| special.versions);
        let (method, body, mut answer) = match task {
            Task::Write(body) => ("PUT", body, None),
            Task::Read(spans, check) => {
                let size = spans.iter().map(|span| span.length()).sum();
                let answer = Answer::new(range.is_some(), spans, check);
                ("GET", &[] as &[u8], Some((size, answer)))
            }
            Task::Copy(_) => unreachable!("it has its own request"),
        };
        if self
            .prepare_path(method, path, body)
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        let by_sdk = self.sender.is_some();
        if by_sdk && (answer.is_some() || range.is_some_and(|range| !is_whole(range, body))) {
            return Err(RequestError::Transport);
        }
        if !by_sdk {
            let payload = signing::Pieces {
                body,
                range,
                query: named(version, &mut self.query),
            };
            self.signer.headers(
                &self.credentials,
                method,
                &self.path,
                payload,
                SystemTime::now(),
                &mut self.head,
            )?;
        }
        let head = self.head.as_bytes();
        let connection = &mut self.connection;
        let (result, named) = if by_sdk {
            let what = What::Put {
                body,
                headers: &[],
                sha256: None,
            };
            let mut named = Named::default();
            let sent = self.delegate(path, Some(what), &mut named).await;
            (sent.and_then(|response| stored(response, body)), named)
        } else if let Some((size, answer)) = &mut answer {
            let result = connection
                .request_connected_visited(head, body, answer)
                .await;
            if let Ok(response) = &result {
                (self.latency_us, self.ttfb_us) = (response.latency_us, response.ttfb_us);
            }
            let result = answer.end(result.map(drop)).map(|()| *size);
            (result, std::mem::take(&mut answer.named))
        } else {
            let mut named = Named::default();
            let sent = connection.request_connected_visited(head, body, &mut named);
            let result = match sent.await {
                Ok(response) => {
                    (self.latency_us, self.ttfb_us) = (response.latency_us, response.ttfb_us);
                    stored(response, body)
                }
                Err(_) => Err(RequestError::Transport),
            };
            (result, named)
        };
        if !versions {
            return result;
        }
        let bytes = named.judge(version, result)?;
        named.replace(version)?;
        Ok(bytes)
    }
}

/// The answer about a copy, which can also name the version of the source.
#[derive(Default)]
struct Copied {
    reply: Reply,
    source: Named,
}

impl Visitor for Copied {
    fn status(&mut self, status: u16) {
        self.reply.status(status);
    }

    fn header(&mut self, name: &str, raw: &[u8]) {
        if name.eq_ignore_ascii_case("x-amz-copy-source-version-id") {
            self.source.header("x-amz-version-id", raw);
        } else {
            self.reply.header(name, raw);
        }
    }

    fn body(&mut self, part: &[u8]) {
        self.reply.body(part);
    }
}

impl Client {
    async fn copy(
        &mut self,
        path: &str,
        version: &mut String,
        source: Source<'_>,
    ) -> Result<u64, RequestError> {
        if self
            .prepare_path("PUT", path, &[])
            .map_err(|_| RequestError::Transport)?
            || !super::is_object(source.path)
        {
            return Err(RequestError::Transport);
        }
        let named = &mut self.query;
        named.clear();
        encode::<true>(source.path, named);
        if !source.version.is_empty() {
            named.push_str("?versionId=");
            encode::<false>(source.version, named);
        }
        let mut reply = Copied::default();
        let sent = if self.sender.is_some() {
            let named = std::mem::take(&mut self.query);
            let what = What::Copy { source: &named };
            let sent = self.delegate(path, Some(what), &mut reply).await;
            self.query = named;
            sent
        } else {
            self.signer.headers(
                &self.credentials,
                "PUT",
                &self.path,
                signing::Copied(&self.query),
                SystemTime::now(),
                &mut self.head,
            )?;
            let head = self.head.as_bytes();
            let connection = &mut self.connection;
            let sent = connection.request_connected_visited(head, &[], &mut reply);
            let sent = sent.await;
            if let Ok(response) = &sent {
                (self.latency_us, self.ttfb_us) = (response.latency_us, response.ttfb_us);
            }
            sent.map_err(|_| RequestError::Transport)
        };
        let result = match sent?.status {
            200 | 201 | 204 if reply.reply.refuses_copy() => Err(RequestError::NotCopied),
            200 | 201 | 204 => Ok(source.size),
            status => Err(RequestError::Http(status)),
        };
        if !source.version.is_empty() {
            // It can be a copy of another one.
            reply.source.judge(source.version, result)?;
        }
        let special = self.config.special.as_ref();
        if !special.is_some_and(|special| special.versions) {
            return result;
        }
        let named = reply.reply.into_named();
        let bytes = named.judge(version, result)?;
        named.replace(version)?;
        Ok(bytes)
    }
}

/// Whether a Range header says the same as none.
fn is_whole(range: &str, body: &[u8]) -> bool {
    let last = range.strip_prefix("0-").and_then(|last| last.parse().ok());
    last.and_then(|last: u64| last.checked_add(1)) == Some(body.len() as u64)
}

fn stored(response: Response, body: &[u8]) -> Result<u64, RequestError> {
    match response.status {
        // The last one is right for a part of an object.
        200 | 201 | 204 | 206 => Ok(body.len() as u64),
        status => Err(RequestError::Http(status)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span(first: u64, last: u64) -> Span {
        Span::new(first, last - first + 1).unwrap()
    }

    /// Byte `n` of an object is `n` itself.
    fn bytes(first: u8, last: u8) -> Vec<u8> {
        (first..=last).collect()
    }

    fn check(at: u64, data: &[u8]) -> Option<u64> {
        let wrong = data.iter().zip(at..).find(|(b, at)| u64::from(**b) != *at);
        wrong.map(|(_, at)| at)
    }

    type Head<'a> = (u16, &'a [(&'a str, &'a str)]);

    /// What becomes of this answer, in pieces of every size.
    fn judge(
        range: bool,
        spans: &[Span],
        (status, headers): Head<'_>,
        body: &[u8],
    ) -> Result<(), RequestError> {
        let mut results = [1, 2, 3, 7, 100, 1000].map(|n| {
            let mut check = check;
            let mut answer = Answer::new(range, spans, Some(&mut check));
            answer.status(status);
            for (name, value) in headers {
                answer.header(name, value.as_bytes());
            }
            let refused = Err(Fault {
                cause: Cause::Refused,
                text: "",
            });
            if answer.refuses() {
                return answer.end(refused);
            }
            for part in body.chunks(n) {
                answer.body(part);
                if answer.refuses() {
                    return answer.end(refused);
                }
            }
            answer.end(Ok(()))
        });
        assert!(results.iter().all(|result| *result == results[0]));
        std::mem::replace(&mut results[0], Ok(()))
    }

    fn part(range: &str, data: &[u8]) -> Vec<u8> {
        let head = format!("--x y\r\nContent-Type: a/b\r\ncontent-range: bytes {range}\r\n\r\n");
        [head.as_bytes(), data, b"\r\n"].concat()
    }

    #[test]
    fn several_ranges_come_in_any_order() {
        let wanted = [span(0, 0), span(3, 6), span(7, 9)];
        let kind = [("Content-Type", "multipart/byteranges; boundary=\"x y\"")];
        let head: Head<'_> = (206, &kind);
        let end = b"--x y--\r\n".to_vec();
        let (a, b, c) = (
            part("0-0/10", &bytes(0, 0)),
            part("3-6/10", &bytes(3, 6)),
            part("7-9/*", &bytes(7, 9)),
        );
        let good = |parts: &[&Vec<u8>]| {
            let body: Vec<u8> = parts.iter().flat_map(|part| part.iter().copied()).collect();
            judge(true, &wanted, head, &body)
        };
        assert_eq!(good(&[&a, &b, &c, &end]), Ok(()));
        assert_eq!(good(&[&c, &a, &b, &b"--x y--".to_vec()]), Ok(()));
        let all = part("0-9/10", &bytes(0, 9));
        assert_eq!(good(&[&all, &end]), Ok(()));
        let two = part("3-9/10", &bytes(3, 9));
        assert_eq!(good(&[&b"\r\n".to_vec(), &two, &a, &end]), Ok(()));
        let early = Err(RequestError::Range("it ended too early"));
        assert_eq!(good(&[&a, &b, &end]), early);
        assert_eq!(good(&[&a, &b, &c[..c.len() - 4].to_vec()]), early);
        // All ranges are there, but something else was to come.
        assert_eq!(good(&[&a, &b, &c]), early);
        for rest in ["--x y", "--x y\r\nContent-Range: bytes 0-0/10\r\n"] {
            assert_eq!(good(&[&a, &b, &c, &rest.into()]), early);
        }
        let other = good(&[&a, &b, &c, &b"something".to_vec()]);
        assert!(matches!(other, Err(RequestError::Range(_))), "{other:?}");
        let ranges = Err(RequestError::Range(RANGES));
        assert_eq!(good(&[&a, &a, &b, &c, &end]), ranges);
        assert_eq!(good(&[&part("2-6/10", &bytes(2, 6))]), ranges);
        assert_eq!(good(&[&part("3-8/10", &bytes(3, 8))]), ranges);
        let wrong = part("3-6/10", &[3, 4, 0, 6]);
        assert_eq!(good(&[&a, &wrong, &c]), Err(RequestError::Differs(5)));
        for broken in ["--x y\r\n\r\n", "--x y\r\nContent-Range\r\n\r\n"] {
            let broken = broken.as_bytes().to_vec();
            assert_eq!(good(&[&a, &broken]), Err(RequestError::Range(HEAD)));
        }
        assert!(matches!(
            good(&[&a, &vec![b'-'; 2000]]),
            Err(RequestError::Range(_))
        ));
        // One range for all of them needs no parts.
        let one: Head<'_> = (206, &[("Content-Range", "bytes 0-9/10")]);
        assert_eq!(judge(true, &wanted, one, &bytes(0, 9)), Ok(()));
        assert_eq!(judge(true, &wanted, one, &bytes(0, 8)), early);
        let more = Err(RequestError::Range("it has too many bytes"));
        assert_eq!(judge(true, &wanted, one, &bytes(0, 10)), more);
    }

    #[test]
    fn only_what_was_requested_counts() {
        const ONE: (&str, &str) = ("Content-Range", "bytes 3-6/7");
        const PARTS: (&str, &str) = ("Content-Type", "multipart/byteranges; boundary=a");
        const OTHER: (&str, &str) = ("Content-Type", "text/plain");
        let wanted = [span(3, 6)];
        let get = |head| judge(true, &wanted, head, &bytes(3, 6));
        assert_eq!(get((206, &[("Content-Range", "bytes 3-6/7")])), Ok(()));
        let range = |reason| Err(RequestError::Range(reason));
        assert_eq!(get((200, &[])), range("its status is not 206"));
        assert_eq!(get((206, &[])), range("it has no Content-Range"));
        assert_eq!(get((206, &[ONE, ONE])), range(SEVERAL));
        // The data would only be that of the last one.
        let both = [("Content-Range", "bytes 0-1/7"), ONE];
        let answer = judge(true, &[span(0, 1), span(3, 6)], (206, &both), &bytes(3, 6));
        assert_eq!(answer, range(SEVERAL));
        assert_eq!(get((206, &[ONE, PARTS])), range(SEVERAL));
        assert_eq!(get((206, &[PARTS, ONE])), range(SEVERAL));
        assert_eq!(get((206, &[ONE, OTHER])), Ok(()));
        assert!(get((206, &[("Content-Range", "bytes 3-6/6")])).is_err());
        assert_eq!(get((404, &[])), Err(RequestError::Http(404)));
        let all = |size: u64, head, body: &[u8]| {
            let whole = Span::new(0, size);
            judge(false, whole.as_slice(), head, body)
        };
        assert_eq!(all(5, (200, &[]), &bytes(0, 4)), Ok(()));
        assert_eq!(all(0, (200, &[]), &[]), Ok(()));
        let differs = |at| Err(RequestError::Differs(at));
        assert_eq!(all(5, (200, &[]), &bytes(0, 3)), differs(4));
        assert_eq!(all(5, (200, &[]), &bytes(0, 5)), differs(5));
        assert_eq!(all(0, (200, &[]), &bytes(0, 0)), differs(0));
        assert_eq!(all(5, (200, &[]), &[0, 1, 2, 2, 4]), differs(3));
        let part = (206, &[("Content-Range", "bytes 0-4/5")] as &[_]);
        assert_eq!(all(5, part, &bytes(0, 4)), range("its status is not 200"));
    }
}
