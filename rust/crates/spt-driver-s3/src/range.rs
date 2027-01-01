//! Read a part of an object. Only an answer with exactly this part counts, as
//! `RangeResponseValidator` of v5 has it. It is stricter than HTTP needs.
use super::{Client, Named, RequestError, named, signing};
use spt_core::range::Span;
use spt_http::{Cause, Visitor};
use std::time::SystemTime;

/// What one request for a range gets. It keeps none of the payload.
#[derive(Debug)]
pub struct Reply {
    wanted: Span,
    status: u16,
    /// How many Content-Range headers were right so far.
    ranges: u32,
    received: u64,
    failure: Option<&'static str>,
    sent: bool,
    /// Only if the step works with the versions of objects.
    version: Option<Named>,
}

const RANGE: &str = "its Content-Range is not the requested one";
const LENGTH: &str = "its Content-Length is not that of the range";

impl Reply {
    pub fn new(wanted: Span) -> Self {
        Self {
            wanted,
            status: 0,
            ranges: 0,
            received: 0,
            failure: None,
            sent: false,
            version: None,
        }
    }

    /// The payload so far, also of an answer that does not count.
    pub fn received(&self) -> u64 {
        self.received
    }

    /// Whether the request was given to a connection.
    pub fn was_sent(&self) -> bool {
        self.sent
    }

    fn judge(
        &self,
        result: Result<spt_http::Response, spt_http::Fault>,
    ) -> Result<(), RequestError> {
        let invalid = |reason| Err(RequestError::Range(reason));
        // As in v5, this comes before what the answer says.
        if let Err(fault) = &result
            && fault.cause == Cause::Framing
        {
            return invalid("it is not valid HTTP");
        }
        match self.status {
            // Without one, the answer did not get that far.
            0 | 206 => {}
            200..300 => return invalid("its status is not 206"),
            status => return Err(RequestError::Http(status)),
        }
        match result {
            Ok(_) if self.received < self.wanted.length() => invalid("it ended too early"),
            Ok(_) => Ok(()),
            Err(fault) if fault.cause == Cause::Io => Err(RequestError::Transport),
            Err(_) => invalid(self.failure.unwrap_or(RANGE)),
        }
    }
}

impl Visitor for Reply {
    fn status(&mut self, status: u16) {
        self.status = status;
    }

    fn header(&mut self, name: &str, value: &[u8]) {
        if let Some(version) = &mut self.version {
            version.header(name, value);
        }
        let value = trim(value);
        let wrong = if name.eq_ignore_ascii_case("content-range") {
            self.ranges += 1;
            (self.ranges > 1 || !names(value, self.wanted)).then_some(RANGE)
        } else if name.eq_ignore_ascii_case("content-length") {
            (number(value) != Some(self.wanted.length())).then_some(LENGTH)
        } else if name.eq_ignore_ascii_case("content-type") {
            let kind = value.split(|b| *b == b';').next().unwrap_or_default();
            trim(kind)
                .eq_ignore_ascii_case(b"multipart/byteranges")
                .then_some("it has several parts")
        } else {
            None
        };
        self.failure = self.failure.or(wrong);
    }

    fn body(&mut self, part: &[u8]) {
        self.received += part.len() as u64;
        if self.received > self.wanted.length() {
            self.failure = Some("it has too many bytes");
        }
    }

    fn refuses(&self) -> bool {
        self.status != 206 || self.ranges == 0 || self.failure.is_some()
    }
}

fn trim(mut value: &[u8]) -> &[u8] {
    while let [b' ' | b'\t', rest @ ..] | [rest @ .., b' ' | b'\t'] = value {
        value = rest;
    }
    value
}

fn number(value: &[u8]) -> Option<u64> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let n = std::str::from_utf8(value).ok()?.parse().ok()?;
    i64::try_from(n).is_ok().then_some(n)
}

/// Whether a Content-Range is `bytes FIRST-LAST/SIZE` of `span`. The size can
/// be unknown, or another one than that of the object in the item list.
fn names(value: &[u8], span: Span) -> bool {
    let of = || {
        let (unit, rest) = value.split_at_checked(6)?;
        let dash = rest.iter().position(|b| *b == b'-')?;
        let slash = rest.iter().position(|b| *b == b'/').filter(|i| *i > dash)?;
        let size = &rest[slash + 1..];
        Some(
            unit.eq_ignore_ascii_case(b"bytes ")
                && number(&rest[..dash])? == span.first()
                && number(&rest[dash + 1..slash])? == span.last()
                && (size == b"*" || number(size)? > span.last()),
        )
    };
    of().unwrap_or(false)
}

impl Client {
    /// Request `span` of this version of the object at `path`, or of the latest
    /// one if it is empty, on the connection from before. Afterwards `version`
    /// is that of a good answer, if the step works with versions.
    /// This ends with the connection if the answer does not count, because
    /// then nobody reads the rest of it, or knows what the server meant.
    pub async fn read_range(
        &mut self,
        path: &str,
        version: &mut String,
        span: Span,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        *reply = Reply::new(span);
        let special = self.config.special.as_ref();
        let versions = special.is_some_and(|special| special.versions);
        reply.version = versions.then(Named::default);
        if self
            .prepare_path("GET", path, &[])
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        let part = signing::Part {
            first: span.first(),
            last: span.last(),
            query: named(version, &mut self.query),
        };
        self.signer.headers(
            &self.credentials,
            "GET",
            &self.path,
            part,
            SystemTime::now(),
            &mut self.head,
        );
        reply.sent = true;
        let result = self
            .connection
            .request_connected_visited(self.head.as_bytes(), &[], reply)
            .await;
        if let Ok(response) = &result {
            self.latency_us = response.latency_us;
            self.ttfb_us = response.ttfb_us;
        }
        let named = reply.version.take().unwrap_or_default();
        let result = (reply.judge(result)).and_then(|()| named.replace(version));
        if result.is_err() {
            self.connection.close();
        }
        result
    }
}
