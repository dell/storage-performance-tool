//! Read a part of an object. Only an answer with exactly this part counts, as
//! `RangeResponseValidator` of v5 has it. It is stricter than HTTP needs.
use super::{Client, Named, RequestError, named, sdk::What, signing};
use spt_core::range::Span;
use spt_http::{Cause, Fault, Visitor};
use std::time::SystemTime;

/// What one request for a range gets. It keeps none of the payload.
#[derive(Debug)]
pub struct Reply {
    wanted: Span,
    /// The object has to have this size, if the caller needs all of it.
    size: Option<u64>,
    status: u16,
    /// How many Content-Range headers were right so far.
    ranges: u32,
    received: u64,
    failure: Option<&'static str>,
    sent: bool,
    /// Only if the step works with the versions of objects, or if the range is
    /// not all that the caller needs.
    version: Option<Named>,
}

const RANGE: &str = "its Content-Range is not the requested one";
const LENGTH: &str = "its Content-Length is not that of the range";
const SIZE: &str = "the object does not have the size that its list says";

impl Reply {
    pub fn new(wanted: Span) -> Self {
        Self {
            wanted,
            size: None,
            status: 0,
            ranges: 0,
            received: 0,
            failure: None,
            sent: false,
            version: None,
        }
    }

    /// Likewise for a part of an object with this `size`, of which others get
    /// the rest.
    pub fn of_part(wanted: Span, size: u64) -> Self {
        Self {
            size: Some(size),
            ..Self::new(wanted)
        }
    }

    pub fn span(&self) -> Span {
        self.wanted
    }

    /// The version that a good answer to [Self::of_part] names. Empty if it
    /// names none.
    pub fn version(&mut self) -> String {
        let named = self.version.take().unwrap_or_default();
        named.version().unwrap_or_default()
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
            match names(value, self.wanted) {
                Some(size) if self.ranges == 1 => {
                    let other = size.zip(self.size).is_some_and(|(a, b)| a != b);
                    other.then_some(SIZE)
                }
                _ => Some(RANGE),
            }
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

pub(super) fn trim(mut value: &[u8]) -> &[u8] {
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

/// The range in a Content-Range, `bytes FIRST-LAST/SIZE`, and the size of the
/// object. That can be unknown.
pub(super) fn content_range(value: &[u8]) -> Option<(Span, Option<u64>)> {
    let (unit, rest) = trim(value).split_at_checked(6)?;
    let dash = rest.iter().position(|b| *b == b'-')?;
    let slash = rest.iter().position(|b| *b == b'/').filter(|i| *i > dash)?;
    let size = match &rest[slash + 1..] {
        b"*" => None,
        size => Some(number(size)?),
    };
    let (first, last) = (number(&rest[..dash])?, number(&rest[dash + 1..slash])?);
    let span = Span::new(first, last.checked_sub(first)?.checked_add(1)?)?;
    let fits = unit.eq_ignore_ascii_case(b"bytes ") && size.is_none_or(|size| size > last);
    fits.then_some((span, size))
}

/// The size in a Content-Range for this `span`. It can be another one than that
/// of the object in the item list.
fn names(value: &[u8], span: Span) -> Option<Option<u64>> {
    let (found, size) = content_range(value)?;
    (found == span).then_some(size)
}

impl Client {
    /// Request the range of `reply` from this version of the object at `path`,
    /// or from the latest one if it is empty, on the connection from before.
    /// Afterwards `version` is that of a good answer, if the step works with
    /// versions.
    /// This ends with the connection if the answer does not count, because
    /// then nobody reads the rest of it, or knows what the server meant.
    pub async fn read_range(
        &mut self,
        path: &str,
        version: &mut String,
        reply: &mut Reply,
    ) -> Result<(), RequestError> {
        let span = reply.wanted;
        let special = self.config.special.as_ref();
        let versions = special.is_some_and(|special| special.versions);
        reply.version = (versions || reply.size.is_some()).then(Named::default);
        if self
            .prepare_path("GET", path, &[])
            .map_err(|_| RequestError::Transport)?
        {
            return Err(RequestError::Transport);
        }
        let result = if self.sender.is_some() {
            reply.sent = true;
            let what = What::Get {
                version,
                span: Some(span),
            };
            let sent = self.delegate(path, Some(what), reply).await;
            sent.map_err(|_| Fault {
                cause: match reply.status != 0 && reply.refuses() {
                    true => Cause::Refused,
                    false => Cause::Io,
                },
                text: "the SDK has no whole answer",
            })
        } else {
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
            )?;
            reply.sent = true;
            self.connection
                .request_connected_visited(self.head.as_bytes(), &[], reply)
                .await
        };
        if let Ok(response) = &result {
            self.latency_us = response.latency_us;
            self.ttfb_us = response.ttfb_us;
        }
        let result = reply.judge(result).and_then(|()| {
            if let Some(named) = reply.version.take_if(|_| versions) {
                return named.replace(version);
            }
            // Parts of several versions are of no use.
            let named = reply.version.as_ref();
            named.map_or(Ok(()), |named| named.check(""))
        });
        if result.is_err() {
            self.connection.close();
        }
        result
    }
}
