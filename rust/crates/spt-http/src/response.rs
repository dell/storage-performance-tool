//! Consume a response without retaining the payload. A chunk can be much
//! larger than the receive buffer. Only framing needs to fit in memory.

use super::{Cause, Fault, Response, Visitor};
use httparse::{EMPTY_HEADER, Status};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::timeout;

struct Input<'a, S> {
    stream: &'a mut S,
    idle: Duration,
    buf: &'a mut [u8],
    start: usize,
    end: usize,
}

struct Head {
    status: u16,
    length: Option<u64>,
    chunked: bool,
    close: bool,
}

fn parse(bytes: &[u8], visit: &mut impl Visitor) -> Result<Option<(usize, Head)>, &'static str> {
    let mut headers = [EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut headers);
    let Status::Complete(size) = response.parse(bytes).map_err(|_| "invalid HTTP response")? else {
        return Ok(None);
    };
    let mut head = Head {
        status: response.code.ok_or("missing HTTP status")?,
        length: None,
        chunked: false,
        close: response.version != Some(1),
    };
    if head.status >= 200 {
        visit.status(head.status);
    }
    for h in response.headers.iter() {
        if head.status >= 200 {
            visit.header(h.name, h.value);
        }
        if h.name.eq_ignore_ascii_case("content-length") {
            if head.length.is_some() || !h.value.iter().all(u8::is_ascii_digit) {
                return Err("invalid Content-Length");
            }
            head.length = Some(
                std::str::from_utf8(h.value)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or("invalid Content-Length")?,
            );
        } else if h.name.eq_ignore_ascii_case("transfer-encoding") {
            if head.chunked || !h.value.eq_ignore_ascii_case(b"chunked") {
                return Err("unsupported Transfer-Encoding");
            }
            head.chunked = true;
        } else if h.name.eq_ignore_ascii_case("connection") {
            head.close |= h
                .value
                .split(|&b| b == b',')
                .any(|s| s.trim_ascii().eq_ignore_ascii_case(b"close"));
        }
    }
    if head.chunked && head.length.is_some() {
        return Err("ambiguous HTTP body framing");
    }
    Ok(Some((size, head)))
}

impl<S: AsyncRead + Unpin> Input<'_, S> {
    fn available(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }

    async fn fill(&mut self) -> Result<bool, Fault> {
        if self.start != 0 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        if self.end == self.buf.len() {
            return Err("HTTP framing exceeds buffer".into());
        }
        let n = timeout(self.idle, self.stream.read(&mut self.buf[self.end..]))
            .await
            .map_err(|_| Fault::io("HTTP read timed out"))?
            .map_err(|_| Fault::io("HTTP read failed"))?;
        self.end += n;
        Ok(n != 0)
    }

    async fn more(&mut self) -> Result<(), Fault> {
        if !self.fill().await? {
            return Err(Fault::io("truncated HTTP response"));
        }
        Ok(())
    }

    async fn head(&mut self, visit: &mut impl Visitor) -> Result<Head, Fault> {
        // Allow bounded interim responses, e.g. 100 Continue. Never upgrade.
        for _ in 0..=8 {
            let (size, head) = loop {
                if let Some(parsed) = parse(self.available(), visit)? {
                    break parsed;
                }
                self.more().await?;
            };
            self.start += size;
            if head.status >= 200 {
                return Ok(head);
            }
            if head.status < 100 || head.status == 101 || head.length.is_some() || head.chunked {
                return Err("invalid interim response".into());
            }
        }
        Err("too many interim responses".into())
    }

    async fn drain(&mut self, mut n: u64, visit: &mut impl Visitor) -> Result<(), Fault> {
        while n > 0 {
            if self.available().is_empty() {
                self.more().await?;
            }
            let take = n.min(self.available().len() as u64);
            visit.body(&self.available()[..take as usize]);
            wanted(visit)?;
            self.start += take as usize;
            n -= take;
        }
        Ok(())
    }

    async fn chunked(&mut self, visit: &mut impl Visitor) -> Result<u64, Fault> {
        let mut total = 0u64;
        loop {
            let (size, length) = loop {
                let bytes = self.available();
                if !bytes.is_empty() && !bytes[0].is_ascii_hexdigit() {
                    return Err("invalid HTTP chunk size".into());
                }
                if let Status::Complete(pair) =
                    httparse::parse_chunk_size(bytes).map_err(|_| "invalid HTTP chunk size")?
                {
                    break pair;
                }
                self.more().await?;
            };
            self.start += size;
            if length == 0 {
                break;
            }
            total = total.checked_add(length).ok_or("HTTP body too large")?;
            self.drain(length, visit).await?;
            while self.available().len() < 2 {
                self.more().await?;
            }
            if !self.available().starts_with(b"\r\n") {
                return Err("invalid HTTP chunk terminator".into());
            }
            self.start += 2;
        }
        loop {
            let mut trailers = [EMPTY_HEADER; 64];
            if let Status::Complete((size, fields)) =
                httparse::parse_headers(self.available(), &mut trailers)
                    .map_err(|_| "invalid HTTP trailers")?
            {
                if fields.iter().any(|h| {
                    h.name.eq_ignore_ascii_case("content-length")
                        || h.name.eq_ignore_ascii_case("transfer-encoding")
                        || h.name.eq_ignore_ascii_case("connection")
                }) {
                    return Err("unexpected HTTP framing trailer".into());
                }
                self.start += size;
                return Ok(total);
            }
            self.more().await?;
        }
    }
}

#[inline(always)]
fn wanted(visit: &impl Visitor) -> Result<(), Fault> {
    if visit.refuses() {
        return Err(Fault {
            cause: Cause::Refused,
            text: "unwanted HTTP response",
        });
    }
    Ok(())
}

pub(super) async fn read<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut [u8],
    idle: Duration,
    start: Instant,
    is_head: bool,
    visit: &mut impl Visitor,
) -> Result<Response, Fault> {
    let mut input = Input {
        stream,
        buf,
        idle,
        start: 0,
        end: 0,
    };
    let flushed = Instant::now();
    input.more().await?;
    let first = Instant::now();
    visit.answered(flushed, first);
    let head = input.head(visit).await?;
    wanted(visit)?;
    let bytes = if is_head || head.status == 204 || head.status == 304 {
        if head.status == 204 && (head.chunked || head.length.unwrap_or(0) != 0) {
            return Err("invalid HTTP 204 body framing".into());
        }
        0
    } else if head.chunked {
        input.chunked(visit).await?
    } else if let Some(length) = head.length {
        input.drain(length, visit).await?;
        length
    } else if head.close {
        let mut total = 0u64;
        loop {
            total = total
                .checked_add(input.available().len() as u64)
                .ok_or("HTTP body too large")?;
            visit.body(input.available());
            wanted(visit)?;
            input.start = input.end;
            if !input.fill().await? {
                break total;
            }
        }
    } else {
        return Err("missing HTTP response body framing".into());
    };
    if !input.available().is_empty() {
        return Err("unexpected data after HTTP response".into());
    }
    Ok(Response {
        status: head.status,
        bytes,
        close: head.close,
        // Zero means missing in the timing API.
        latency_us: first.duration_since(flushed).as_micros().max(1) as u64,
        ttfb_us: first.duration_since(start).as_micros().max(1) as u64,
    })
}
