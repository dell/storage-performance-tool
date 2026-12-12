//! Zero-allocation HTTP/1.1 response parser shared by R1 (tokio) and R2 (monoio io_uring).

use std::io;

#[derive(Debug, Clone, Copy)]
pub struct ParsedResponseHead {
    pub status: u16,
    pub head_len: usize,
    pub content_length: Option<usize>,
    pub chunked: bool,
    pub connection_close: bool,
}

/// Attempts to parse an HTTP/1.1 response header from `buf`.
/// Returns `Ok(None)` if more bytes are needed.
pub fn parse_response_head(buf: &[u8]) -> io::Result<Option<ParsedResponseHead>> {
    let mut headers = [httparse::EMPTY_HEADER; 32];
    let mut resp = httparse::Response::new(&mut headers);
    match resp.parse(buf) {
        Ok(httparse::Status::Partial) => Ok(None),
        Ok(httparse::Status::Complete(head_len)) => {
            let status = resp.code.unwrap_or(0);
            let mut content_length = None;
            let mut chunked = false;
            let mut connection_close = false;
            for h in resp.headers.iter() {
                if h.name.eq_ignore_ascii_case("content-length") {
                    let s = std::str::from_utf8(h.value).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "non-utf8 Content-Length")
                    })?;
                    let len = s.trim().parse::<usize>().map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid Content-Length")
                    })?;
                    content_length = Some(len);
                } else if h.name.eq_ignore_ascii_case("transfer-encoding") {
                    if let Ok(s) = std::str::from_utf8(h.value)
                        && s.to_ascii_lowercase().contains("chunked")
                    {
                        chunked = true;
                    }
                } else if h.name.eq_ignore_ascii_case("connection")
                    && let Ok(s) = std::str::from_utf8(h.value)
                    && s.to_ascii_lowercase().contains("close")
                {
                    connection_close = true;
                }
            }
            Ok(Some(ParsedResponseHead {
                status,
                head_len,
                content_length,
                chunked,
                connection_close,
            }))
        }
        Err(e) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("HTTP/1.1 parse error: {e}"),
        )),
    }
}

/// Parses a single chunked transfer-encoding body incrementally from `buf[pos..]`.
/// Returns `(consumed_bytes, done)` or an error on malformed chunk framing.
pub fn scan_chunked_progress(buf: &[u8]) -> io::Result<(usize, bool)> {
    let mut idx = 0usize;
    loop {
        let Some(crlf) = find_crlf(&buf[idx..]) else {
            return Ok((idx, false));
        };
        let line = std::str::from_utf8(&buf[idx..idx + crlf])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size line"))?;
        let hex_part = line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(hex_part, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk hex size"))?;
        let after_size = idx + crlf + 2;
        if chunk_len == 0 {
            // Require trailing CRLF after 0-length terminator chunk.
            if buf.len() >= after_size + 2 {
                return Ok((after_size + 2, true));
            }
            return Ok((idx, false));
        }
        let chunk_end = after_size + chunk_len + 2;
        if buf.len() < chunk_end {
            return Ok((idx, false));
        }
        idx = chunk_end;
    }
}

#[inline]
fn find_crlf(slice: &[u8]) -> Option<usize> {
    slice.windows(2).position(|w| w == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_content_length_and_connection_close() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 4096\r\nConnection: close\r\n\r\nbody";
        let h = parse_response_head(raw).unwrap().unwrap();
        assert_eq!(h.status, 200);
        assert_eq!(h.content_length, Some(4096));
        assert!(!h.chunked);
        assert!(h.connection_close);
        assert_eq!(&raw[h.head_len..], b"body");
    }

    #[test]
    fn returns_none_for_partial_headers() {
        assert!(
            parse_response_head(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn scans_chunked_encoding_progress() {
        let body = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
        let (consumed, done) = scan_chunked_progress(&body[..10]).unwrap();
        assert_eq!(consumed, 9);
        assert!(!done);
        let (consumed_all, done_all) = scan_chunked_progress(body).unwrap();
        assert_eq!(consumed_all, body.len());
        assert!(done_all);
    }
}
