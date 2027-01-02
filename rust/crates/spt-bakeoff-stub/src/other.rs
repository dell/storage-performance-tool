//! Answers to requests about a part of an object, an upload in parts, many objects at once, or a listing.
//!
//! Each answer has what a client needs to go on, and nothing is remembered: an upload can be completed
//! without its parts, and a listing goes on with keys that no request has created.

use std::fmt::Write as _;
use std::ops::Range;

/// A request to delete 1,000 objects with keys of 1,024 characters fits.
pub const MOST_BODY: usize = 4 << 20;
const TAG: &str = "00000000000000000000000000000000";

#[derive(Debug, PartialEq)]
pub enum Other {
    /// A range of an object.
    Part(Range<usize>),
    /// The size of an object.
    Head,
    Begin,
    Complete,
    DeleteMany,
    /// A page from the key with this number on.
    Page {
        prefix: String,
        from: u64,
        most: u64,
        all: u64,
    },
}

/// The bytes that `bytes=A-B` names in an object of this size.
pub fn range(value: &[u8], size: usize) -> Option<Range<usize>> {
    let (from, to) = std::str::from_utf8(value)
        .ok()?
        .trim()
        .strip_prefix("bytes=")?
        .split_once('-')?;
    let from = from.parse::<usize>().ok()?;
    let to = if to.is_empty() {
        size
    } else {
        to.parse::<usize>().ok()?.checked_add(1)?.min(size)
    };
    (from < to).then_some(from..to)
}

fn value<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

/// What the request is, if it is not about a whole object. Uploads of a part are ordinary uploads, and the
/// end of an upload without its completion is an ordinary delete.
pub fn kind(
    method: &str,
    target: &str,
    range: Option<Range<usize>>,
    list_keys: u64,
) -> Option<Other> {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match method {
        "GET" => {
            if value(query, "list-type").is_some() {
                let number = |name| value(query, name).and_then(|text| text.parse().ok());
                return Some(Other::Page {
                    prefix: value(query, "prefix").unwrap_or_default().to_owned(),
                    from: number("continuation-token").unwrap_or(0),
                    most: number("max-keys").unwrap_or(1000),
                    all: list_keys,
                });
            }
            range.map(Other::Part)
        }
        "HEAD" => path.trim_matches('/').contains('/').then_some(Other::Head),
        "POST" if value(query, "uploads").is_some() => Some(Other::Begin),
        "POST" if value(query, "uploadId").is_some() => Some(Other::Complete),
        "POST" if value(query, "delete").is_some() => Some(Other::DeleteMany),
        _ => None,
    }
}

impl Other {
    /// Writes the head of the answer and its text, and returns which bytes of the object follow.
    pub fn answer(
        &self,
        body: &[u8],
        size: usize,
        connection: &str,
        answer: &mut String,
    ) -> Range<usize> {
        answer.clear();
        // Writing to a string cannot fail.
        let _ = match self {
            Self::Part(span) => {
                let _ = write!(
                    answer,
                    "HTTP/1.1 206 Partial Content\r\nETag: \"{TAG}\"\r\nContent-Range: bytes {}-{}/{size}\r\nContent-Length: {}\r\n{connection}\r\n",
                    span.start,
                    span.end - 1,
                    span.len(),
                );
                return span.clone();
            }
            Self::Head => write!(
                answer,
                "HTTP/1.1 200 OK\r\nETag: \"{TAG}\"\r\nContent-Length: {size}\r\n{connection}\r\n"
            ),
            Self::Begin => {
                answer.push_str("<InitiateMultipartUploadResult><UploadId>1</UploadId></InitiateMultipartUploadResult>");
                Ok(())
            }
            Self::Complete => write!(
                answer,
                "<CompleteMultipartUploadResult><ETag>\"{TAG}-1\"</ETag></CompleteMultipartUploadResult>"
            ),
            Self::DeleteMany => {
                deleted(&String::from_utf8_lossy(body), answer);
                Ok(())
            }
            Self::Page {
                prefix,
                from,
                most,
                all,
            } => page(prefix, *from, *most, *all, answer),
        };
        if !matches!(self, Self::Head) {
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n{connection}\r\n",
                answer.len()
            );
            answer.insert_str(0, &head);
        }
        0..0
    }
}

/// Every object of the request is deleted. Its key stays as the request has written it.
fn deleted(request: &str, answer: &mut String) {
    answer.push_str("<DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
    if !request.contains("<Quiet>true</Quiet>") {
        for object in request.split("<Object>").skip(1) {
            answer.push_str("<Deleted>");
            answer.push_str(object.split("</Object>").next().unwrap_or_default());
            answer.push_str("</Deleted>");
        }
    }
    answer.push_str("</DeleteResult>");
}

fn page(prefix: &str, from: u64, most: u64, all: u64, answer: &mut String) -> std::fmt::Result {
    let to = from.saturating_add(most).min(all).max(from);
    write!(
        answer,
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bucket</Name><Prefix>{prefix}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{most}</MaxKeys><IsTruncated>{}</IsTruncated>",
        to - from,
        to < all,
    )?;
    if to < all {
        write!(
            answer,
            "<NextContinuationToken>{to}</NextContinuationToken>"
        )?;
    }
    for n in from..to {
        write!(
            answer,
            "<Contents><Key>{prefix}{n:016}</Key><LastModified>2027-01-02T00:00:00.000Z</LastModified><ETag>\"{TAG}\"</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            size = 4096,
        )?;
    }
    answer.push_str("</ListBucketResult>");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(other: &Other, body: &str) -> (String, Range<usize>) {
        let mut answer = "left from before".to_owned();
        let span = other.answer(body.as_bytes(), 100, "", &mut answer);
        (answer, span)
    }

    /// The announced length is that of the text.
    fn checked(other: &Other, body: &str) -> String {
        let (answer, span) = text(other, body);
        let (head, text) = answer.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n") && span.is_empty());
        assert!(head.contains(&format!("Content-Length: {}", text.len())));
        text.to_owned()
    }

    #[test]
    fn ranges() {
        assert_eq!(range(b"bytes=0-9", 100), Some(0..10));
        assert_eq!(range(b"bytes=90-", 100), Some(90..100));
        assert_eq!(range(b"bytes=90-200", 100), Some(90..100));
        for wrong in ["bytes=100-", "bytes=5-4", "bytes=-5", "0-9", "bytes=x-9"] {
            assert_eq!(range(wrong.as_bytes(), 100), None, "{wrong}");
        }
        let (answer, span) = text(&Other::Part(10..30), "");
        assert!(answer.starts_with("HTTP/1.1 206 ") && answer.ends_with("\r\n\r\n"));
        assert!(answer.contains("Content-Range: bytes 10-29/100\r\nContent-Length: 20\r\n"));
        assert_eq!(span, 10..30);
    }

    #[test]
    fn kinds() {
        let of = |method, target| kind(method, target, None, 7);
        for (method, target) in [
            ("GET", "/b/k"),
            ("PUT", "/b/k"),
            ("PUT", "/b/k?partNumber=1&uploadId=1"),
            ("DELETE", "/b/k?uploadId=1"),
            ("DELETE", "/b/k"),
            ("HEAD", "/b"),
            ("HEAD", "/b/"),
        ] {
            assert_eq!(of(method, target), None, "{method} {target}");
        }
        assert_eq!(kind("PUT", "/b/k", Some(0..5), 7), None);
        assert_eq!(kind("GET", "/b/k", Some(0..5), 7), Some(Other::Part(0..5)));
        assert_eq!(of("HEAD", "/b/k"), Some(Other::Head));
        assert_eq!(of("POST", "/b/k?uploads"), Some(Other::Begin));
        assert_eq!(of("POST", "/b/k?uploads="), Some(Other::Begin));
        assert_eq!(of("POST", "/b/k?uploadId=1"), Some(Other::Complete));
        assert_eq!(of("POST", "/b?delete"), Some(Other::DeleteMany));
        let page = |prefix: &str, from, most| {
            let prefix = prefix.to_owned();
            Some(Other::Page {
                prefix,
                from,
                most,
                all: 7,
            })
        };
        assert_eq!(of("GET", "/b?list-type=2"), page("", 0, 1000));
        assert_eq!(
            of(
                "GET",
                "/b?continuation-token=5&list-type=2&max-keys=2&prefix=a%2F"
            ),
            page("a%2F", 5, 2)
        );
    }

    #[test]
    fn deletes_answer_for_each_object() {
        let keys = "<Object><Key>a&amp;b</Key></Object><Object><Key>c</Key><VersionId>1</VersionId></Object>";
        let request = format!("<Delete><Quiet>false</Quiet>{keys}</Delete>");
        let answer = checked(&Other::DeleteMany, &request);
        assert!(answer.ends_with("<Deleted><Key>a&amp;b</Key></Deleted><Deleted><Key>c</Key><VersionId>1</VersionId></Deleted></DeleteResult>"));
        let answer = checked(&Other::DeleteMany, &request.replace("false", "true"));
        assert!(!answer.contains("<Deleted>"));
    }

    #[test]
    fn a_listing_goes_on_where_the_page_before_ended() {
        let page = |from| {
            let other = Other::Page {
                prefix: "a/".to_owned(),
                from,
                most: 3,
                all: 7,
            };
            checked(&other, "")
        };
        for (from, keys, next) in [(0, 3, Some(3)), (3, 3, Some(6)), (6, 1, None), (7, 0, None)] {
            let answer = page(from);
            assert_eq!(answer.matches("<Contents>").count(), keys);
            assert!(answer.contains(&format!("<KeyCount>{keys}</KeyCount>")));
            assert!(answer.contains(&format!("<IsTruncated>{}</IsTruncated>", next.is_some())));
            let token = next.map(|n| format!("<NextContinuationToken>{n}</NextContinuationToken>"));
            assert_eq!(answer.contains("<NextContinuationToken>"), next.is_some());
            assert!(token.is_none_or(|token| answer.contains(&token)));
            assert!(keys == 0 || answer.contains(&format!("<Key>a/{from:016}</Key>")));
        }
    }

    #[test]
    fn uploads_in_parts() {
        assert!(checked(&Other::Begin, "").contains("<UploadId>1</UploadId>"));
        assert!(checked(&Other::Complete, "").contains("<ETag>"));
        let (answer, _) = text(&Other::Head, "");
        assert!(answer.contains("Content-Length: 100\r\n"));
    }
}
