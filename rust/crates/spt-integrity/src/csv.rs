//! The canonical CSV dialect is RFC 4180 with LF line ends and the quoting
//! rules of Commons CSV, which quotes more fields than the RFC requires.
use crate::{Context, Error};
use std::io::{BufRead, BufReader, Read};

/// Longest accepted record, including quoted line breaks.
pub(crate) const MAX_RECORD: usize = 1 << 20;

/// Append one canonical record, including its line end.
pub fn write_record<'a>(out: &mut Vec<u8>, fields: impl IntoIterator<Item = &'a str>) {
    for (i, field) in fields.into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        if !needs_quotes(field.as_bytes()) {
            out.extend_from_slice(field.as_bytes());
            continue;
        }
        out.push(b'"');
        for part in field.as_bytes().split_inclusive(|b| *b == b'"') {
            out.extend_from_slice(part);
            if part.ends_with(b"\"") {
                out.push(b'"');
            }
        }
        out.push(b'"');
    }
    out.push(b'\n');
}

/// Length of the first record in canonical bytes, including its line end.
/// `None` means that the record continues after `bytes`.
pub fn record_length(bytes: &[u8]) -> Option<usize> {
    let mut quoted = false;
    let end = bytes.iter().position(|b| {
        quoted ^= *b == b'"';
        *b == b'\n' && !quoted
    })?;
    Some(end + 1)
}

fn needs_quotes(field: &[u8]) -> bool {
    // Commons CSV also quotes a first byte up to '#' and a last byte up to
    // a space, because its own parser would misread them.
    match field {
        [] => false,
        [first, ..] if *first <= b'#' => true,
        [.., last] if *last <= b' ' => true,
        _ => field.iter().any(|b| b",\"\r\n".contains(b)),
    }
}

/// The decoded fields of one record. Reused for every record of a reader.
#[derive(Default)]
pub struct Fields {
    text: String,
    ends: Vec<usize>,
}

impl Fields {
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> {
        let mut start = 0;
        self.ends.iter().map(move |end| {
            let field = &self.text[start..*end];
            start = *end;
            field
        })
    }

    pub(crate) fn equal(&self, other: &[&str]) -> bool {
        self.iter().eq(other.iter().copied())
    }

    pub(crate) fn parse(&mut self, record: &[u8]) -> Result<(), &'static str> {
        let record = std::str::from_utf8(record).map_err(|_| "is not valid UTF-8")?;
        self.text.clear();
        self.ends.clear();
        let mut rest = record;
        loop {
            if let Some(quoted) = rest.strip_prefix('"') {
                rest = quoted;
                loop {
                    let end = rest.find('"').ok_or("has an unterminated quoted field")?;
                    self.text.push_str(&rest[..end]);
                    rest = &rest[end + 1..];
                    let Some(more) = rest.strip_prefix('"') else {
                        break;
                    };
                    self.text.push('"');
                    rest = more;
                }
                if !rest.is_empty() && !rest.starts_with(',') {
                    return Err("has text after a closing quote");
                }
            } else {
                let end = rest.find(',').unwrap_or(rest.len());
                if rest[..end].contains('"') {
                    return Err("has a quote in an unquoted field");
                }
                self.text.push_str(&rest[..end]);
                rest = &rest[end..];
            }
            self.ends.push(self.text.len());
            match rest.strip_prefix(',') {
                Some(next) => rest = next,
                None => return Ok(()),
            }
        }
    }
}

/// Reads one record at a time, so memory use does not depend on the file.
pub struct Reader<R> {
    input: BufReader<R>,
    raw: Vec<u8>,
    fields: Fields,
    rows: u64,
    lenient: bool,
}

impl<R: Read> Reader<R> {
    /// Every record must end with a line feed.
    pub fn new(input: R) -> Self {
        Self {
            input: BufReader::with_capacity(64 << 10, input),
            raw: Vec::new(),
            fields: Fields::default(),
            rows: 0,
            lenient: false,
        }
    }

    /// Also accept CRLF line ends and a missing final one.
    pub fn lenient(input: R) -> Self {
        Self {
            lenient: true,
            ..Self::new(input)
        }
    }

    /// Number of the last record read, starting with one for the header.
    pub fn row(&self) -> u64 {
        self.rows
    }

    /// What was decoded of the last record.
    pub(crate) fn fields(&self) -> &Fields {
        &self.fields
    }

    /// The last record as it appeared in the input.
    pub(crate) fn raw(&self) -> &[u8] {
        &self.raw
    }

    fn fail(&self, reason: &str) -> Error {
        Error::invalid(format!("CSV record {} {reason}", self.rows))
    }

    pub fn read(&mut self) -> Result<Option<&Fields>, Error> {
        self.raw.clear();
        self.rows += 1;
        // A line feed inside quotes belongs to the field.
        let mut quotes = 0;
        loop {
            let start = self.raw.len();
            let room = (MAX_RECORD + 1 - start) as u64;
            (&mut self.input)
                .take(room)
                .read_until(b'\n', &mut self.raw)
                .context("read CSV")?;
            let line = &self.raw[start..];
            if self.raw.len() > MAX_RECORD {
                return Err(self.fail("is longer than 1 MiB"));
            }
            if line.is_empty() && start == 0 {
                return Ok(None);
            }
            quotes += line.iter().filter(|b| **b == b'"').count();
            let ended = line.ends_with(b"\n");
            if ended && quotes % 2 == 1 {
                continue;
            }
            if !ended && !(self.lenient && quotes.is_multiple_of(2)) {
                return Err(self.fail(if quotes % 2 == 1 {
                    "has an unterminated quoted field"
                } else {
                    "is missing its final line feed"
                }));
            }
            break;
        }
        let mut record = self.raw.strip_suffix(b"\n").unwrap_or(&self.raw);
        if self.lenient && record.len() < self.raw.len() {
            record = record.strip_suffix(b"\r").unwrap_or(record);
        }
        if let Err(reason) = self.fields.parse(record) {
            return Err(self.fail(reason));
        }
        Ok(Some(&self.fields))
    }
}
