//! Lists of objects to delete: a manifest, or the `items.csv` that a write
//! has saved. That has no header, and the row `/bucket/key,offset,size,0/0`
//! for each object.
use crate::{
    Context, Error, Fields, HEADER, Manifest, Record,
    csv::MAX_RECORD,
    manifest::{DOTS, is_dots},
};
use std::io::{BufRead, BufReader, Chain, Cursor, Read};

const TILDE: &str = "has a \"~\" in its key, as a versioned write names a version (key~versionId, and the version ID can hold \"/\"); a saved items file deletes current keys only, so convert such a file by hand to a canonical bucket,key,size,version_id manifest of the stored keys and versions";
const PERCENT: &str = "has a \"%\" in its object name, and a write can store a percent escape decoded, so the row may not name the stored key; convert such a file by hand to a canonical bucket,key,size,version_id manifest of the stored keys";
const PLUS: &str = "has a \"+\" in its object name, and a write sends it raw while DELETE encodes it, so a target that reads a raw \"+\" as a space may store another key; convert such a file by hand to a canonical bucket,key,size,version_id manifest of the stored keys";
const LONG: &str = "exceeds 1048576 bytes without its line end";

type Rest<R> = Chain<Cursor<Vec<u8>>, BufReader<R>>;

/// Reads either kind. Memory use does not depend on the file.
pub struct Items<R: Read> {
    source: Source<R>,
    /// Lines that were read, including a header.
    row: u64,
}

enum Source<R: Read> {
    Manifest(Manifest<Rest<R>>),
    Saved(BufReader<Rest<R>>),
}

impl<R: Read> Items<R> {
    /// The input is read once, so it can be a pipe.
    pub fn open(input: R) -> Result<Self, Error> {
        let mut input = BufReader::with_capacity(64 << 10, input);
        let mut first = Vec::new();
        let line = read_line(&mut input, &mut first)?;
        let mut fields = Fields::default();
        let manifest = line.is_some_and(|line| fields.parse(line).is_ok() && fields.equal(&HEADER));
        let input = Cursor::new(first).chain(input);
        Ok(if manifest {
            Self {
                source: Source::Manifest(Manifest::lenient(input)?),
                row: 1,
            }
        } else {
            Self {
                source: Source::Saved(BufReader::new(input)),
                row: 0,
            }
        })
    }

    pub fn is_saved(&self) -> bool {
        matches!(self.source, Source::Saved(_))
    }

    /// The number of the last record, which is its line in a saved file.
    pub fn row(&self) -> u64 {
        self.row
    }

    pub fn read(&mut self) -> Result<Option<Record>, Error> {
        self.row += 1;
        match &mut self.source {
            Source::Manifest(rows) => {
                let record = rows.read();
                if rows.has_saved_row() {
                    return Err(Error::invalid(format!(
                        "record {} is a row of a saved items file under the header of a manifest. Remove the header line to use such a file as it is, or give each object as <bucket>,<key>,<size>,<version_id or empty>",
                        self.row
                    )));
                }
                record
            }
            Source::Saved(lines) => {
                let mut line = Vec::new();
                let Some(line) = read_line(lines, &mut line)? else {
                    return Ok(None);
                };
                let record = if line.len() > MAX_RECORD {
                    Err(LONG.to_owned())
                } else {
                    parse(line)
                };
                record.map(Some).map_err(|reason| {
                    Error::invalid(format!(
                        "items file is neither a canonical manifest with the exact header {} nor a saved S3 items file (<name>,<hex offset>,<size>,<layer>/<mask>, as write --save-items saves it): line {} {reason}",
                        HEADER.join(","),
                        self.row
                    ))
                })
            }
        }
    }
}

/// The next line without its end, which the last one may lack. A line that is
/// too long is cut, but not below its limit.
fn read_line<'a>(
    input: &mut impl BufRead,
    line: &'a mut Vec<u8>,
) -> Result<Option<&'a [u8]>, Error> {
    let most = MAX_RECORD as u64 + 2;
    let read = input.take(most).read_until(b'\n', line);
    if read.context("read the items file")? == 0 {
        return Ok(None);
    }
    let content = match line.strip_suffix(b"\n") {
        Some(content) => content.strip_suffix(b"\r").unwrap_or(content),
        None => line,
    };
    Ok(Some(content))
}

/// Whether these are the last fields of a saved row: an offset, and in the
/// place of the version a layer and a mask.
pub(crate) fn is_row(offset: &str, layers: &str) -> bool {
    i64::from_str_radix(offset, 16).is_ok()
        && layers.split_once('/').is_some_and(|(layer, mask)| {
            i32::from_str_radix(layer, 16).is_ok() && mask.bytes().all(|b| b.is_ascii_hexdigit())
        })
}

/// The current object that a saved row names, or why it may name another one.
fn parse(line: &[u8]) -> Result<Record, String> {
    let refuse = |reason: &str| Err(reason.to_owned());
    if line.is_empty() {
        return refuse("is blank");
    }
    let Ok(line) = std::str::from_utf8(line) else {
        return refuse("is not valid UTF-8");
    };
    if line.contains('\r') {
        return refuse("holds a CR that does not end the line");
    }
    let mut fields = line.split(',');
    let (Some(name), Some(offset), Some(size), Some(layers)) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(format!("has {} fields, want 4", line.split(',').count()));
    };
    if fields.next().is_some() {
        return refuse(
            "has more than 4 fields: a comma in the object key cannot be told from a field separator",
        );
    }
    if name.contains('"') {
        return refuse("has a quote in the object name");
    }
    let Some(path) = name.strip_prefix('/') else {
        return refuse("has an object name that does not start with \"/\" (not an S3 object path)");
    };
    let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
    if bucket.is_empty() {
        return refuse("has an empty bucket");
    }
    if is_dots(bucket) {
        return refuse(DOTS);
    }
    if key.is_empty() {
        return refuse("has no object key after the bucket");
    }
    if key.starts_with('/') {
        return refuse("has an object key that starts with \"/\"");
    }
    if key.contains('~') {
        return refuse(TILDE);
    }
    if name.contains('%') {
        return refuse(PERCENT);
    }
    if name.contains('+') {
        return refuse(PLUS);
    }
    if i64::from_str_radix(offset, 16).is_err() {
        return refuse("has an offset that is not a hexadecimal 64-bit integer");
    }
    let Some(size) = size.parse::<i64>().ok().and_then(|n| u64::try_from(n).ok()) else {
        return refuse("has a size that is not a nonnegative decimal integer");
    };
    if !is_row(offset, layers) {
        return refuse("has a layer/mask that is not <hex layer>/<hex mask>");
    }
    Ok(Record {
        bucket: bucket.into(),
        key: key.into(),
        size,
        version: String::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(text: impl AsRef<[u8]>) -> Result<(bool, Vec<Record>), String> {
        let mut items = Items::open(text.as_ref()).map_err(|e| e.to_string())?;
        let mut rows = Vec::new();
        while let Some(row) = items.read().map_err(|e| e.to_string())? {
            rows.push(row);
        }
        Ok((items.is_saved(), rows))
    }

    fn row(bucket: &str, key: &str, size: u64) -> Record {
        Record {
            bucket: bucket.into(),
            key: key.into(),
            size,
            version: String::new(),
        }
    }

    #[test]
    fn both_kinds_are_told_by_their_first_line() {
        let expected = vec![row("b", "k/1", 5), row("c", "d//e f", 0)];
        for text in [
            "/b/k/1,cb00c2fdd62852c,5,0/0\n/c/d//e f,-1,0,a/FF\n",
            "/b/k/1,0,5,0/0\r\n/c/d//e f,0,0,0/",
        ] {
            assert_eq!(all(text), Ok((true, expected.clone())), "{text}");
        }
        for text in [
            "bucket,key,size,version_id\nb,k/1,5,\nc,d//e f,0,\n",
            "\"bucket\",key,size,\"version_id\"\r\nb,\"k/1\",5,\r\nc,d//e f,0,",
        ] {
            assert_eq!(all(text), Ok((false, expected.clone())), "{text}");
        }
        assert_eq!(all("bucket,key,size,version_id"), Ok((false, vec![])));
        assert_eq!(all(""), Ok((true, vec![])));
    }

    #[test]
    fn one_line_that_may_name_another_object_refuses_the_file() {
        for (line, reason) in [
            ("", "is blank"),
            ("/b/k,0,1", "has 3 fields"),
            ("/b/k,x,0,1,0/0", "has more than 4 fields"),
            ("/b/\"k,0,1,0/0", "has a quote in the object name"),
            ("b/k,0,1,0/0", "does not start with \"/\""),
            ("//k,0,1,0/0", "has an empty bucket"),
            ("/../b/k,0,1,0/0", "has only dots for its bucket"),
            ("/b,0,1,0/0", "has no object key"),
            ("/b/,0,1,0/0", "has no object key"),
            ("/b//k,0,1,0/0", "starts with \"/\""),
            ("/b/k~v,0,1,0/0", "has a \"~\" in its key"),
            ("/b/k%41,0,1,0/0", "has a \"%\" in its object name"),
            ("/b+/k,0,1,0/0", "has a \"+\" in its object name"),
            ("/b/k,zz,1,0/0", "has an offset"),
            ("/b/k,11111111111111111,1,0/0", "has an offset"),
            ("/b/k,0,-1,0/0", "has a size"),
            ("/b/k,0,1KB,0/0", "has a size"),
            ("/b/k,0,1,0", "has a layer/mask"),
            ("/b/k,0,1,111111111/0", "has a layer/mask"),
            ("/b/k,0,1,0/g", "has a layer/mask"),
            ("/b/k\rx,0,1,0/0", "holds a CR"),
        ] {
            let error = all(format!("/b/a,0,1,0/0\n{line}\n/b/z,0,1,0/0\n")).unwrap_err();
            assert!(
                error.contains(&format!(": line 2 {reason}")) || error.contains(reason),
                "{line}: {error}"
            );
            assert!(error.contains("line 2"), "{error}");
            assert!(!error.contains("/b"), "{error}");
        }
        assert!(
            all(b"/b/\xff,0,1,0/0")
                .unwrap_err()
                .contains("line 1 is not valid UTF-8")
        );
        // A manifest without its header is not a saved file.
        assert!(
            all("b,k,1,\n")
                .unwrap_err()
                .contains("line 1 has an object name")
        );
    }

    #[test]
    fn the_longest_line_is_that_of_a_manifest() {
        let line = |n: usize| format!("/b/{},0,1,0/0", "k".repeat(n - 11));
        for end in ["", "\n", "\r\n"] {
            let (_, rows) = all(line(MAX_RECORD) + end).unwrap();
            assert_eq!(rows[0].key.len(), MAX_RECORD - 11);
            let error = all(line(MAX_RECORD + 1) + end).unwrap_err();
            assert!(error.contains("line 1 exceeds"), "{error}");
        }
    }

    #[test]
    fn a_header_does_not_convert_a_saved_file() {
        for line in ["/b/k,cb00c2fdd62852c,5,0/0", "name,-1,5,0/", "/b/k,0,?,0/0"] {
            let text = format!("bucket,key,size,version_id\nb,k,1,v\n{line}\n");
            let error = all(text).unwrap_err();
            assert!(
                error.contains("record 3 is a row of a saved items file"),
                "{error}"
            );
        }
        let (_, rows) = all("bucket,key,size,version_id\nb,0,1,0-0\nb,zz,1,0/0\n").unwrap();
        assert_eq!(rows.len(), 2);
    }
}
