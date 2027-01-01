//! How each request of a delete step ended. Lanes write this to a private
//! file, in the order in which their requests end. The evidence of the step is
//! made of it later, perhaps on another host.
use super::batches::Batches;
use std::{
    borrow::Cow,
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    ops::Range,
    sync::Mutex,
};

/// An answer of the service is never longer.
const MAX_TEXT: u32 = 16 << 20;

/// An object by its place in the request, and why it was not deleted.
pub(crate) type Refusal = (usize, String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum End<'a> {
    /// The service deleted all objects except these, in order.
    Answered(Cow<'a, [Refusal]>),
    /// The request as a whole failed.
    Failed(Cow<'a, str>),
    /// Nothing in the answer can be trusted.
    Broken(Cow<'a, str>),
    /// The step ended first.
    Unresolved,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Entry<'a> {
    pub request: u64,
    /// In microseconds since 1970.
    pub start: u64,
    /// In microseconds, and zero without a complete answer.
    pub duration: u64,
    pub latency: u64,
    pub end: End<'a>,
}

impl Entry<'_> {
    pub fn encode(&self, out: &mut Vec<u8>) {
        for number in [self.request, self.start, self.duration, self.latency] {
            out.extend(number.to_le_bytes());
        }
        let mut add = |kind: u8, count: usize| {
            out.push(kind);
            out.extend((count as u32).to_le_bytes());
        };
        match &self.end {
            End::Answered(refused) => {
                add(0, refused.len());
                for (place, reason) in refused.iter() {
                    out.extend((*place as u32).to_le_bytes());
                    out.extend((reason.len() as u32).to_le_bytes());
                    out.extend(reason.as_bytes());
                }
            }
            End::Failed(reason) => {
                add(1, reason.len());
                out.extend(reason.as_bytes());
            }
            End::Broken(reason) => {
                add(2, reason.len());
                out.extend(reason.as_bytes());
            }
            End::Unresolved => add(3, 0),
        }
    }
}

/// Where the lanes leave their entries. Each thread collects some of its own
/// before it takes a turn.
pub(crate) struct Journal(Mutex<Option<File>>);

impl Journal {
    pub fn new(file: File) -> Self {
        Self(Mutex::new(Some(file)))
    }

    /// Write complete `entries`, and clear them.
    pub fn append(&self, entries: &mut Vec<u8>) -> io::Result<()> {
        let mut file = self.0.lock().unwrap();
        let file = file.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        file.write_all(entries)?;
        entries.clear();
        Ok(())
    }

    /// The file with all entries. Nobody can add any afterwards.
    pub fn finish(&self) -> Option<File> {
        self.0.lock().unwrap().take()
    }
}

const INVALID: &str = "a delete journal is invalid";

/// Visit each entry with the rows of its request and their run. `file` can be
/// that of another host. Whether a request occurs twice is up to the caller.
pub(crate) fn read(
    file: impl Read,
    batches: &Batches,
    mut visit: impl FnMut(Entry<'static>, Range<u64>, usize) -> Result<(), String>,
) -> Result<(), String> {
    let mut file = BufReader::with_capacity(64 << 10, file);
    let unread = |_| "cannot read a delete journal".to_owned();
    while !file.fill_buf().map_err(unread)?.is_empty() {
        let entry = Entry::decode(&mut file).map_err(|e| match e.kind() {
            io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData => INVALID.into(),
            _ => unread(e),
        })?;
        let (rows, run) = batches.get(entry.request).ok_or(INVALID)?;
        if let End::Answered(refused) = &entry.end {
            let places = refused.iter().map(|(place, _)| *place as u64);
            let last = refused.last().map(|(place, _)| *place as u64);
            if !places.is_sorted_by(|a, b| a < b)
                || last.is_some_and(|last| last >= rows.end - rows.start)
            {
                return Err(INVALID.into());
            }
        }
        visit(entry, rows, run)?;
    }
    Ok(())
}

impl Entry<'static> {
    fn decode(input: &mut impl Read) -> io::Result<Self> {
        let mut number = || {
            let mut bytes = [0; 8];
            input.read_exact(&mut bytes)?;
            Ok(u64::from_le_bytes(bytes)).filter_signed()
        };
        let (request, start) = (number()?, number()?);
        let (duration, latency) = (number()?, number()?);
        let mut kind = [0];
        input.read_exact(&mut kind)?;
        let count = length(input)?;
        let end = match kind[0] {
            0 if count as usize <= spt_driver_s3::delete::MAX_OBJECTS => {
                let refused = (0..count).map(|_| {
                    let place = length(input)? as usize;
                    let size = length(input)?;
                    Ok((place, text(input, size)?))
                });
                End::Answered(refused.collect::<io::Result<Vec<_>>>()?.into())
            }
            1 => End::Failed(text(input, count)?.into()),
            2 => End::Broken(text(input, count)?.into()),
            3 if count == 0 => End::Unresolved,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        Ok(Self {
            request,
            start,
            duration,
            latency,
            end,
        })
    }
}

/// The evidence has signed numbers.
trait Signed: Sized {
    fn filter_signed(self) -> Self;
}

impl Signed for io::Result<u64> {
    fn filter_signed(self) -> Self {
        self.and_then(|n| match i64::try_from(n) {
            Ok(_) => Ok(n),
            Err(_) => Err(io::ErrorKind::InvalidData.into()),
        })
    }
}

fn length(input: &mut impl Read) -> io::Result<u32> {
    let mut bytes = [0; 4];
    input.read_exact(&mut bytes)?;
    Ok(u32::from_le_bytes(bytes))
}

fn text(input: &mut impl Read, size: u32) -> io::Result<String> {
    if size > MAX_TEXT {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut text = String::new();
    // Do not reserve what somebody only claims to send.
    if input.take(u64::from(size)).read_to_string(&mut text)? < size as usize {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::super::batches::Run;
    use super::*;

    fn batches() -> Batches {
        let run = Run {
            bucket: "b".into(),
            rows: 7,
        };
        Batches::new(3, &[run])
    }

    fn entry(request: u64, end: End<'static>) -> Entry<'static> {
        Entry {
            request,
            start: 1 << 50,
            duration: 7,
            latency: 3,
            end,
        }
    }

    fn all(bytes: &[u8]) -> Result<Vec<(Entry<'static>, Range<u64>)>, String> {
        let mut all = Vec::new();
        read(bytes, &batches(), |entry, rows, run| {
            assert_eq!(run, 0);
            all.push((entry, rows));
            Ok(())
        })?;
        Ok(all)
    }

    #[test]
    fn what_was_written_comes_back() {
        let refused = vec![(0, String::new()), (2, "AccessDenied: \u{e4}".to_owned())];
        let entries = [
            (entry(2, End::Answered(Vec::new().into())), 6..7),
            (entry(0, End::Answered(refused.into())), 0..3),
            (entry(1, End::Failed("gone".into())), 3..6),
            (entry(1, End::Broken("odd".into())), 3..6),
            (entry(0, End::Unresolved), 0..3),
        ];
        let mut bytes = Vec::new();
        entries
            .iter()
            .for_each(|(entry, _)| entry.encode(&mut bytes));
        assert_eq!(all(&bytes).unwrap(), entries);
        let journal = Journal::new(tempfile::tempfile().unwrap());
        journal.append(&mut bytes).unwrap();
        assert!(bytes.is_empty() && journal.finish().is_some());
        assert!(journal.append(&mut bytes).is_err() && journal.finish().is_none());
    }

    #[test]
    fn nothing_else_is_an_entry() {
        let refused = |places: &[usize]| {
            let refused = places.iter().map(|place| (*place, "no".to_owned()));
            entry(2, End::Answered(refused.collect::<Vec<_>>().into()))
        };
        let encoded = |entry: &Entry<'_>| {
            let mut bytes = Vec::new();
            entry.encode(&mut bytes);
            bytes
        };
        // The last request has one object.
        let good = encoded(&refused(&[0]));
        assert!(all(&good).is_ok());
        for cut in 1..good.len() {
            assert_eq!(all(&good[..cut]), Err(INVALID.into()), "{cut}");
        }
        for wrong in [
            refused(&[1]),
            refused(&[0, 0]),
            entry(3, End::Unresolved),
            entry(u64::MAX, End::Unresolved),
        ] {
            assert_eq!(all(&encoded(&wrong)), Err(INVALID.into()));
        }
        // The kind, and the length of a text that nobody sends.
        for (at, value) in [(32, 4), (36, 1), (36, 255)] {
            let mut bytes = encoded(&entry(0, End::Failed("gone".into())));
            bytes[at] = value;
            assert_eq!(all(&bytes), Err(INVALID.into()));
        }
    }
}
