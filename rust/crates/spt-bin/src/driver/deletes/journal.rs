//! How each request of a delete step ended. Lanes write this to a private
//! file, in the order in which their requests end. The evidence of the step is
//! made of it later, perhaps on another host.
use super::batches::Batches;
use std::{
    borrow::Cow,
    fs::File,
    io::{self, BufRead, BufReader, BufWriter, Read, Write},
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
    fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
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

pub(crate) struct Journal(Mutex<BufWriter<File>>);

impl Journal {
    pub fn new(file: File) -> Self {
        Self(Mutex::new(BufWriter::with_capacity(64 << 10, file)))
    }

    pub fn write(&self, entry: &Entry<'_>, scratch: &mut Vec<u8>) -> io::Result<()> {
        entry.encode(scratch);
        self.0.lock().unwrap().write_all(scratch)
    }

    pub fn finish(self) -> io::Result<File> {
        let out = self.0.into_inner().unwrap();
        out.into_inner().map_err(|e| e.into_error())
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
            if !places.clone().is_sorted_by(|a, b| a < b)
                || places.last().is_some_and(|last| last >= rows.end - rows.start)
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
