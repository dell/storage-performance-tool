//! Result files that appear only once they are complete, some of them sorted.
use aws_lc_rs::digest::{Context, SHA256};
use spt_integrity::{
    Error,
    publish::{Staged, read_at, unnamed, write_failed},
};
use std::{
    fs::File,
    io::{self, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

pub(super) type Digest = [u8; 32];

/// A file under construction that knows the digest of its content.
pub(super) struct Output {
    path: PathBuf,
    out: BufWriter<Hashed>,
}

struct Hashed {
    staged: Staged,
    digest: Context,
}

impl Write for Hashed {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let n = self.staged.file().write(bytes)?;
        self.digest.update(&bytes[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.staged.file().flush()
    }
}

impl Output {
    pub fn new(path: PathBuf) -> Result<Self, Error> {
        let hashed = Hashed {
            staged: Staged::new(path.parent().unwrap_or(Path::new(".")))?,
            digest: Context::new(&SHA256),
        };
        Ok(Self {
            path,
            out: BufWriter::with_capacity(64 << 10, hashed),
        })
    }

    /// Give the file its name, which has to be free, and return its digest.
    pub fn finish(self) -> Result<String, Error> {
        let hashed = self.out.into_inner();
        let hashed = hashed.map_err(|e| write_failed(e.into_error()))?;
        hashed.staged.create(&self.path)?;
        Ok(hex::encode(hashed.digest.finish()))
    }
}

/// The digest of a file, as [Output::finish] has it.
pub(super) fn digest(path: &Path) -> io::Result<String> {
    // Opening something else can take for ever.
    if !path.symlink_metadata()?.is_file() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let (mut file, mut digest) = (File::open(path)?, Context::new(&SHA256));
    let mut part = vec![0; 64 << 10];
    loop {
        match file.read(&mut part)? {
            0 => return Ok(hex::encode(digest.finish())),
            n => digest.update(&part[..n]),
        }
    }
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.out.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// How much of a file is sorted in memory. More goes to a file without a name.
const MEMORY: usize = 64 << 20;

/// Lines that come in any order and leave in the order of their digests.
pub(super) struct Sorted {
    dir: PathBuf,
    memory: usize,
    used: usize,
    /// By the first byte of the digest. Each line follows its digest and its
    /// length.
    parts: Vec<Part>,
    file: Option<(File, u64)>,
}

#[derive(Default)]
struct Part {
    lines: Vec<u8>,
    /// Where earlier ones are in the file.
    written: Vec<(u64, usize)>,
}

impl Sorted {
    pub fn new(dir: &Path) -> Self {
        Self {
            dir: dir.into(),
            memory: MEMORY,
            used: 0,
            parts: (0..256).map(|_| Part::default()).collect(),
            file: None,
        }
    }

    pub fn add(&mut self, digest: &Digest, line: &[u8]) -> Result<(), Error> {
        let lines = &mut self.parts[usize::from(digest[0])].lines;
        lines.extend(digest);
        lines.extend((line.len() as u32).to_le_bytes());
        lines.extend(line);
        self.used += digest.len() + 4 + line.len();
        if self.used > self.memory {
            self.spill()?;
        }
        Ok(())
    }

    fn spill(&mut self) -> Result<(), Error> {
        let (file, end) = match &mut self.file {
            Some(file) => file,
            None => self.file.insert((unnamed(&self.dir)?, 0)),
        };
        for part in self.parts.iter_mut().filter(|part| !part.lines.is_empty()) {
            file.write_all(&part.lines).map_err(write_failed)?;
            part.written.push((*end, part.lines.len()));
            *end += part.lines.len() as u64;
            part.lines.clear();
        }
        self.used = 0;
        Ok(())
    }

    pub fn write(mut self, out: &mut impl Write) -> Result<(), Error> {
        let mut order = Vec::new();
        for part in &mut self.parts {
            let mut lines = std::mem::take(&mut part.lines);
            if let Some((file, _)) = &self.file {
                for &(offset, length) in &part.written {
                    let start = lines.len();
                    lines.resize(start + length, 0);
                    read(file, &mut lines[start..], offset).map_err(write_failed)?;
                }
            }
            order.clear();
            let mut at = 0;
            while let Some((head, _)) = lines.get(at..).and_then(|rest| rest.split_at_checked(36)) {
                let length = u32::from_le_bytes(head[32..].try_into().expect("four bytes"));
                let next = at + head.len() + length as usize;
                order.push((at, next));
                at = next;
            }
            order.sort_unstable_by_key(|(at, _)| <Digest>::try_from(&lines[*at..at + 32]).ok());
            for (start, end) in &order {
                out.write_all(&lines[start + 36..*end])
                    .map_err(write_failed)?;
            }
        }
        Ok(())
    }
}

fn read(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match read_at(file, buf, offset)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_sorted_in_memory_and_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        for (n, memory) in [(0u64, 10), (1, 1 << 20), (3000, 1 << 20), (3000, 500)] {
            let mut sorted = Sorted::new(dir.path());
            sorted.memory = memory;
            let mut expected = Vec::new();
            for i in 0..n {
                let mut digest = [0; 32];
                let hash = i.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes();
                digest[..8].copy_from_slice(&hash);
                let line = format!("{}\n", "x".repeat(i as usize % 50) + &i.to_string());
                sorted.add(&digest, line.as_bytes()).unwrap();
                expected.push((digest, line));
            }
            assert_eq!(sorted.file.is_some(), n > 1 && memory < 1000);
            expected.sort();
            let mut out = Vec::new();
            sorted.write(&mut out).unwrap();
            let expected: String = expected.into_iter().map(|(_, line)| line).collect();
            assert!(out == expected.as_bytes(), "{n} {memory}");
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn a_file_has_its_name_only_at_the_end() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rows.csv");
        let mut out = Output::new(path.clone()).unwrap();
        out.write_all(b"abc").unwrap();
        assert!(!path.exists());
        assert_eq!(
            out.finish().unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"abc");
        assert!(Output::new(path).unwrap().finish().is_err());
    }
}
