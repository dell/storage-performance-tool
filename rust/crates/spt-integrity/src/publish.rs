//! Crash-durable files. A name appears only after the content is on disk, and
//! the directory entry is on disk before the caller continues.
use crate::{Context, Error};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
};
use tempfile::NamedTempFile;

/// Open a file whose content still has to be checked. A named pipe in its
/// place fails that check instead of waiting for a writer.
pub fn open(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    {
        use rustix::fs::{Mode, OFlags};
        let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
        Ok(rustix::fs::open(path, flags, Mode::empty())?.into())
    }
    #[cfg(not(unix))]
    File::open(path)
}

/// Read at an offset, whatever other users of the same file do.
#[cfg(unix)]
pub fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, offset)
}

/// Read at an offset. Only the position of the file changes.
#[cfg(windows)]
pub fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, offset)
}

/// A private file (mode 0600) beside its later destination. Dropping it
/// without publishing removes it.
pub struct Staged(NamedTempFile);

/// Say that the content of such a file could not be written.
pub fn write_failed(error: io::Error) -> Error {
    Error::Io("write a result file", error)
}

/// An unnamed private file in `dir`, gone when it is closed.
pub fn unnamed(dir: &Path) -> Result<File, Error> {
    tempfile::tempfile_in(dir).context("create a temporary file")
}

impl Staged {
    /// `dir` is the directory of the destination.
    pub fn new(dir: &Path) -> Result<Self, Error> {
        tempfile::Builder::new()
            .prefix(".spt-staged-")
            .tempfile_in(dir)
            .context("create a staged file")
            .map(Self)
    }

    pub fn file(&mut self) -> &mut File {
        self.0.as_file_mut()
    }

    fn sync(&mut self) -> Result<(), Error> {
        self.file().flush().context("write a staged file")?;
        self.file().sync_all().context("sync a staged file")
    }

    /// Publish at a free name. An existing file is an error.
    pub fn create(mut self, path: &Path) -> Result<(), Error> {
        self.sync()?;
        self.0
            .persist_noclobber(path)
            .map_err(|e| e.error)
            .context("publish a new file")?;
        sync_directory(path)
    }

    /// Take the place of an existing file.
    pub fn replace(mut self, path: &Path) -> Result<(), Error> {
        self.sync()?;
        self.0
            .persist(path)
            .map_err(|e| e.error)
            .context("publish a file")?;
        sync_directory(path)
    }

    /// Like `create`, but accept an existing file with the same bytes. This
    /// lets an interrupted run be finished later.
    pub fn create_or_match(mut self, path: &Path) -> Result<(), Error> {
        self.sync()?;
        match self.0.persist_noclobber(path) {
            Ok(_) => sync_directory(path),
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                if !same_bytes(e.file.path(), path).context("compare an existing file")? {
                    return Err(Error::invalid(format!(
                        "{} already exists with other content",
                        name(path)
                    )));
                }
                sync(path)
            }
            Err(e) => Err(Error::Io("publish a new file", e.error)),
        }
    }
}

pub(crate) fn name(path: &Path) -> String {
    path.file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned()
}

/// Make an existing file and its directory entry durable.
pub fn sync(path: &Path) -> Result<(), Error> {
    open(path)
        .and_then(|f| f.sync_all())
        .context("sync an existing file")?;
    sync_directory(path)
}

fn sync_directory(path: &Path) -> Result<(), Error> {
    let dir = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Windows cannot open a directory for this. NTFS journals the rename.
    if cfg!(unix) {
        File::open(dir)
            .and_then(|f| f.sync_all())
            .context("sync the directory of a published file")?;
    }
    Ok(())
}

fn same_bytes(a: &Path, b: &Path) -> io::Result<bool> {
    let (mut a, mut b) = (open(a)?, open(b)?);
    if a.metadata()?.len() != b.metadata()?.len() {
        return Ok(false);
    }
    let mut left = vec![0; 64 << 10];
    let mut right = vec![0; 64 << 10];
    loop {
        let n = a.read(&mut left)?;
        if n == 0 {
            return Ok(b.read(&mut right)? == 0);
        }
        match b.read_exact(&mut right[..n]) {
            Ok(()) if left[..n] == right[..n] => (),
            Ok(()) => return Ok(false),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(e) => return Err(e),
        }
    }
}
