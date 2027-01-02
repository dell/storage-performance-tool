//! Files as the objects of a load. Every call blocks until its file is done,
//! so each operation in flight needs a thread.
use std::{
    fmt,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::{Duration, Instant},
};

/// How much of a file is read at once.
pub const PIECE: usize = 1 << 20;

/// Why an operation on a file has failed.
#[derive(Debug)]
pub struct Error {
    act: &'static str,
    path: String,
    reason: io::Error,
}

impl Error {
    /// Nobody waits for the operation any more.
    pub fn is_interrupted(&self) -> bool {
        self.reason.kind() == io::ErrorKind::Interrupted
    }

    /// What the system has said, unless the file [Self::differs].
    pub fn kind(&self) -> io::ErrorKind {
        self.reason.kind()
    }

    /// The file has something else than it should have.
    pub fn differs(&self) -> bool {
        self.act == "verify"
    }

    /// Whether the same operation can end well later. As in v5, it cannot if
    /// the file is not there, or SPT may not use it, or has no space.
    pub fn may_pass(&self) -> bool {
        use io::ErrorKind::*;
        let lasts = matches!(
            self.reason.kind(),
            Interrupted
                | NotFound
                | PermissionDenied
                | ReadOnlyFilesystem
                | StorageFull
                | QuotaExceeded
                | FileTooLarge
                | IsADirectory
                | NotADirectory
                | InvalidInput
                | InvalidFilename
        );
        // Nor can other content change by itself.
        !lasts && !self.differs()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "cannot {} {}: {}", self.act, self.path, self.reason)
    }
}

impl std::error::Error for Error {}

/// Say what has failed.
fn to<'a>(act: &'static str, path: &'a str) -> impl FnOnce(io::Error) -> Error + 'a {
    move |reason| Error {
        act,
        path: path.to_owned(),
        reason,
    }
}

fn go_on(stop: &AtomicBool) -> io::Result<()> {
    if stop.load(Relaxed) {
        return Err(io::ErrorKind::Interrupted.into());
    }
    Ok(())
}

/// Where the content of a new file comes from.
pub trait Content {
    /// The bytes from `from` on, or the first ones of them. Empty at the end.
    fn piece(&mut self, from: u64) -> io::Result<&[u8]>;
}

/// Write a file, over one that is there. As in v5, a directory that is missing
/// is created. Without `stop`, all of the content is there at the end, as far
/// as the file system can tell without a sync.
pub fn create(path: &str, content: &mut impl Content, stop: &AtomicBool) -> Result<u64, Error> {
    let file = go_on(stop).and_then(|()| open(path.as_ref(), true));
    let mut file = file.map_err(to("open", path))?;
    let mut done = 0;
    loop {
        let next = go_on(stop).and_then(|()| content.piece(done));
        let piece = next.map_err(to("write", path))?;
        if piece.is_empty() {
            break;
        }
        file.write_all(piece).map_err(to("write", path))?;
        done += piece.len() as u64;
    }
    // A network file system can have waited until now to say that it is full.
    close(file).map_err(to("close", path))?;
    Ok(done)
}

/// Write a file with the first `size` bytes of the one at `source`, which has
/// to have them.
pub fn copy(source: &str, path: &str, size: u64, stop: &AtomicBool) -> Result<u64, Error> {
    let from = go_on(stop).and_then(|()| File::open(source));
    let mut from = from.map_err(to("open", source))?;
    let about = from.metadata().map_err(to("read", source))?;
    // None of them goes away by itself.
    let other = |reason: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, reason));
    let proper = match () {
        _ if !about.is_file() => other("it is not a regular file"),
        _ if about.len() < size => other("it has fewer bytes than its list says"),
        _ => Ok(()),
    };
    proper.map_err(to("copy", source))?;
    let file = go_on(stop).and_then(|()| open(path.as_ref(), false));
    let mut file = file.map_err(to("open", path))?;
    // Only now is it sure where the path leads, as it can have had directories
    // that were missing.
    match is_same(&from, &file) {
        Ok(true) => other("the copy would replace it, as it has the same place"),
        same => same.map(|_| ()),
    }
    .map_err(to("copy", source))?;
    let empty = || {
        let there = file.metadata()?;
        // To open the file can have taken until after the stop.
        go_on(stop)?;
        match there.is_file() && there.len() > 0 {
            true => file.set_len(0),
            false => Ok(()),
        }
    };
    empty().map_err(to("write", path))?;
    let mut done = 0;
    while done < size {
        // The system moves the bytes on its own if it can.
        let part = (size - done).min(16 * PIECE as u64);
        let moved = go_on(stop).and_then(|()| io::copy(&mut (&mut from).take(part), &mut file));
        let moved = moved.and_then(|n| match n {
            0 => other("its source has become shorter").map(|()| 0),
            n => Ok(n),
        });
        done += moved.map_err(to("write", path))?;
    }
    close(file).map_err(to("close", path))?;
    Ok(done)
}

/// Whether both are one file, whatever their paths are.
fn is_same(a: &File, b: &File) -> io::Result<bool> {
    Ok(identity(a)? == identity(b)?)
}

#[cfg(unix)]
fn identity(file: &File) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    let about = file.metadata()?;
    Ok((about.dev(), about.ino()))
}

#[cfg(windows)]
fn identity(file: &File) -> io::Result<(u32, u32, u32)> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, GetFileInformationByHandle,
    };
    // SAFETY: the structure only has numbers.
    let mut about: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
    // SAFETY: the handle is that of an open file, and the structure is ours.
    match unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut about) } {
        0 => Err(io::Error::last_os_error()),
        _ => Ok((
            about.dwVolumeSerialNumber,
            about.nFileIndexHigh,
            about.nFileIndexLow,
        )),
    }
}

/// Open a file to write it, `empty` or with what is there.
fn open(path: &Path, empty: bool) -> io::Result<File> {
    let open = || {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(empty)
            .open(path)
    };
    match open() {
        Err(reason) if reason.kind() == io::ErrorKind::NotFound => {
            let Some(parent) = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
            else {
                return Err(reason);
            };
            std::fs::create_dir_all(parent)?;
            open()
        }
        opened => opened,
    }
}

/// Replace parts of a file that is there. Each has its first byte and its size.
/// `fill` appends bytes of the file to a buffer, for the first byte of their
/// part, that of their own and their number. What is after the end of the file
/// makes it longer. A `whole` file has nothing after its parts.
pub fn update(
    path: &str,
    parts: impl Iterator<Item = (u64, u64)>,
    whole: bool,
    buffer: &mut Vec<u8>,
    mut fill: impl FnMut(u64, u64, u64, &mut Vec<u8>) -> io::Result<()>,
    stop: &AtomicBool,
) -> Result<u64, Error> {
    let file = go_on(stop).and_then(|()| OpenOptions::new().write(true).open(path));
    let mut file = file.map_err(to("open", path))?;
    let (mut done, mut end) = (0, 0);
    for (first, size) in parts {
        end = end.max(first + size);
        file.seek(SeekFrom::Start(first))
            .map_err(to("write", path))?;
        for from in (0..size).step_by(PIECE) {
            let size = (size - from).min(PIECE as u64);
            buffer.clear();
            let filled = go_on(stop).and_then(|()| fill(first, first + from, size, buffer));
            let written = filled.and_then(|()| file.write_all(buffer));
            written.map_err(to("write", path))?;
            done += size;
        }
    }
    if whole {
        let about = file.metadata();
        let cut = about.and_then(|about| match about.len() > end {
            true => file.set_len(end),
            false => Ok(()),
        });
        cut.map_err(to("write", path))?;
    }
    close(file).map_err(to("close", path))?;
    Ok(done)
}

#[cfg(unix)]
fn close(file: File) -> io::Result<()> {
    use std::os::fd::IntoRawFd;
    // SAFETY: nobody else has the descriptor, which is not used after this.
    match unsafe { libc::close(file.into_raw_fd()) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(not(unix))]
fn close(file: File) -> io::Result<()> {
    drop(file);
    Ok(())
}

/// What was read of a file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Contents {
    pub bytes: u64,
    /// The first of them, after the start of the operation.
    pub first: Option<Duration>,
}

/// Read the first `size` bytes of a file. As in v5, a shorter one is not an
/// error. `began` is the start of the operation.
pub fn read(
    path: &str,
    size: u64,
    buffer: &mut Vec<u8>,
    began: Instant,
    stop: &AtomicBool,
) -> Result<Contents, Error> {
    read_parts(
        path,
        [(0, size)].into_iter(),
        buffer,
        None,
        None,
        began,
        stop,
    )
}

/// Finds the first byte of a file that is not what it should be, in some of its
/// bytes from the first argument on.
pub type Check<'a> = &'a mut dyn FnMut(u64, &[u8]) -> Option<u64>;

/// Likewise for some parts of a file, each with its first byte and its size.
/// With `check`, all of them have to be there, and nothing after this `end`.
pub fn read_parts(
    path: &str,
    parts: impl Iterator<Item = (u64, u64)>,
    buffer: &mut Vec<u8>,
    mut check: Option<Check<'_>>,
    end: Option<u64>,
    began: Instant,
    stop: &AtomicBool,
) -> Result<Contents, Error> {
    let file = go_on(stop).and_then(|()| File::open(path));
    let mut file = file.map_err(to("open", path))?;
    let mut contents = Contents::default();
    let differs = |at| {
        let reason = format!("it has other content than it should from byte {at} on");
        to("verify", path)(io::Error::other(reason))
    };
    let mut place = 0;
    for (first, size) in parts {
        if first != place {
            file.seek(SeekFrom::Start(first))
                .map_err(to("read", path))?;
        }
        let room = size.min(PIECE as u64) as usize;
        if buffer.len() < room {
            buffer.resize(room, 0);
        }
        if size == 0 {
            // This moves nothing, but it fails for what is no file.
            let _ = file.read(&mut []).map_err(to("read", path))?;
        }
        let mut done = 0;
        while done < size {
            go_on(stop).map_err(to("read", path))?;
            let left = (size - done).min(buffer.len() as u64) as usize;
            match file.read(&mut buffer[..left]) {
                Ok(0) if check.is_some() => return Err(differs(first + done)),
                Ok(0) => break,
                Ok(n) => {
                    contents.first.get_or_insert_with(|| began.elapsed());
                    if let Some(check) = &mut check
                        && let Some(at) = check(first + done, &buffer[..n])
                    {
                        return Err(differs(at));
                    }
                    done += n as u64;
                }
                // By a signal, which is not about this file.
                Err(reason) if reason.kind() == io::ErrorKind::Interrupted => {}
                Err(reason) => return Err(to("read", path)(reason)),
            }
        }
        contents.bytes += done;
        place = first + done;
    }
    if let Some(end) = end {
        let about = file.metadata().map_err(to("read", path))?;
        if !about.is_file() {
            let reason = io::Error::other("it is not a regular file");
            return Err(to("verify", path)(reason));
        }
        if about.len() > end {
            return Err(differs(end));
        }
    }
    Ok(contents)
}

pub fn delete(path: &str, stop: &AtomicBool) -> Result<(), Error> {
    let gone = go_on(stop).and_then(|()| std::fs::remove_file(path));
    gone.map_err(to("delete", path))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Pieces(Vec<&'static [u8]>, u64);

    impl Content for Pieces {
        fn piece(&mut self, from: u64) -> io::Result<&[u8]> {
            assert_eq!(from, self.1);
            if self.0.is_empty() {
                return Ok(&[]);
            }
            let piece = self.0.remove(0);
            self.1 += piece.len() as u64;
            Ok(piece)
        }
    }

    fn pieces(all: &[&'static [u8]]) -> Pieces {
        Pieces(all.to_vec(), 0)
    }

    #[test]
    fn files_come_and_go() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a/b/c");
        let path = path.to_str().unwrap();
        let go = AtomicBool::new(false);
        assert_eq!(create(path, &mut pieces(&[b"abc", b"de"]), &go).unwrap(), 5);
        assert_eq!(std::fs::read(path).unwrap(), b"abcde");
        // A shorter one leaves nothing of the one before.
        assert_eq!(create(path, &mut pieces(&[b"xyz"]), &go).unwrap(), 3);
        assert_eq!(std::fs::read(path).unwrap(), b"xyz");
        let began = Instant::now();
        let mut buffer = Vec::new();
        let mut size = |size| read(path, size, &mut buffer, began, &go).unwrap();
        assert_eq!([2, 3, 9].map(|n| size(n).bytes), [2, 3, 3]);
        assert!(size(1).first.is_some());
        assert_eq!(size(0), Contents::default());
        #[cfg(unix)]
        for size in [0, 1] {
            assert!(read("/", size, &mut buffer, began, &go).is_err(), "{size}");
        }
        delete(path, &go).unwrap();
        let text = delete(path, &go).unwrap_err().to_string();
        assert!(
            text.starts_with(&format!("cannot delete {path}: ")),
            "{text}"
        );
        let text = read(path, 1, &mut buffer, began, &go)
            .unwrap_err()
            .to_string();
        assert!(text.starts_with(&format!("cannot open {path}: ")), "{text}");
        assert_eq!(create(path, &mut pieces(&[]), &go).unwrap(), 0);
    }

    #[test]
    fn some_failures_can_pass() {
        let error = |kind: io::ErrorKind, act| Error {
            act,
            path: "a".into(),
            reason: kind.into(),
        };
        for (kind, passes) in [
            (io::ErrorKind::NotFound, false),
            (io::ErrorKind::PermissionDenied, false),
            (io::ErrorKind::StorageFull, false),
            (io::ErrorKind::IsADirectory, false),
            (io::ErrorKind::TimedOut, true),
            (io::ErrorKind::Other, true),
        ] {
            assert_eq!(error(kind, "open").may_pass(), passes, "{kind}");
        }
        assert!(!error(io::ErrorKind::Other, "verify").may_pass());
    }

    #[test]
    fn parts_of_a_file_change() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        let path = path.to_str().unwrap();
        let (go, mut buffer) = (AtomicBool::new(false), Vec::new());
        let size = PIECE as u64 + 10;
        // Each byte says where its part begins.
        let fill = |first: u64, from: u64, size: u64, out: &mut Vec<u8>| {
            assert!(from >= first && size <= PIECE as u64);
            out.resize(size as usize, first as u8);
            Ok(())
        };
        let parts = || [(1, 2), (5, size)].into_iter();
        let missing = update(path, parts(), false, &mut buffer, fill, &go).unwrap_err();
        assert!(missing.to_string().starts_with("cannot open "));
        std::fs::write(path, "abcdefgh").unwrap();
        let done = update(path, parts(), false, &mut buffer, fill, &go).unwrap();
        assert_eq!(done, size + 2);
        let now = std::fs::read(path).unwrap();
        assert_eq!(
            (now.len() as u64, &now[..6]),
            (size + 5, b"a\x01\x01de\x05" as &[u8])
        );

        let began = Instant::now();
        let mut read = |parts: &[(u64, u64)], check: Option<Check<'_>>, end| {
            let parts = parts.iter().copied();
            read_parts(path, parts, &mut buffer, check, end, began, &go)
        };
        let contents = read(&[(5, size), (1, 2), (size, 99)], None, None).unwrap();
        assert_eq!(contents.bytes, size + 2 + 5);
        let mut check = |at: u64, data: &[u8]| {
            let wrong = data.iter().position(|b| *b != 5)?;
            Some(at + wrong as u64)
        };
        let all = [(7, 3), (5, size)];
        assert!(read(&all, Some(&mut check), Some(size + 5)).is_ok());
        for (part, end, at) in [
            ((3, 4), None, 3),
            ((size, 6), None, size + 5),
            ((5, size - 1), Some(size + 4), size + 4),
        ] {
            let text = read(&[(7, 3), part], Some(&mut check), end).unwrap_err();
            let end = format!("than it should from byte {at} on");
            assert!(text.to_string().ends_with(&end), "{text}");
        }
        // Only what replaces all of the file ends it.
        for (whole, left) in [(false, size + 5), (true, 3)] {
            let parts = [(0, 3)].into_iter();
            update(path, parts, whole, &mut buffer, fill, &go).unwrap();
            assert_eq!(std::fs::metadata(path).unwrap().len(), left);
        }
        #[cfg(unix)]
        {
            let none = [].into_iter();
            let error = read_parts("/", none, &mut buffer, None, Some(0), began, &go);
            assert!(error.unwrap_err().to_string().starts_with("cannot verify "));
        }
    }

    #[test]
    fn a_copy_has_what_its_source_has() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name).to_str().unwrap().to_owned();
        let (from, to, go) = (at("a"), at("b/c"), AtomicBool::new(false));
        let data: Vec<u8> = (0..16 * PIECE + 9).map(|i| (i % 251) as u8).collect();
        std::fs::write(&from, &data).unwrap();
        for size in [data.len(), 5, 0] {
            assert_eq!(copy(&from, &to, size as u64, &go).unwrap(), size as u64);
            assert!(std::fs::read(&to).unwrap() == data[..size]);
        }
        let fail = |from: &str, to: &str, size| copy(from, to, size, &go).unwrap_err().to_string();
        let size = data.len() as u64;
        assert!(fail(&from, &to, size + 1).ends_with("it has fewer bytes than its list says"));
        let directory = fail(&at(""), &to, 0);
        // Windows opens none.
        let closed = cfg!(windows) && directory.starts_with("cannot open ");
        assert!(closed || directory.ends_with("it is not a regular file"));
        assert!(fail(&at("none"), &to, 0).starts_with("cannot open "));
        std::fs::hard_link(&from, at("twin")).unwrap();
        let mut paths = vec!["a", "./a", "twin"];
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&from, at("link")).unwrap();
            // The last one only leads there once its directory exists.
            paths.extend(["link", "none/../a"]);
        }
        for path in paths {
            let text = fail(&from, &at(path), 5);
            assert!(text.ends_with("as it has the same place"), "{text}");
        }
        assert!(std::fs::read(&from).unwrap() == data);
        assert_eq!(std::fs::read(&to).unwrap(), b"");
    }

    #[test]
    fn nothing_goes_on_after_a_stop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        let path = path.to_str().unwrap();
        let stop = AtomicBool::new(true);
        let error = create(path, &mut pieces(&[b"a"]), &stop).unwrap_err();
        assert!(error.is_interrupted() && !dir.path().join("a").exists());
        std::fs::write(path, "a").unwrap();
        let error = read(path, 1, &mut Vec::new(), Instant::now(), &stop).unwrap_err();
        assert!(error.is_interrupted());
        assert!(delete(path, &stop).unwrap_err().is_interrupted());
        assert_eq!(std::fs::read(path).unwrap(), b"a");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_full_file_system_fails_the_file() {
        let go = AtomicBool::new(false);
        let error = create("/dev/full", &mut pieces(&[b"a"]), &go).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("cannot write /dev/full: No space left")
        );
    }
}
