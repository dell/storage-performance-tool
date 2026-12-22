//! Only the startup log root is trusted. Open one validated component at a
//! time and use the same opened file for metadata and contents.
use std::{fs::File, io, path::Path};

pub(crate) struct Directory {
    _handle: File,
    #[cfg(windows)]
    path: std::path::PathBuf,
}

#[cfg(unix)]
impl Directory {
    pub fn root(path: &Path) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        Ok(Self {
            _handle: open(path, flags, Mode::empty())?.into(),
        })
    }

    pub fn step(&self, step: &str) -> io::Result<Self> {
        use rustix::fs::{Mode, OFlags, openat};
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        Ok(Self {
            _handle: openat(&self._handle, step, flags, Mode::empty())?.into(),
        })
    }

    pub fn visit(&self, mut visit: impl FnMut(&str)) -> io::Result<()> {
        let dir = rustix::fs::Dir::read_from(&self._handle)?;
        for entry in dir {
            if let Ok(name) = entry?.file_name().to_str() {
                visit(name);
            }
        }
        Ok(())
    }

    pub fn artifact(&self, name: &str) -> Option<File> {
        use rustix::fs::{Mode, OFlags, openat};
        use std::os::unix::fs::MetadataExt;
        let flags =
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY;
        let file = File::from(openat(&self._handle, name, flags, Mode::empty()).ok()?);
        (file.metadata().ok()?.nlink() == 1).then_some(file)
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use std::os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::AsRawHandle,
    };
    use windows_sys::Win32::Storage::FileSystem::{
        BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE,
        GetFileInformationByHandle,
    };

    // Hold directory handles without FILE_SHARE_DELETE to prevent swapping
    // a checked component for a junction before opening its child.
    fn open(path: &Path, flags: u32) -> io::Result<File> {
        let file = File::options()
            .read(true)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(flags | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(file)
    }

    impl Directory {
        pub fn root(path: &Path) -> io::Result<Self> {
            let handle = open(path, FILE_FLAG_BACKUP_SEMANTICS)?;
            if !handle.metadata()?.is_dir() {
                return Err(io::ErrorKind::NotADirectory.into());
            }
            Ok(Self {
                _handle: handle,
                path: path.canonicalize()?,
            })
        }

        pub fn step(&self, step: &str) -> io::Result<Self> {
            Self::root(&self.path.join(step))
        }

        pub fn visit(&self, mut visit: impl FnMut(&str)) -> io::Result<()> {
            for entry in std::fs::read_dir(&self.path)? {
                if let Some(name) = entry?.file_name().to_str() {
                    visit(name);
                }
            }
            Ok(())
        }

        pub fn artifact(&self, name: &str) -> Option<File> {
            let file = open(&self.path.join(name), 0).ok()?;
            let mut info = BY_HANDLE_FILE_INFORMATION::default();
            // SAFETY: the file owns a live handle and info is writable for the duration of this call.
            let ok = unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) };
            (ok != 0 && info.nNumberOfLinks == 1).then_some(file)
        }
    }
}
