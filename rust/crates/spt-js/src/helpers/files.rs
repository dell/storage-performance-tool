//! Resolve each component from the previous directory descriptor. No lookup
//! follows symlinks or uses the process working directory as a script path.
use std::{fs::File, path::Path};

/// An open file that still has its content.
pub(super) struct Target(File);

impl Target {
    pub(super) fn begin(self, append: bool) -> Result<File, String> {
        if !append {
            let emptied = self.0.set_len(0);
            emptied.map_err(|e| format!("cannot empty a file: {e}"))?;
        }
        Ok(self.0)
    }
}

#[cfg(unix)]
pub(super) use native::{create, directory, open, remove, rename, same};

#[cfg(unix)]
mod native {
    use super::*;
    use rustix::{
        fs::{self, AtFlags, FileType, Mode, OFlags},
        io::Errno,
    };
    use std::{ffi::OsStr, os::unix::fs::MetadataExt, path::Component};

    const DENIED: &str = "cannot access helper path under the scenario home";

    fn relative<'a>(home: &Path, path: &'a Path) -> Result<&'a Path, String> {
        let path = path.strip_prefix(home).unwrap_or(path);
        if path
            .components()
            .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
        {
            return Err(DENIED.into());
        }
        Ok(path)
    }

    fn walk(home: &Path, path: &Path, create: bool) -> Result<File, Errno> {
        let flags = OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        // Keep the scenario home lazy. Reject invalid load overlays without
        // leaving an empty output tree. Only trusted helpers reach this code.
        if !home.exists() {
            std::fs::create_dir_all(home).map_err(|_| Errno::ACCESS)?;
        }
        let mut dir = fs::open(home, flags, Mode::empty())?;
        for name in path.iter() {
            if create
                && let Err(err) = fs::mkdirat(&dir, name, Mode::RWXU)
                && err != Errno::EXIST
            {
                return Err(err);
            }
            dir = fs::openat(&dir, name, flags, Mode::empty())?;
        }
        Ok(dir.into())
    }

    /// The directory of a file, and its name there.
    fn place<'a>(home: &Path, path: &'a Path) -> Result<(File, &'a OsStr), String> {
        let path = relative(home, path)?;
        let (parent, name) = path.parent().zip(path.file_name()).ok_or(DENIED)?;
        let dir = walk(home, parent, false);
        Ok((dir.map_err(|e| denied(path, e))?, name))
    }

    fn denied(path: &Path, error: Errno) -> String {
        format!("{DENIED}: {}: {error}", path.display())
    }

    pub(in super::super) fn directory(
        home: &Path,
        path: &Path,
        create: bool,
    ) -> Result<(), String> {
        let made = walk(home, relative(home, path)?, create);
        made.map(drop).map_err(|e| denied(path, e))
    }

    /// Returns whether it was there.
    pub(in super::super) fn remove(home: &Path, path: &Path) -> Result<bool, String> {
        let (dir, name) = place(home, path)?;
        match fs::unlinkat(dir, name, AtFlags::empty()) {
            Ok(()) => Ok(true),
            Err(Errno::NOENT) => Ok(false),
            Err(e) => Err(denied(path, e)),
        }
    }

    pub(in super::super) fn rename(home: &Path, from: &Path, to: &Path) -> Result<(), String> {
        let ((old, name), (new, next)) = (place(home, from)?, place(home, to)?);
        for (dir, name, path) in [(&old, name, from), (&new, next, to)] {
            match fs::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) if FileType::from_raw_mode(stat.st_mode).is_file() => {}
                Err(Errno::NOENT) if path == to => {}
                Ok(_) => return Err(format!("{DENIED}: {} is no file", path.display())),
                Err(e) => return Err(denied(path, e)),
            }
        }
        fs::renameat(old, name, new, next).map_err(|e| denied(from, e))
    }

    fn get(home: &Path, path: &Path, flags: OFlags, mode: Mode) -> Result<File, String> {
        let (dir, name) = place(home, path)?;
        let flags = flags | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::NOCTTY;
        let file = fs::openat(dir, name, flags, mode).map_err(|e| denied(path, e))?;
        let file = File::from(file);
        let data = file.metadata().map_err(|_| DENIED)?;
        // Another name of the file could be outside.
        if !data.is_file() || data.nlink() != 1 {
            return Err(format!(
                "{DENIED}: {} is no file of its own",
                path.display()
            ));
        }
        Ok(file)
    }

    pub(in super::super) fn open(home: &Path, path: &Path) -> Result<File, String> {
        get(home, path, OFlags::RDONLY, Mode::empty())
    }

    pub(in super::super) fn create(home: &Path, path: &Path) -> Result<Target, String> {
        let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::APPEND;
        get(home, path, flags, Mode::RUSR | Mode::WUSR).map(Target)
    }

    pub(in super::super) fn same(input: &File, output: &Target) -> bool {
        let id = |file: &File| file.metadata().map(|data| (data.dev(), data.ino())).ok();
        id(input) == id(&output.0)
    }
}

#[cfg(not(unix))]
pub(super) use refused::{create, directory, open, remove, rename, same};

#[cfg(not(unix))]
mod refused {
    use super::*;

    const UNSUPPORTED: &str = "local scenario file helpers require Unix";

    pub(in super::super) fn directory(_: &Path, _: &Path, _: bool) -> Result<(), String> {
        Err(UNSUPPORTED.into())
    }

    pub(in super::super) fn remove(_: &Path, _: &Path) -> Result<bool, String> {
        Err(UNSUPPORTED.into())
    }

    pub(in super::super) fn rename(_: &Path, _: &Path, _: &Path) -> Result<(), String> {
        Err(UNSUPPORTED.into())
    }

    pub(in super::super) fn open(_: &Path, _: &Path) -> Result<File, String> {
        Err(UNSUPPORTED.into())
    }

    pub(in super::super) fn create(_: &Path, _: &Path) -> Result<Target, String> {
        Err(UNSUPPORTED.into())
    }

    pub(in super::super) fn same(_: &File, _: &Target) -> bool {
        false
    }
}
