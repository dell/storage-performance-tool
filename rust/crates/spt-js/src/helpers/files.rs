//! Resolve each component from the previous directory descriptor. No lookup
//! follows symlinks or uses the process working directory as a script path.
use std::path::Path;

#[cfg(unix)]
use rustix::{
    fs::{self, AtFlags, Mode, OFlags},
    io::Errno,
};
#[cfg(unix)]
use std::{fs::File, io::Write, os::unix::fs::MetadataExt, path::Component};

#[cfg(unix)]
const DENIED: &str = "cannot access helper path under the scenario home";

#[cfg(unix)]
fn relative<'a>(home: &Path, path: &'a Path) -> Result<&'a Path, &'static str> {
    let path = path.strip_prefix(home).unwrap_or(path);
    if path
        .components()
        .any(|part| !matches!(part, Component::Normal(_) | Component::CurDir))
    {
        return Err(DENIED);
    }
    Ok(path)
}

#[cfg(unix)]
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

#[cfg(unix)]
pub(super) fn directory(home: &Path, path: &Path, create: bool) -> Result<(), &'static str> {
    walk(home, relative(home, path)?, create)
        .map(drop)
        .map_err(|_| DENIED)
}

#[cfg(unix)]
pub(super) fn remove(home: &Path, path: &Path) -> Result<(), &'static str> {
    let path = relative(home, path)?;
    let name = path.file_name().ok_or(DENIED)?;
    match walk(home, path.parent().ok_or(DENIED)?, false)
        .and_then(|dir| fs::unlinkat(dir, name, AtFlags::empty()))
    {
        Ok(()) | Err(Errno::NOENT) => Ok(()),
        Err(_) => Err(DENIED),
    }
}

#[cfg(unix)]
pub(super) fn write(
    home: &Path,
    path: &Path,
    append: bool,
    text: &str,
) -> Result<(), &'static str> {
    let path = relative(home, path)?;
    let dir = walk(home, path.parent().ok_or(DENIED)?, false).map_err(|_| DENIED)?;
    let mut flags = OFlags::WRONLY
        | OFlags::CREATE
        | OFlags::CLOEXEC
        | OFlags::NOFOLLOW
        | OFlags::NONBLOCK
        | OFlags::NOCTTY;
    if append {
        flags |= OFlags::APPEND;
    }
    let mut file = File::from(
        fs::openat(
            dir,
            path.file_name().ok_or(DENIED)?,
            flags,
            Mode::RUSR | Mode::WUSR,
        )
        .map_err(|_| DENIED)?,
    );
    let metadata = file.metadata().map_err(|_| DENIED)?;
    if !metadata.is_file() || metadata.nlink() != 1 {
        return Err(DENIED);
    }
    if !append {
        file.set_len(0).map_err(|_| DENIED)?;
    }
    file.write_all(text.as_bytes()).map_err(|_| DENIED)
}

#[cfg(not(unix))]
const UNSUPPORTED: &str = "local scenario file helpers require Unix";

#[cfg(not(unix))]
pub(super) fn directory(_: &Path, _: &Path, _: bool) -> Result<(), &'static str> {
    Err(UNSUPPORTED)
}

#[cfg(not(unix))]
pub(super) fn remove(_: &Path, _: &Path) -> Result<(), &'static str> {
    Err(UNSUPPORTED)
}

#[cfg(not(unix))]
pub(super) fn write(_: &Path, _: &Path, _: bool, _: &str) -> Result<(), &'static str> {
    Err(UNSUPPORTED)
}
