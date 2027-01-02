//! Put an executable where another one is, in one step.
use std::{
    env, fs, io,
    io::Write,
    path::{Path, PathBuf},
};

/// The file of the running executable.
pub struct Target {
    path: PathBuf,
    found: fs::Metadata,
}

impl Target {
    /// It can be started through a link.
    pub fn running() -> io::Result<Self> {
        Self::at(&env::current_exe()?)
    }

    fn at(path: &Path) -> io::Result<Self> {
        let path = path.canonicalize()?;
        let found = fs::metadata(&path)?;
        if !found.is_file() {
            return Err(io::Error::other("it is not a file"));
        }
        Ok(Self { path, found })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether replacing `path` would replace it. Another link to the same file
    /// has a life of its own.
    pub fn is(&self, path: &Path) -> bool {
        let place = |path: &Path| fs::metadata(directory(path)).ok();
        let Ok(other) = Self::at(path) else {
            return false;
        };
        let together = || {
            self.path.file_name() == other.path.file_name()
                && place(&self.path)
                    .zip(place(&other.path))
                    .is_some_and(|(one, other)| same(&one, &other))
        };
        self.path == other.path
            || same(&self.found, &other.found) && (links(&other.found) == 1 || together())
    }

    /// Whether it could be replaced now. The file itself can be read-only.
    pub fn check(&self) -> io::Result<()> {
        new_in(directory(&self.path), ".spt-access-")?.close()
    }

    /// Replace it, and keep its permissions, and its owner if this process may
    /// do that. Somebody else can have replaced it in the meantime, perhaps
    /// with something newer.
    pub fn replace(&self, with: impl FnOnce(&mut fs::File) -> io::Result<()>) -> io::Result<()> {
        put(&self.path, with, |file| {
            keep(file, &self.found)?;
            let now = Self::at(&self.path)?.found;
            let same = now.len() == self.found.len()
                && now.modified()? == self.found.modified()?
                && (cfg!(not(unix)) || self::same(&now, &self.found));
            if !same {
                return Err(io::Error::other("it has changed since the update began"));
            }
            Ok(())
        })
    }
}

#[cfg(unix)]
fn same(one: &fs::Metadata, other: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    (one.dev(), one.ino()) == (other.dev(), other.ino())
}

#[cfg(not(unix))]
fn same(_: &fs::Metadata, _: &fs::Metadata) -> bool {
    false
}

#[cfg(unix)]
fn links(file: &fs::Metadata) -> u64 {
    std::os::unix::fs::MetadataExt::nlink(file)
}

#[cfg(not(unix))]
fn links(_: &fs::Metadata) -> u64 {
    1
}

#[cfg(unix)]
fn keep(file: &fs::File, old: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, fchown};
    let new = file.metadata()?;
    if (new.uid(), new.gid()) != (old.uid(), old.gid()) {
        // In a directory that several may write to, the new file has the owner
        // who made it. The group is often allowed.
        let _ = fchown(file, None, Some(old.gid()));
        let _ = fchown(file, Some(old.uid()), None);
    }
    // Some file systems have no permissions.
    permit(
        file,
        Some(old.mode() & 0o777)
            .filter(|mode| *mode != 0)
            .unwrap_or(0o755),
    )
}

#[cfg(not(unix))]
fn keep(_: &fs::File, _: &fs::Metadata) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn permit(file: &fs::File, mode: u32) -> io::Result<()> {
    file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(mode))
}

#[cfg(not(unix))]
fn permit(_: &fs::File, _: u32) -> io::Result<()> {
    Ok(())
}

/// Write an executable. Nobody finds a part of it at `path`.
pub fn write(path: &Path, with: impl FnOnce(&mut fs::File) -> io::Result<()>) -> io::Result<()> {
    put(path, with, |file| permit(file, 0o755))
}

fn directory(path: &Path) -> &Path {
    let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty());
    parent.unwrap_or(Path::new("."))
}

fn new_in(dir: &Path, prefix: &str) -> io::Result<tempfile::NamedTempFile> {
    tempfile::Builder::new().prefix(prefix).tempfile_in(dir)
}

fn put(
    path: &Path,
    with: impl FnOnce(&mut fs::File) -> io::Result<()>,
    settle: impl FnOnce(&fs::File) -> io::Result<()>,
) -> io::Result<()> {
    let mut file = new_in(directory(path), ".spt-new-")?;
    with(file.as_file_mut())?;
    file.as_file_mut().flush()?;
    file.as_file().sync_all()?;
    settle(file.as_file())?;
    file.persist(path)?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    #[test]
    fn a_file_is_replaced_at_once_or_not_at_all() {
        let dir = tempfile::tempdir().unwrap();
        let (file, link) = (dir.path().join("spt"), dir.path().join("link"));
        let mode = || fs::metadata(&file).unwrap().permissions().mode() & 0o777;
        write(&file, |f| f.write_all(b"old")).unwrap();
        assert_eq!(mode(), 0o755);
        symlink(&file, &link).unwrap();
        fs::set_permissions(&file, fs::Permissions::from_mode(0o510)).unwrap();
        let target = Target::at(&link).unwrap();
        assert!(target.is(&link) && target.is(&file) && !target.is(&dir.path().join("none")));
        let copy = dir.path().join("copy");
        fs::hard_link(&file, &copy).unwrap();
        assert!(target.is(&file) && target.is(&link) && !target.is(&copy));
        fs::remove_file(copy).unwrap();
        target.check().unwrap();
        let failed = target.replace(|f| {
            f.write_all(b"part")?;
            Err(io::ErrorKind::InvalidData.into())
        });
        assert!(failed.is_err());
        assert_eq!(fs::read(&link).unwrap(), b"old");
        target.replace(|f| f.write_all(b"new")).unwrap();
        assert_eq!((fs::read(&link).unwrap(), mode()), (b"new".to_vec(), 0o510));
        assert!(link.is_symlink());
        assert_eq!(dir.path().read_dir().unwrap().count(), 2);
        // That was another file than the one that is there now.
        let late = target.replace(|f| f.write_all(b"late")).unwrap_err();
        assert!(late.to_string().contains("it has changed"), "{late}");
        assert_eq!(fs::read(&link).unwrap(), b"new");
        assert!(Target::at(dir.path()).is_err());
        assert!(Target::at(&dir.path().join("none/spt")).is_err());
    }
}
