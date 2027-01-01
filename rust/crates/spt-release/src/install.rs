//! Put an executable where another one is, in one step.
use std::{
    env, fs, io,
    io::Write,
    path::{Path, PathBuf},
};

/// The file of the running executable.
pub struct Target(PathBuf);

impl Target {
    /// It can be started through a link.
    pub fn running() -> io::Result<Self> {
        env::current_exe()?.canonicalize().map(Self)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Whether it could be replaced now. The file itself can be read-only.
    pub fn check(&self) -> io::Result<()> {
        self.mode()?;
        new_in(directory(&self.0), ".spt-access-")?.close()
    }

    fn mode(&self) -> io::Result<u32> {
        let metadata = fs::metadata(&self.0)?;
        if !metadata.is_file() {
            return Err(io::Error::other("it is not a file"));
        }
        #[cfg(unix)]
        let mode = std::os::unix::fs::PermissionsExt::mode(&metadata.permissions()) & 0o777;
        #[cfg(not(unix))]
        let mode = EXECUTABLE;
        Ok(mode)
    }

    /// Replace it, and keep its permissions.
    pub fn replace(&self, with: impl FnOnce(&mut fs::File) -> io::Result<()>) -> io::Result<()> {
        put(&self.0, self.mode()?, with)
    }
}

const EXECUTABLE: u32 = 0o755;

/// Write an executable. Nobody finds a part of it at `path`.
pub fn write(path: &Path, with: impl FnOnce(&mut fs::File) -> io::Result<()>) -> io::Result<()> {
    put(path, EXECUTABLE, with)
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
    mode: u32,
    with: impl FnOnce(&mut fs::File) -> io::Result<()>,
) -> io::Result<()> {
    let mut file = new_in(directory(path), ".spt-new-")?;
    with(file.as_file_mut())?;
    file.as_file_mut().flush()?;
    #[cfg(unix)]
    file.as_file()
        .set_permissions(std::os::unix::fs::PermissionsExt::from_mode(mode))?;
    #[cfg(not(unix))]
    let _ = mode;
    file.as_file().sync_all()?;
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
        let target = Target(link.canonicalize().unwrap());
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
        let target = Target(dir.path().to_owned());
        assert!(target.check().is_err() && target.replace(|_| Ok(())).is_err());
        assert!(Target(dir.path().join("none/spt")).check().is_err());
    }
}
