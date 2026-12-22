// Use the controller account's cache only for verified release archives.
use std::{env, fs, path::PathBuf};

#[cfg(target_os = "macos")]
fn base() -> Option<PathBuf> {
    env::home_dir().map(|home| home.join("Library/Caches"))
}

#[cfg(windows)]
fn base() -> Option<PathBuf> {
    env::var_os("LOCALAPPDATA").map(PathBuf::from)
}

#[cfg(not(any(target_os = "macos", windows)))]
fn base() -> Option<PathBuf> {
    env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .filter(|dir| dir.is_absolute())
        .or_else(|| env::home_dir().map(|home| home.join(".cache")))
}

pub(super) fn directory() -> Option<PathBuf> {
    prepare(base()?)
}

fn prepare(base: PathBuf) -> Option<PathBuf> {
    if !base.is_absolute() {
        return None;
    }
    let path = base.join("spt").join("workers");
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&path).ok()?;
    let meta = path.symlink_metadata().ok()?;
    if !meta.is_dir() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.mode() & 0o077 != 0 || meta.uid() != rustix::process::geteuid().as_raw() {
            return None;
        }
    }
    Some(path)
}

#[cfg(test)]
#[test]
fn cache_must_be_a_private_directory() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().to_path_buf();
    assert_eq!(prepare("relative".into()), None);
    let dir = prepare(base.clone()).unwrap();
    assert_eq!(prepare(base.clone()).as_ref(), Some(&dir));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(prepare(base.clone()), None);
    }
    fs::remove_dir(&dir).unwrap();
    fs::write(&dir, b"sentinel").unwrap();
    assert_eq!(prepare(base), None);
    assert_eq!(fs::read(dir).unwrap(), b"sentinel");
}
