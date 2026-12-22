//! Verify that sysfs and the opened uverbs device agree.
use libc::{O_NOCTTY, O_NOFOLLOW, O_NONBLOCK, major, minor};
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt},
    path::Path,
};

pub fn uverbs_accessible(device: &str) -> bool {
    accessible(Path::new("/"), device)
}

fn accessible(root: &Path, device: &str) -> bool {
    let Ok(nodes) = fs::read_dir(root.join("sys/class/infiniband_verbs")) else {
        return false;
    };
    nodes.flatten().any(|entry| {
        let name = entry.file_name();
        let Some(suffix) = name.to_str().and_then(|s| s.strip_prefix("uverbs")) else {
            return false;
        };
        if suffix.is_empty() || !suffix.bytes().all(|c| c.is_ascii_digit()) {
            return false;
        }
        let dir = entry.path();
        if !fs::read_to_string(dir.join("ibdev")).is_ok_and(|s| s.trim() == device) {
            return false;
        }
        let Ok(expected) = fs::read_to_string(dir.join("dev")) else {
            return false;
        };
        let same_device = |metadata: fs::Metadata| {
            metadata.file_type().is_char_device()
                && format!("{}:{}", major(metadata.rdev()), minor(metadata.rdev()))
                    == expected.trim()
        };
        let path = root.join("dev/infiniband").join(name);
        if !fs::symlink_metadata(&path).is_ok_and(same_device) {
            return false;
        }
        fs::File::options()
            .read(true)
            .write(true)
            .custom_flags(O_NOFOLLOW | O_NONBLOCK | O_NOCTTY)
            .open(path)
            .and_then(|file| file.metadata())
            .is_ok_and(same_device)
    })
}

#[test]
fn ordinary_files_and_missing_devices_are_not_uverbs_access() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path();
    assert!(!accessible(path, "fixture"));
    let dir = path.join("sys/class/infiniband_verbs/uverbs0");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("ibdev"), "fixture\n").unwrap();
    fs::write(dir.join("dev"), "0:0\n").unwrap();
    fs::create_dir_all(path.join("dev/infiniband")).unwrap();
    fs::write(path.join("dev/infiniband/uverbs0"), "").unwrap();
    assert!(!accessible(path, "fixture"));
}
