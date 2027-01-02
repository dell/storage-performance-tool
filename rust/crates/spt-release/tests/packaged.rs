//! What `scripts/package.py` makes is what this crate reads.
use spt_release::{CHECKSUMS, MAX_ARCHIVE, asset_name, extract, verify};
use std::{env, fs, path::PathBuf};

#[test]
#[ignore = "needs the archives of all platforms in SPT_RELEASE_DIR"]
fn every_platform_finds_its_executable() {
    let dir = PathBuf::from(env::var_os("SPT_RELEASE_DIR").expect("SPT_RELEASE_DIR"));
    let sums = fs::read_to_string(dir.join(CHECKSUMS)).unwrap();
    let platforms = [
        ("linux", "x86_64"),
        ("linux", "aarch64"),
        ("macos", "x86_64"),
        ("macos", "aarch64"),
        ("windows", "x86_64"),
    ];
    for (os, arch) in platforms {
        let name = asset_name(env!("CARGO_PKG_VERSION"), os, arch).unwrap();
        let archive = fs::read(dir.join(&name)).expect(&name);
        // `spt update` takes no larger one.
        assert!(archive.len() < MAX_ARCHIVE, "{name}");
        assert_eq!(verify(&name, &sums, &archive), Ok(()), "{name}");
        let mut file = Vec::new();
        assert_eq!(extract(&name, &archive, &mut file), Ok(()), "{name}");
        assert!(file.len() > 1024 * 1024, "{name}");
    }
    assert_eq!(sums.lines().count(), platforms.len());
}
