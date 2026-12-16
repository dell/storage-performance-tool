use std::{env, path::Path, process::Command};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

fn main() {
    // HEAD and the index alone miss unstaged edits and untracked source.
    // Re-probe on every Cargo invocation, including in linked worktrees.
    println!("cargo:rerun-if-changed=always-check-source-state");
    for name in [
        "SOURCE_DATE_EPOCH",
        "SPT_BUILD_REVISION",
        "SPT_BUILD_RELEASE",
    ] {
        println!("cargo:rerun-if-env-changed={name}");
    }

    // A source archive can be unpacked inside an unrelated Git checkout.
    let root = Path::new("../../..");
    let (identity, dirty) = if root.join(".git").exists() {
        let identity = git(
            root,
            &[
                "show",
                "--no-show-signature",
                "-s",
                "--format=%H %ct",
                "HEAD",
            ],
        );
        let dirty = git(root, &["status", "--porcelain", "--untracked-files=normal"])
            .map(|status| !status.is_empty());
        (identity, dirty)
    } else {
        // A cached build script may have been compiled in a different checkout.
        // Read this archive's substituted metadata when the script runs.
        let archive = std::fs::read_to_string("archive.txt").expect("read archive metadata");
        (Some(archive.trim().to_owned()), None)
    };
    let source = identity
        .as_deref()
        .filter(|value| !value.starts_with("$Format:"))
        .and_then(|value| value.split_once(' '));

    let revision = env::var("SPT_BUILD_REVISION")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(|hash| hash.to_ascii_lowercase())
        .or_else(|| source.map(|(hash, _)| hash.to_owned()));
    if let Some(hash) = &revision {
        assert!(
            matches!(hash.len(), 40 | 64) && hash.bytes().all(|b| b.is_ascii_hexdigit()),
            "SPT_BUILD_REVISION must be a full Git object ID"
        );
    }
    let epoch = env::var("SOURCE_DATE_EPOCH")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| source.map(|(_, secs)| secs.to_owned()));
    let build_time = epoch.map(|secs| {
        secs.parse()
            .ok()
            .and_then(|s| OffsetDateTime::from_unix_timestamp(s).ok())
            .and_then(|dt| dt.format(&Rfc3339).ok())
            .expect("build epoch must be representable as an RFC 3339 UTC timestamp")
    });
    let release = match env::var("SPT_BUILD_RELEASE")
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "" | "false" => false,
        "true" => true,
        _ => panic!("SPT_BUILD_RELEASE must be true or false"),
    };
    if release {
        assert!(
            dirty == Some(false)
                && build_time.is_some()
                && revision.is_some()
                && source.map(|(hash, _)| hash) == revision.as_deref(),
            "release builds require a clean checkout with matching revision and timestamp"
        );
    }
    println!(
        "cargo:rustc-env=SPT_TARGET_TRIPLE={}",
        env::var("TARGET").unwrap()
    );
    println!(
        "cargo:rustc-env=SPT_GIT_REVISION={}",
        revision.as_deref().unwrap_or("unknown")
    );
    println!(
        "cargo:rustc-env=SPT_BUILD_TIME={}",
        build_time.as_deref().unwrap_or("unknown")
    );
    println!(
        "cargo:rustc-env=SPT_SOURCE_DIRTY={}",
        dirty.map_or("unknown", |v| if v { "true" } else { "false" })
    );
    println!("cargo:rustc-env=SPT_DEVELOPMENT={}", !release);
}

fn git(root: &Path, args: &[&str]) -> Option<String> {
    // Hooks and nested builds may export a different repository or index.
    // Let Git resolve this checkout's .git directory or worktree pointer.
    let out = Command::new("git")
        .current_dir(root)
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .args(args)
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}
