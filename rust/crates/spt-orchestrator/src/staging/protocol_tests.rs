// Drive the actual remote script in CI without sshd, a host profile or credentials.
use super::*;
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Child, ChildStdout, Command},
};

struct Fixture {
    home: TempDir,
    cache: PathBuf,
    bin: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir_in("/tmp").unwrap();
        let cache = home.path().join(".cache");
        let bin = home.path().join("bin");
        fs::create_dir(&cache).unwrap();
        fs::create_dir(&bin).unwrap();
        // Keep any system installation of spt out of the fixture's PATH.
        for name in [
            "uname",
            "mktemp",
            "cp",
            "chmod",
            "rm",
            "rmdir",
            "timeout",
            "sh",
            "sha256sum",
            "stat",
            "setsid",
        ] {
            symlink(Path::new("/usr/bin").join(name), bin.join(name)).unwrap();
        }
        Self { home, cache, bin }
    }

    fn install(&self, name: &str, script: &str, mode: u32) {
        let file = self.bin.join(name);
        if file.is_symlink() {
            fs::remove_file(&file).unwrap();
        }
        fs::write(&file, script).unwrap();
        fs::set_permissions(file, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn start(&self, home: &Path, directory: &str) -> (Child, BufReader<ChildStdout>) {
        let mut child = Command::new("/usr/bin/timeout")
            .env_clear()
            .env("PATH", &self.bin)
            .env("HOME", home)
            .args([
                "10",
                "/bin/sh",
                "-c",
                SCRIPT,
                "stage",
                &"0".repeat(64),
                directory,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap());
        let mut platform = String::new();
        out.read_line(&mut platform).unwrap();
        assert!(platform.starts_with("Linux "));
        (child, out)
    }

    fn prepare(&self, home: &Path, directory: &str) -> String {
        let (mut child, mut out) = self.start(home, directory);
        child.stdin.take().unwrap().write_all(b"prepare\n").unwrap();
        let mut reply = String::new();
        out.read_line(&mut reply).unwrap();
        assert_eq!(child.wait().unwrap().code(), Some(1));
        if let Some(path) = reply.trim_end().strip_prefix("upload ") {
            assert!(!Path::new(path).exists(), "upload directory survived EOF");
        }
        reply
    }
}

#[test]
fn disconnect_before_upload_reply_leaves_no_directory() {
    let fixture = Fixture::new();
    let (mut child, out) = fixture.start(fixture.home.path(), "");
    drop(out);
    child.stdin.take().unwrap().write_all(b"prepare\n").unwrap();
    assert!(!child.wait().unwrap().success());
    assert_eq!(fs::read_dir(&fixture.cache).unwrap().count(), 0);
}

#[test]
fn unsupported_cache_path_only_falls_back_for_defaults() {
    let fixture = Fixture::new();
    let home = fixture.home.path().join("user@domain");
    fs::create_dir_all(home.join(".cache")).unwrap();
    assert!(
        fixture
            .prepare(&home, "")
            .starts_with("upload /tmp/.spt-worker.")
    );
}

#[test]
fn unreadable_installation_does_not_prevent_upload() {
    let fixture = Fixture::new();
    fixture.install("spt", "#!/bin/sh\nexit 1\n", 0o111);
    assert!(
        fixture
            .prepare(fixture.home.path(), "")
            .starts_with(&format!("upload {}/", fixture.cache.display()))
    );
}

#[test]
fn open_file_with_retained_link_is_unsuitable_for_staging() {
    let fixture = Fixture::new();
    // Model a filesystem retaining a link until the last open handle closes.
    fixture.install(
        "rm",
        r#"#!/bin/sh
if [ "$*" = "-- probe" ] && [ -f probe ] && [ -e /proc/self/fd/4 ]; then
    case "$PWD" in "$HOME"/.cache/*) exec /usr/bin/mv probe .nfs-test ;; esac
fi
if [ ! -e /proc/self/fd/4 ]; then /usr/bin/rm -f .nfs-test; fi
exec /usr/bin/rm "$@"
"#,
        0o700,
    );
    let home = fixture.home.path();
    assert_eq!(
        fixture.prepare(home, fixture.cache.to_str().unwrap()),
        "unavailable\n"
    );
    assert!(
        fixture
            .prepare(home, "")
            .starts_with("upload /tmp/.spt-worker.")
    );
    assert_eq!(fs::read_dir(&fixture.cache).unwrap().count(), 0);
}

#[test]
fn cleanup_leaves_the_directory_before_removing_it() {
    let fixture = Fixture::new();
    fixture.install(
        "rmdir",
        r#"#!/bin/sh
if /usr/bin/test . -ef "$2"; then exit 1; fi
exec /usr/bin/rmdir "$@"
"#,
        0o700,
    );
    assert!(
        fixture
            .prepare(fixture.home.path(), "")
            .starts_with("upload ")
    );
    assert_eq!(fs::read_dir(&fixture.cache).unwrap().count(), 0);
}

#[test]
fn late_upload_after_unlink_is_removed_without_recursive_cleanup() {
    let fixture = Fixture::new();
    fixture.install(
        "rmdir",
        r#"#!/bin/sh
if [ ! -f "$HOME/late" ]; then
    : > "$HOME/late"
    : > "$2/upload"
fi
exec /usr/bin/rmdir "$@"
"#,
        0o700,
    );
    assert!(
        fixture
            .prepare(fixture.home.path(), "")
            .starts_with("upload ")
    );
    assert!(fixture.home.path().join("late").exists());
    assert_eq!(fs::read_dir(&fixture.cache).unwrap().count(), 0);
}

#[tokio::test]
async fn local_channel_uses_verified_descriptor_for_release_and_launch() {
    for (action, expected) in [
        ("release", &[][..]),
        ("launch", &["node", "--worker-session"]),
        (
            "launch bench-io.slice",
            &["node", "--worker-session", "--cgroup-slice=bench-io.slice"],
        ),
        // Even a malformed name must reach the worker as one literal argument.
        (
            "launch $HOME *.slice",
            &["node", "--worker-session", "--cgroup-slice=$HOME *.slice"],
        ),
    ] {
        local_channel(action, expected).await.unwrap();
    }
    for action in ["launchx", "launch\tbench.slice", "release extra"] {
        assert_eq!(
            local_channel(action, &[]).await,
            Err("worker SSH command failed")
        );
    }
}

async fn local_channel(action: &str, expected: &[&str]) -> Result<()> {
    use aws_lc_rs::digest::{SHA256, digest};
    let fixture = Fixture::new();
    let source = br#"#!/bin/sh
if [ "$*" = 'version --json' ]; then echo verified; else printf '%s\n' "$@"; fi
"#;
    let hash = hex::encode(digest(&SHA256, source));
    let mut command = tokio::process::Command::new("/bin/sh");
    command
        .env_clear()
        .env("HOME", fixture.home.path())
        .env("PATH", &fixture.bin)
        .args(["-c", SCRIPT, "stage", &hash, ""])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut channel = Channel::spawn(&mut command).unwrap();
    timeout(Duration::from_secs(10), async {
        assert!(channel.line(128).await.unwrap().starts_with("Linux "));
        channel.send(b"prepare\n").await.unwrap();
        let reply = channel.line(4096).await.unwrap();
        let dir = Path::new(reply.strip_prefix("upload ").unwrap());
        assert_eq!(dir.parent(), Some(fixture.cache.as_path()));
        fs::write(dir.join("upload"), source).unwrap();
        channel.send(b"uploaded\n").await.unwrap();
        assert_eq!(channel.line(64).await.unwrap(), hash);
        assert!(!dir.exists());
        channel.send(b"version\n").await.unwrap();
        assert_eq!(channel.line(16).await.unwrap(), "verified");
        assert_eq!(channel.line(16).await.unwrap(), "ready");
        channel
            .send(format!("{action}\n").as_bytes())
            .await
            .unwrap();
        for arg in expected {
            assert_eq!(channel.line(256).await.unwrap(), *arg);
        }
        channel.finish().await
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn failed_placement_or_wrong_digest_receives_no_launch_key() {
    use tokio::process::Command;

    for (reply, expected) in [
        ("exit 1", "worker SSH command failed"),
        ("echo mismatch", "running worker executable digest mismatch"),
    ] {
        let mut channel = Channel::spawn(
            Command::new("/bin/sh")
                .env_clear()
                .args(["-c", reply])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped()),
        )
        .unwrap();
        // Keep a separate reader alive through EOF. A failed worker closing
        // its own stdin could otherwise hide an early key write behind EPIPE.
        let mut capture = Command::new("/bin/cat")
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        channel.input = capture.stdin.take().unwrap();
        let build = crate::tests::build();
        let worker = StagedWorker {
            host: SshHost::new("fixture", None).unwrap(),
            digest: "0".repeat(64),
            channel,
            build: build.clone(),
            installed: false,
        };
        let result = worker.launch_with_slice(&build, Some("bench.slice")).await;
        assert_eq!(result.err(), Some(expected));
        let input = timeout(Duration::from_secs(5), capture.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert!(input.status.success());
        // Never include unexpected credential bytes in assertion output.
        assert!(input.stdout == b"launch bench.slice\n");
    }
}

#[tokio::test]
async fn cancellation_stops_helpers_without_touching_another_channel() {
    async fn start() -> Channel {
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .env_clear()
            .args(["-c", "/bin/sleep 5 & echo ready; wait"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        let mut channel = Channel::spawn(&mut command).unwrap();
        assert_eq!(channel.line(16).await.unwrap(), "ready");
        channel
    }
    // The background helper inherits stdout. EOF proves both writers exited.
    let mut first = start().await;
    let mut second = start().await;
    drop(first.child);
    assert_eq!(
        timeout(Duration::from_secs(2), first.output.read(&mut [0]))
            .await
            .expect("helper survived cancellation")
            .unwrap(),
        0
    );
    assert!(
        timeout(Duration::from_millis(50), second.output.read(&mut [0]))
            .await
            .is_err()
    );
    drop(second.child);
    assert_eq!(
        timeout(Duration::from_secs(2), second.output.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
}
