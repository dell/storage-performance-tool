//! Command-level checks for optional systemd scope placement.
use std::{net::TcpListener, path::Path, process::Command};

fn binary(home: &Path, command: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
    cmd.current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("SPT_LOG_DIR", home.join("result ${HOME}"))
        .arg(command);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        cmd.env("SystemRoot", root);
    }
    cmd
}

#[test]
fn slice_errors_precede_startup_and_do_not_echo_values() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::fs::write(
        home.path().join("side.js"),
        "spt.exec(['echo', 'x'], {stdout:{to:'touched'}})",
    )
    .unwrap();
    let local = binary(home.path(), "run")
        .args(["mock", "-n", "1", "--cgroup-slice", "synthetic.service"])
        .output()
        .unwrap();
    assert_eq!(local.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&local.stderr).contains("synthetic"));
    for mode in ["engine", "node"] {
        for invalid in [
            vec!["--spt-check-scope"],
            vec!["--cgroup-slice=synthetic.slice", "--spt-check-scope"],
            vec!["--cgroup-slice"],
            vec!["--cgroup-slice="],
            vec!["--cgroup-slice", "a.slice", "--cgroup-slice=a.slice"],
            vec!["--cgroup-slice", "../synthetic.slice"],
            vec!["--cgroup-slice=synthetic.service"],
            vec!["--cgroup-slice=synthetic--x.slice"],
            vec!["--cgroup-slice=--synthetic.slice"],
            vec!["--cgroup-slice=synthetic;echo.slice"],
            vec!["--cgroup-slice", "synthetic name.slice"],
            vec!["--cgroup-slice=synthetic.slice", "--item-data-size=1Q"],
        ] {
            let run = binary(home.path(), mode).args(invalid).output().unwrap();
            assert_eq!(run.status.code(), Some(2));
            assert!(run.stdout.is_empty());
            assert!(!String::from_utf8_lossy(&run.stderr).contains("synthetic"));
        }
        let help = binary(home.path(), mode).arg("--help").output().unwrap();
        assert!(help.status.success());
        assert!(String::from_utf8_lossy(&help.stdout).contains("--cgroup-slice"));
        // Simulate a placement command that returned without moving the process.
        let run = binary(home.path(), mode)
            .env("S3_SECRET_KEY", "fixture-private-env")
            .env("SPT_API_TOKEN", "fixture-private-token")
            .args([
                "--spt-check-scope",
                "--cgroup-slice=synthetic-not-placed.slice",
                "--storage-auth-secret=fixture-private-arg",
                "--run-scenario=side.js",
                &format!("--api-port={port}"),
            ])
            .output()
            .unwrap();
        assert_eq!(run.status.code(), Some(1));
        assert!(run.stdout.is_empty());
        let err = String::from_utf8_lossy(&run.stderr);
        assert!(err.contains("cgroup"));
        assert!(!err.contains("fixture-private"));
        assert!(!home.path().join("result ${HOME}").exists());
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires permission to start transient system scopes on Linux with cgroup v2"]
fn real_scope_keeps_the_caller_out_and_preserves_exit_and_signals() {
    use std::{
        fs,
        process::Stdio,
        thread::sleep,
        time::{Duration, Instant},
    };
    struct Guard(std::process::Child);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let caller = fs::read_to_string("/proc/self/cgroup").unwrap();
    // Collecting a transient scope does not remove a newly created parent
    // slice. Reuse an existing system slice outside the caller's hierarchy.
    let name = ["system.slice", "user.slice"]
        .into_iter()
        .find(|name| {
            Path::new("/sys/fs/cgroup").join(name).is_dir()
                && !caller.contains(&format!("0::/{name}/"))
        })
        .expect("requires an existing system or user slice outside the caller's hierarchy");
    let prefix = format!("0::/{name}/");
    for mode in ["engine", "node"] {
        let home = tempfile::tempdir().unwrap();
        let mut cmd = binary(home.path(), mode);
        let results = home.path().join("result ${HOME}/log");
        if mode == "engine" {
            cmd.arg(format!("--cgroup-slice={name}")).args([
                "--log-dir",
                "result ${HOME}",
                "--storage-driver-type=dummy-mock",
                "--load-step-id=placed",
                "--load-op-limit-rate=10",
                "--load-step-limit-time=2s",
            ]);
        } else {
            cmd.args(["--cgroup-slice", name, "--api-port", "0"]);
        }
        let mut guard = Guard(cmd.stdout(Stdio::null()).spawn().unwrap());
        let child = &mut guard.0;
        let path = format!("/proc/{}/cgroup", child.id());
        let mut placed = false;
        let start = Instant::now();
        let status = loop {
            if let Some(exit) = child.try_wait().unwrap() {
                break exit;
            }
            if start.elapsed() > Duration::from_secs(12) {
                panic!("scope test timed out");
            }
            if !placed && results.is_dir() {
                if mode == "node" {
                    // Wait for SIGTERM registration, not just directory creation.
                    let status =
                        fs::read_to_string(format!("/proc/{}/status", child.id())).unwrap();
                    let caught = status
                        .lines()
                        .find_map(|s| s.strip_prefix("SigCgt:"))
                        .unwrap();
                    if u64::from_str_radix(caught.trim(), 16).unwrap() & (1 << (15 - 1)) == 0 {
                        sleep(Duration::from_millis(20));
                        continue;
                    }
                }
                let group = fs::read_to_string(&path).unwrap();
                assert!(
                    group
                        .lines()
                        .any(|line| line.starts_with(&prefix) && line.ends_with(".scope"))
                );
                assert_eq!(fs::read_to_string("/proc/self/cgroup").unwrap(), caller);
                placed = true;
                if mode == "node" {
                    assert!(
                        Command::new("/bin/kill")
                            .args(["-TERM", &child.id().to_string()])
                            .status()
                            .unwrap()
                            .success()
                    );
                }
            }
            sleep(Duration::from_millis(20));
        };
        assert!(
            status.success(),
            "scope startup or process failed: {status}"
        );
        assert!(placed);
        if mode == "engine" {
            assert!(results.join("placed/custody.json").is_file());
        }
    }
    let home = tempfile::tempdir().unwrap();
    let invalid = binary(home.path(), "engine")
        .args(["--cgroup-slice", name, "--load-op-wait-limit=90000"])
        .status()
        .unwrap();
    assert_eq!(invalid.code(), Some(2));
    assert_eq!(fs::read_to_string("/proc/self/cgroup").unwrap(), caller);
}
