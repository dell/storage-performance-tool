use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    net::TcpListener,
    path::Path,
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

fn status(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
    cmd.current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("USERPROFILE", home)
        .arg("status");
    cmd
}

// One TCP connection per GET. Keep the accept loop bounded on a missing request.
fn exercise(cmd: &mut Command, auth: bool, replies: &[(&str, u16, &str)]) -> Output {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    thread::scope(|scope| {
        scope.spawn(|| {
            let deadline = Instant::now() + Duration::from_secs(8);
            for &(path, code, body) in replies {
                let mut socket = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(e) if e.kind() == ErrorKind::WouldBlock && Instant::now() < deadline => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(e) => panic!("missing {path} request: {e}"),
                    }
                };
                socket.set_nonblocking(false).unwrap();
                socket.set_read_timeout(Some(Duration::from_secs(6))).unwrap();
                let mut lines = BufReader::new(&socket).lines().map(Result::unwrap);
                assert_eq!(lines.next().unwrap(), format!("GET {path} HTTP/1.1"));
                let headers: Vec<_> = lines.take_while(|line| !line.is_empty())
                    .map(|line| line.to_ascii_lowercase()).collect();
                assert!(headers.contains(&format!("host: {addr}")));
                let tokens: Vec<_> = headers.iter().filter(|h| h.starts_with("authorization:")).collect();
                assert_eq!(tokens.len(), usize::from(auth));
                if auth {
                    assert_eq!(tokens[0], "authorization: bearer synthetic-test");
                }
                if code == 0 {
                    // Wait for the client to give up on an incomplete body.
                    socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n{").unwrap();
                    let mut line = String::new();
                    assert_eq!(BufReader::new(&socket).read_line(&mut line).unwrap(), 0);
                    continue;
                }
                write!(socket, "HTTP/1.1 {code} response\r\nContent-Length: {}\r\nLocation: http://{addr}/other\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                let _ = socket.write_all(body.as_bytes());
            }
        });
        cmd.arg(format!("--api-port={}", addr.port()))
            .output()
            .unwrap()
    })
}

fn checked(output: Output, code: i32) -> (String, String) {
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for marker in ["synthetic-test", "profile-secret", "\x1b"] {
        assert!(!stdout.contains(marker) && !stderr.contains(marker));
    }
    assert_eq!(output.status.code(), Some(code), "{stdout} {stderr}");
    (stdout, stderr)
}

#[test]
fn ordered_hosts_preserve_run_ids_roles_and_units() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join(".env"), "HOSTS=ignored.invalid\n").unwrap();
    let out = exercise(
        status(dir.path())
            .env("HOSTS", " dev@localhost, ,127.0.0.1 ")
            .env("WORKER_HOSTS", "ignored.invalid")
            .env("SPT_API_TOKEN", "synthetic-test"),
        false,
        &[
            ("/ready", 200, r#"{"role":"entry","node_id":"entry-0"}"#),
            ("/health", 200, ""),
            (
                "/status",
                200,
                r#"{"state":" running ","progress":42,"run_id":9007199254740993,"runId":"old","message":"ok"}"#,
            ),
            (
                "/metrics/json",
                200,
                r#"[{"test_state":1,"completion_percent":42,"overall_completion_percent":41,
             "operations":{"success_rate_last":1233.5},"bandwidth":{"bytes_rate_last":5242880},
             "sample_ts":"2099-01-01T01:00:00.512+01:00","unbounded":true},{"test_state":0}]"#,
            ),
            ("/ready", 503, ""),
            ("/health", 200, "{}"),
            ("/status", 200, r#"{"run_id":0,"runId":" old "}"#),
            (
                "/metrics/json",
                200,
                r#"[{"test_state":9,"overall_completion_percent":10}]"#,
            ),
        ],
    );
    let (text, err) = checked(out, 0);
    assert!(err.is_empty());
    assert_eq!(
        text.split_once('\n').unwrap().1,
        concat!(
            "✅ [entry] dev@localhost: READY (http 200, status=ready, node=entry-0)\n",
            "  run: state=RUNNING, run=9007199254740993, progress=42.0%, message=\"ok\"\n",
            "  metrics: state=RUNNING, completion=42%, overall=41%, ops=1234/s, throughput=5.0MiB/s, sample=2099-01-01T00:00:00Z (0s ago), unbounded\n",
            "❌ [worker] 127.0.0.1: NOT READY (http 503, status=starting)\n",
            "  run: run=old\n  metrics: state=UNKNOWN(9), overall=10%\n"
        )
    );
}

#[test]
fn failed_readiness_does_not_hide_the_next_node_or_follow_redirects() {
    let dir = tempfile::tempdir().unwrap();
    let out = exercise(
        status(dir.path()).env("HOSTS", "ignored.invalid").args([
            "--test-hosts",
            "localhost,localhost,localhost,localhost,localhost",
        ]),
        false,
        &[
            ("/ready", 302, "profile-secret"),
            ("/ready", 401, "profile-secret"),
            ("/ready", 200, "[]"),
            ("/ready", 200, &"x".repeat(1024 * 1024 + 1)),
            ("/ready", 200, r#"{"role":"entry"}"#),
            ("/health", 500, "profile-secret"),
            ("/status", 404, "profile-secret"),
            ("/metrics/json", 200, "[]"),
        ],
    );
    let (text, err) = checked(out, 1);
    assert!(err.contains("status failed for 4 host(s)"));
    assert!(text.contains("unexpected status 302") && text.contains("HTTP 401"));
    assert!(text.contains("invalid JSON") && text.contains("oversized"));
    assert!(text.contains("[entry] localhost: READY"));
    assert!(text.contains("state=IDLE, message=\"No test running\""));
    assert!(text.contains("health probe failed: unexpected status 500 from /health; metrics probe failed: metrics/json response empty"));
}

#[test]
fn authentication_is_explicit_and_optional_failures_are_warnings() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join(".env"),
        "HOSTS=dev@localhost\nSPT_API_TOKEN=profile-secret\n",
    )
    .unwrap();
    let out = exercise(
        status(dir.path())
            .arg("--use-api-token")
            .env("SPT_API_TOKEN", "synthetic-test"),
        true,
        &[
            (
                "/ready",
                200,
                r#"{"node_id":"\u001b\nentry","role":"synthetic-test"}"#,
            ),
            ("/health", 200, "bad"),
            ("/status", 200, r#"{"message":"Bearer synthetic-test"}"#),
            ("/metrics/json", 200, "bad"),
        ],
    );
    let (text, _) = checked(out, 0);
    assert!(text.contains("[***] dev@localhost: READY"));
    assert!(text.contains("message=\"***\""));
    assert!(text.contains(
        "health probe failed: invalid JSON response; metrics probe failed: invalid JSON response"
    ));
    assert_eq!(text.lines().count(), 4);
}

#[test]
fn validate_all_options_before_contact_and_ignore_profile_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    fs::write(dir.path().join(".env"), "SPT_API_TOKEN=profile-secret\n").unwrap();
    for (args, token) in [
        (&["--test-hosts=localhost,http://profile-secret"][..], None),
        (&["--test-hosts=,,"], None),
        (&["--use-api-token"], None),
        (&["--use-api-token"], Some("invalid synthetic-test")),
        (
            &["--test-hosts=127.0.0.1,example.org", "--use-api-token"],
            Some("synthetic-test"),
        ),
        (&["--storage-auth-secret=profile-secret"], None),
    ] {
        let mut cmd = status(dir.path());
        if let Some(value) = token {
            cmd.env("SPT_API_TOKEN", value);
        }
        let (text, _) = checked(
            cmd.args(args)
                .arg(format!(
                    "--api-port={}",
                    listener.local_addr().unwrap().port()
                ))
                .output()
                .unwrap(),
            2,
        );
        assert!(text.is_empty());
    }
    for port in ["0", "65536", "profile-secret"] {
        checked(
            status(dir.path())
                .args(["--api-port", port])
                .output()
                .unwrap(),
            2,
        );
    }
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    let (help, _) = checked(status(dir.path()).arg("--help").output().unwrap(), 0);
    assert!(help.contains("9999") && help.contains("--test-hosts"));
}

#[test]
fn stalled_bodies_share_one_deadline_and_close_their_sockets() {
    let dir = tempfile::tempdir().unwrap();
    let now = Instant::now();
    let out = exercise(
        status(dir.path()).arg("--test-hosts=localhost,localhost,localhost"),
        false,
        &[("/ready", 0, ""), ("/ready", 0, "")],
    );
    let (text, _) = checked(out, 1);
    assert!(text.contains("request timed out") && text.contains("status deadline exceeded"));
    assert!(now.elapsed() < Duration::from_secs(8));
}

#[test]
fn empty_override_uses_loopback_and_bad_run_data_is_nonfatal() {
    let dir = tempfile::tempdir().unwrap();
    let out = exercise(
        status(dir.path())
            .env("HOSTS", "ignored.invalid")
            .arg("--test-hosts="),
        false,
        &[
            ("/ready", 200, ""),
            ("/health", 200, "{}"),
            ("/status", 200, r#"{"run_id":"profile-secret"}"#),
            (
                "/metrics/json",
                200,
                r#"[{"test_state":2,"completion_percent":100,"overall_completion_percent":100}]"#,
            ),
        ],
    );
    let (text, _) = checked(out, 0);
    assert!(text.contains("[entry] 127.0.0.1: READY"));
    assert!(text.contains("metrics: state=COMPLETED, completion=100%\n"));
    assert!(text.contains("status probe failed: invalid JSON response"));
    assert!(!text.contains("  run: "));
}

#[test]
fn last_options_win_and_failed_run_keeps_v5_message_length() {
    let dir = tempfile::tempdir().unwrap();
    let message = "é".repeat(1024);
    let report = serde_json::json!({"state":"FAILED","message":message}).to_string();
    let ready = serde_json::json!({"node_id":format!("{message}extra")}).to_string();
    let out = exercise(
        status(dir.path()).args([
            "--test-hosts=ignored.invalid",
            "--test-hosts=localhost",
            "--api-port=1",
        ]),
        false,
        &[
            ("/ready", 200, &ready),
            ("/health", 200, "{}"),
            ("/status", 200, &report),
            ("/metrics/json", 200, r#"[{"test_state":2}]"#),
        ],
    );
    let (text, _) = checked(out, 0);
    assert!(text.contains(&format!("node={message}…)")));
    assert!(text.contains(&format!("state=FAILED, message=\"{message}\"")));
}
