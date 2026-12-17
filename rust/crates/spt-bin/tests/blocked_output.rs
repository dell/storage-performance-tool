//! A blocked consumer must not hold the control loop or process shutdown.
#![cfg(unix)]

use serde_json::Value;
use std::{
    fs,
    io::{self, Read},
    process::Command,
    thread,
    time::{Duration, Instant},
};

fn blocked_run(interrupt: bool, script: bool) {
    let home = tempfile::tempdir().unwrap();
    // Keep the pipe full throughout the run. Reading one byte confirms the
    // producer has started without leaving space for even one progress line.
    let (mut reader, writer) = io::pipe().unwrap();
    let mut fill = writer.try_clone().unwrap();
    let producer = thread::spawn(move || io::copy(&mut io::repeat(0), &mut fill));
    reader.read_exact(&mut [0]).unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_spt"));
    if script {
        fs::write(
            home.path().join("run.js"),
            r#"print("begin"); Load.config({"load-step-limit-time":"30s"}).run();"#,
        )
        .unwrap();
        cmd.args(["run", "--scenario", "run.js", "--headless"]);
    } else {
        cmd.args([
            "run",
            "mock",
            "--headless",
            "-t",
            "2",
            "-d",
            if interrupt { "30s" } else { "1s" },
        ]);
    }
    let mut child = cmd
        .current_dir(home.path())
        .env_clear()
        .env("HOME", home.path())
        .env("SPT_LOG_DIR", home.path())
        .stdout(writer.try_clone().unwrap())
        .stderr(writer)
        .spawn()
        .unwrap();
    let start = Instant::now();
    let mut signalled = false;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > Duration::from_secs(5) {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("native load or process exit blocked by unread output");
        }
        // Progress is published every 500 ms. Let the first write block.
        if interrupt && !signalled && start.elapsed() >= Duration::from_secs(1) {
            let status = Command::new("kill")
                .args(["-INT", &child.id().to_string()])
                .status()
                .unwrap();
            assert!(status.success());
            signalled = true;
        }
        thread::sleep(Duration::from_millis(10));
    };
    drop(reader);
    producer.join().unwrap().unwrap_err();
    assert_eq!(status.code(), Some(i32::from(interrupt)));
    let step = fs::read_dir(home.path().join("log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let record: Value =
        serde_json::from_slice(&fs::read(step.join("custody.json")).unwrap()).unwrap();
    assert_eq!(record["terminally_reconciled"], true);
    assert_eq!(
        record["stop"],
        if interrupt { "Cancelled" } else { "Deadline" }
    );
    assert!(record["accepted"].as_u64().unwrap() > 0);
    assert!(step.join("metrics.total.csv").is_file());
    assert!(step.join("result.xml").is_file());
}

#[test]
fn unread_pipe_cannot_extend_deadline() {
    blocked_run(false, false);
}

#[test]
fn unread_pipe_cannot_prevent_ctrl_c() {
    blocked_run(true, false);
}

#[test]
fn unread_script_diagnostics_cannot_prevent_ctrl_c() {
    blocked_run(true, true);
}
