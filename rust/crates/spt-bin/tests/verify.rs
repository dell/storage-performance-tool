#![cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{process::Command, time::timeout};

#[path = "../../spt-orchestrator/tests/support/sshd.rs"]
mod sshd;

const SPT: &str = env!("CARGO_BIN_EXE_spt");

fn verify(dir: &Path) -> Command {
    let mut command = Command::new(SPT);
    command
        .arg("verify")
        .env_clear()
        .current_dir(dir)
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .env("PATH", dir)
        .env("SPT_API_TOKEN", "private-marker")
        .kill_on_drop(true);
    command
}

fn stub(dir: &Path, script: &str) {
    let path = dir.join("ssh");
    fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

fn check(output: Output, expected: i32) -> String {
    for bytes in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(bytes).contains("private-marker"));
    }
    assert_eq!(output.status.code(), Some(expected), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

async fn run(cmd: &mut Command, expected: i32) -> String {
    check(
        timeout(Duration::from_secs(30), cmd.output())
            .await
            .unwrap()
            .unwrap(),
        expected,
    )
}

// Source archives lack the dirty-state evidence needed for self-staging.
// Exercise the refusal instead of waiting for a worker that must never start.
async fn refused_without_provenance(dir: &Path, cmd: &mut Command) -> bool {
    if spt_bin::build().status() == spt_build_info::RecordStatus::Complete {
        return false;
    }
    stub(dir, "echo contacted > contacted; exit 1");
    let output = timeout(Duration::from_secs(5), cmd.output())
        .await
        .unwrap()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("complete native controller build record")
    );
    assert!(check(output, 1).is_empty());
    let excessive = "x".repeat(17_000);
    assert!(
        run(
            verify(dir).args([
                "--test-hosts=first",
                "-e",
                "http://127.0.0.1",
                "--interfaces",
                &excessive
            ]),
            2
        )
        .await
        .is_empty()
    );
    assert!(!dir.join("contacted").exists());
    true
}

#[tokio::test]
async fn invalid_lists_and_options_fail_before_any_launch() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted > contacted; exit 1");
    for flags in [
        &["--test-hosts=first,private-marker:1"][..],
        &["--test-hosts=first,other@FIRST."],
        &["--test-hosts=first,localhost,127.0.0.1"],
        &["--test-hosts=first,localhost,LOCALHOST"],
        &["--test-hosts=first,127.0.0.1,user@LocalHost."],
        &["--test-hosts=first,[::1],localhost."],
        &["--test-hosts=first", "--min-hosts=2"],
        &["--test-hosts=first", "--min-hosts=-1"],
        &["--test-hosts=first", "--cgroup-slice=bad\nprivate-marker"],
        &[
            "--test-hosts=first",
            "--worker-stage-dir=/tmp/../private-marker",
        ],
        &["--test-hosts=first", "--ssh-config=relative"],
        &["--test-hosts=first", "--use-rdma"],
        &["--test-hosts=first", "--rdma-pool-budget=0"],
        &["--test-hosts=first", "--capacity", "--object-size=1MiB"],
        &[
            "--test-hosts=first",
            "--capacity",
            "--interfaces=lo",
            "--endpoints=http://127.0.0.1",
            "--object-size=1,5MiB",
        ],
        &[
            "--test-hosts=first",
            "--capacity",
            "--object-size=4MiB-1MiB",
        ],
        &["--test-hosts=first", "--rdma-pool-shortfall=ignore"],
        &["--test-hosts=first", "--interfaces=auto"],
        &[
            "--test-hosts=first",
            "--interfaces=none",
            "-e",
            "http://127.0.0.1",
        ],
        &["--test-hosts=first", "--host-interfaces=absent=none"],
        &[
            "--test-hosts=first",
            "--host-interfaces=first=none",
            "--host-interfaces=user@FIRST=none",
        ],
        &[
            "--test-hosts=first",
            "--interfaces=auto,lo",
            "-e",
            "http://127.0.0.1",
        ],
        &[
            "--test-hosts=first",
            "--interfaces=lo",
            "-e",
            "http://user:private-marker@127.0.0.1",
        ],
        &["--test-hosts=first", "--force-cleanup"],
    ] {
        assert!(run(verify(dir).args(flags), 2).await.is_empty());
    }
    for key in ["SPT_INTERFACES", "SPT_HOST_INTERFACES", "SPT_RDMA"] {
        assert!(
            run(verify(dir).env("HOSTS", "first").env(key, "1"), 2)
                .await
                .is_empty()
        );
    }
    assert!(
        run(verify(dir).env("THREADS", "bad").env("HOSTS", "first"), 2)
            .await
            .is_empty()
    );
    assert!(!dir.join("contacted").exists());
}

#[tokio::test]
async fn local_verification_needs_no_ssh_and_creates_no_results() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, &mut verify(dir)).await {
        return;
    }
    let output = run(&mut verify(dir), 0).await;
    assert!(output.contains("[local] 127.0.0.1: PASS (current executable)"));
    assert!(output.contains("NIC lo "));
    assert!(!output.contains("Endpoint "));
    let paths = run(
        verify(dir)
            .env(
                "S3_ENDPOINTS",
                "http://127.0.0.010:9000,http://127.0.0.1:9001",
            )
            .env("SPT_INTERFACES", "auto")
            .env("SPT_HOST_INTERFACES", "localhost=127.0.0.01")
            .env("THREADS", "bad")
            .arg("-t3"),
        0,
    )
    .await;
    assert!(paths.contains("Endpoint 127.0.0.010:9000  IPv4 127.0.0.10"));
    assert!(paths.contains("Selected lo  source 127.0.0.1  permits 3"));
    assert_eq!(paths.matches("Path lo ->").count(), 2);
    let from_env = run(
        verify(dir)
            .env("THREADS", "8")
            .env("SPT_HOST_INTERFACES", ";\r\n localhost=lo ;;")
            .env("S3_ENDPOINTS", "http://127.0.0.1:9000"),
        0,
    )
    .await;
    assert!(from_env.contains("Selected lo  source 127.0.0.1  permits 8"));
    let cleared = run(
        verify(dir)
            .env("SPT_INTERFACES", "auto")
            .args(["--interfaces", ""]),
        0,
    )
    .await;
    assert!(cleared.contains("NIC lo ") && !cleared.contains("Endpoint "));
    let refusal = run(
        verify(dir).args(["--interfaces=absent_nic_test", "-e", "http://127.0.0.1"]),
        1,
    )
    .await;
    assert!(refusal.contains("FAIL entry_unresolved"));
    let alias = run(verify(dir).arg("--test-hosts=user@LocalHost."), 0).await;
    assert!(alias.contains("[local] user@LocalHost.: PASS"));
    assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
}

#[tokio::test]
async fn host_precedence_order_minimum_and_sanitized_failures() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo private-marker >&2; exit 255");
    fs::write(dir.join(".env"), "HOSTS=first\n").unwrap();
    if refused_without_provenance(dir, &mut verify(dir)).await {
        return;
    }
    let failed = run(&mut verify(dir), 1).await;
    assert!(failed.contains("[ssh] first: FAIL (check SSH connectivity"));
    assert!(failed.contains("0/1 passed, 1 required"));
    assert!(!failed.contains("[local]"));
    let mixed = run(
        verify(dir)
            .env("HOSTS", "second,localhost")
            .arg("--min-hosts=1"),
        0,
    )
    .await;
    assert!(
        mixed.find("[ssh] second: FAIL").unwrap() < mixed.find("[local] localhost: PASS").unwrap()
    );
    assert!(mixed.contains("1/2 passed, 1 required"));
    let username = run(verify(dir).arg("--test-hosts=_@fixture"), 1).await;
    assert!(username.contains("[ssh] _@fixture: FAIL (check SSH connectivity"));
    let overridden = run(
        verify(dir)
            .env("HOSTS", "localhost")
            .arg("--test-hosts=a,b,c,d,e"),
        1,
    )
    .await;
    assert!(overridden.contains("0/5 passed, 5 required"));
    assert_eq!(overridden.matches("[ssh]").count(), 5);
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[tokio::test]
async fn interruption_stops_the_owned_ssh_group_and_removes_the_image() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, verify(dir).arg("--test-hosts=fixture")).await {
        return;
    }
    stub(dir, "echo $$ > pid; exec /bin/sleep 60");
    let mut child = verify(dir)
        .arg("--test-hosts=fixture")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = timeout(Duration::from_secs(15), async {
        loop {
            if let Some(pid) = fs::read_to_string(dir.join("pid"))
                .ok()
                .and_then(|s| s.trim().parse::<u32>().ok())
            {
                break pid;
            }
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    use rustix::process::{Pid, Signal, kill_process};
    kill_process(
        Pid::from_raw(child.id().unwrap() as i32).unwrap(),
        Signal::TERM,
    )
    .unwrap();
    let output = timeout(Duration::from_secs(5), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("interrupted"));
    assert!(check(output, 1).is_empty());
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert_eq!(fs::read_dir(dir).unwrap().count(), 2);
}

#[tokio::test]
#[ignore = "isolated Linux OpenSSH server, ssh-keygen and SFTP"]
async fn loopback_verify_uploads_and_reuses_workers() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, verify(dir).arg("--test-hosts=fixture,localhost")).await {
        return;
    }
    let (mut server, port) = sshd::server(dir, true).await;
    sshd::pin(dir, port);
    let config = dir.join("config");
    let settings = fs::read_to_string(&config)
        .unwrap()
        .replace("Host fixture\n", "Host fixture second\n");
    fs::write(&config, settings).unwrap();
    let stage = dir.join("worker uploads");
    fs::create_dir(&stage).unwrap();
    let command = |hosts: &str| {
        let mut cmd = verify(dir);
        cmd.env("PATH", "/usr/bin:/bin")
            .args(["--test-hosts", hosts, "--ssh-config"])
            .arg(&config)
            .arg("--worker-stage-dir")
            .arg(&stage);
        cmd
    };
    let output = run(&mut command("fixture"), 0).await;
    assert!(output.contains("[ssh] fixture: PASS (uploaded)"));
    assert!(!output.contains("[local]"));
    let split = run(
        command("second,fixture").args([
            "--capacity",
            "--object-size=1MiB",
            "--interfaces=127.0.0.1",
            "--host-interfaces=second=none",
            "--slice-endpoints",
            "-e",
            "http://127.0.0.1:9000,http://127.0.0.1:9001",
        ]),
        0,
    )
    .await;
    assert_eq!(split.matches("NIC lo ").count(), 2);
    assert_eq!(split.matches("Memory (bytes)").count(), 2);
    assert_eq!(split.matches("Pool demand (bytes)").count(), 1);
    assert!(!split.contains(":9000"));
    assert!(split.contains("Path lo -> 127.0.0.1:9001"));
    let output = run(&mut command("second,fixture"), 0).await;
    assert_eq!(output.matches("PASS (uploaded)").count(), 2);
    assert_eq!(fs::read_dir(&stage).unwrap().count(), 0);
    std::os::unix::fs::symlink(SPT, dir.join("bin/spt")).unwrap();
    let output = run(&mut command("fixture,localhost"), 0).await;
    assert!(output.contains("[ssh] fixture: PASS (preinstalled)"));
    assert!(output.contains("[local] localhost: PASS"));
    server.kill().await.unwrap();
}

fn workload(dir: &Path, hosts: &str, output: &str) -> Command {
    let mut command = Command::new(SPT);
    command
        .env_clear()
        .current_dir(dir)
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .env("PATH", dir)
        .env("S3_SECRET_KEY", "private-marker")
        .args([
            "run",
            "--headless",
            "--test-hosts",
            hosts,
            "--log-dir",
            output,
        ])
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn generated_steps_fail_before_launch_or_display() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted >> contacted; exit 1");
    for (hosts, minimum) in [("first", "0"), ("first,localhost", "1")] {
        for setting in ["load.op.wait.limit=90000", "storage.driver.threads=257"] {
            let mut command = workload(dir, hosts, "invalid");
            command.args([
                "mock",
                "-n",
                "10",
                "--min-hosts",
                minimum,
                "--engine-override",
                setting,
            ]);
            assert!(run(&mut command, 2).await.is_empty());
            assert!(!dir.join("contacted").exists());
            assert!(!dir.join("invalid").exists());
        }
    }
}

#[tokio::test]
async fn flexible_fleets_are_planned_before_any_host_is_contacted() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted >> contacted; exit 1");
    if refused_without_provenance(dir, workload(dir, "first", "archive").arg("mock")).await {
        return;
    }
    let s3 = |endpoints: &str, name: &str| {
        let mut command = workload(dir, "first,second", name);
        command.args(["write", "-n", "4", "--min-hosts=1", "--slice-endpoints"]);
        command.args(["-e", endpoints, "-b", "bucket", "--interfaces=lo"]);
        command.args(["--access-key=a", "--secret-key=b"]);
        command
    };
    // Every sliced endpoint is checked, including one that only the second
    // host would use.
    let mut command = s3("http://127.0.0.1:9000,http://[::1]:9001", "invalid");
    let output = command.output().await.unwrap();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("IPv4"));
    let engine = |hosts: &str, minimum: &str, flags: &[&str]| {
        let mut command = Command::new(SPT);
        command
            .env_clear()
            .current_dir(dir)
            .env("HOME", dir)
            .env("PATH", dir)
            .kill_on_drop(true)
            .args(["engine", "--test-hosts", hosts, "--min-hosts", minimum])
            .args(["--storage-driver-type=s3", "--load-op-limit-count=4"])
            .args(["--load-step-id=s", "--item-output-path=bucket"])
            .args(["--storage-auth-uid=a", "--storage-auth-secret=b"])
            .args(flags);
        command
    };
    let unknown = "--storage-net-nodeInterfaces-third=none";
    run(&mut engine("first,second", "1", &[unknown]), 2).await;
    let two = "--storage-net-node-addrs=127.0.0.1:9000,127.0.0.1:9001";
    let sliced = ["--storage-net-node-slice=true", two];
    let ends = [
        two,
        "--storage-net-interfaces=lo",
        "--storage-net-nodeInterfaces-second=none",
    ];
    // No selection of the required size can run these.
    run(&mut engine("first,second,third", "3", &sliced), 2).await;
    run(&mut engine("first,second,third", "3", &ends), 2).await;
    // A setting that no host can run, with many different selections.
    let names: Vec<_> = (0..12).map(|i| format!("h{i}")).collect();
    let own: Vec<_> = (0..12)
        .map(|i| format!("--storage-net-nodeInterfaces-h{i}=nic{i}"))
        .skip(1)
        .collect();
    let mut flags: Vec<_> = own.iter().map(String::as_str).collect();
    flags.extend([
        "--storage-net-node-addrs=127.0.0.1:9000",
        "--storage-driver-threads=257",
    ]);
    run(&mut engine(&names.join(","), "2", &flags), 2).await;
    // Every host would create the same names.
    let seed = ["--item-naming-seed=7"];
    run(&mut engine("first,second,third", "2", &seed), 2).await;
    assert!(!dir.join("contacted").exists());
    // These settings describe the whole fleet and used to be refused
    // because the check saw one host only.
    let own = [
        "--storage-net-interfaces=lo",
        "--storage-net-node-addrs=127.0.0.1:9000",
        "--storage-net-nodeInterfaces-second=lo",
    ];
    let files = [sliced[0], sliced[1], "--item-output-file=created.csv"];
    let drawn = ["--item-naming-seed=%{rnd.nextInt(2)}"];
    let mut contacts = 0;
    for (hosts, minimum, flags) in [
        ("first,second", "1", &sliced[..]),
        ("first,second", "1", &own),
        // One host cannot repeat a name. The admitted hosts draw their own
        // seeds, so what the check drew never decides.
        ("first,second,third", "1", &seed),
        ("first,second,third", "2", &drawn),
        ("first,second,third", "2", &drawn),
        ("first,second,third", "2", &drawn),
        ("first,second,third", "2", &drawn),
        // Two of three hosts can take one endpoint each. The files stay with
        // the controller.
        ("first,second,third", "2", &sliced),
        ("first,second,third", "2", &files),
        // Without a NIC Set, the second host cannot use two endpoints.
        ("first,second,third", "2", &ends),
    ] {
        run(&mut engine(hosts, minimum, flags), 1).await;
        contacts += hosts.split(',').count();
        let contacted = fs::read_to_string(dir.join("contacted")).unwrap();
        assert_eq!(contacted.lines().count(), contacts, "{hosts} {flags:?}");
    }
}

#[tokio::test]
async fn only_admitted_hosts_receive_work_and_run_requires_its_minimum() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted >> contacted; exit 1");
    let run_mock = |hosts: &str, name: &str| {
        let mut command = workload(dir, hosts, name);
        command.args(["mock", "-n", "7"]);
        command
    };
    run(&mut run_mock("first,first", "bad"), 2).await;
    assert!(!dir.join("contacted").exists());
    if refused_without_provenance(dir, &mut run_mock("first", "incomplete")).await {
        return;
    }
    run(&mut run_mock("first,localhost", "failed"), 1).await;
    assert!(!dir.join("failed").exists());
    run(
        run_mock("first,localhost", "passed").arg("--min-hosts=1"),
        0,
    )
    .await;
    let step = fs::read_dir(dir.join("passed/log"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let custody: serde_json::Value =
        serde_json::from_slice(&fs::read(step.join("custody.json")).unwrap()).unwrap();
    assert_eq!(custody["accepted"], 7);
    assert!(step.join("custody.node-000.json").exists());
    assert!(!step.join("custody.node-001.json").exists());
    fs::write(
        dir.join("extra.js"),
        r#"Load.config({"load-step-node-addrs":["second"],"load-op-limit-count":1}).run();"#,
    )
    .unwrap();
    run(
        workload(dir, "first,localhost", "script").args([
            "--min-hosts=1",
            "--scenario",
            "extra.js",
        ]),
        1,
    )
    .await;
    assert!(!dir.join("script").exists());
    assert_eq!(
        fs::read_to_string(dir.join("contacted"))
            .unwrap()
            .lines()
            .count(),
        3
    );
}

#[tokio::test]
#[ignore = "isolated Linux OpenSSH server, ssh-keygen and SFTP"]
async fn loopback_distributed_workloads_reuse_admitted_sessions() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, workload(dir, "fixture", "archive").arg("mock")).await {
        return;
    }
    let (mut server, port) = sshd::server(dir, true).await;
    sshd::pin(dir, port);
    let config = dir.join("config");
    let settings = fs::read_to_string(&config)
        .unwrap()
        .replace("Host fixture\n", "Host fixture second\n");
    fs::write(&config, settings).unwrap();
    let stage = dir.join("uploads");
    fs::create_dir(&stage).unwrap();
    let command = |hosts: &str, output: &str| {
        let mut cmd = workload(dir, hosts, output);
        cmd.env("PATH", "/usr/bin:/bin")
            .arg("--ssh-config")
            .arg(&config)
            .arg("--worker-stage-dir")
            .arg(&stage);
        cmd
    };
    run(command("fixture", "one").args(["mock", "-n", "3"]), 0).await;
    assert_eq!(fs::read_dir(&stage).unwrap().count(), 0);
    std::os::unix::fs::symlink(SPT, dir.join("bin/spt")).unwrap();
    fs::write(
        dir.join("handoff.js"),
        include_str!("../../../tests/differential/fixtures/handoff.js"),
    )
    .unwrap();
    run(
        command("fixture,localhost,second", "many").args([
            "--scenario",
            "handoff.js",
            "--engine-override",
            "storage.driver.type=dummy-mock",
        ]),
        0,
    )
    .await;
    for id in ["diff-seed", "diff-read"] {
        let step = dir.join("many/log").join(id);
        let read = |i: usize| {
            let file = fs::File::open(step.join(format!("custody.node-{i:03}.json"))).unwrap();
            let row: serde_json::Value = serde_json::from_reader(file).unwrap();
            row["accepted"].as_u64().unwrap()
        };
        assert_eq!([read(0), read(1), read(2)], [2, 2, 1]);
    }
    let items = fs::read_to_string(dir.join("many/log/diff-seed/items.csv")).unwrap();
    assert_eq!(items.lines().count(), 5);
    assert_eq!(fs::read_dir(&stage).unwrap().count(), 0);
    server.kill().await.unwrap();
}

#[tokio::test]
async fn standalone_worker_options_require_an_explicit_host_list() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    stub(dir, "echo contacted > contacted; exit 1");
    fs::write(dir.join(".env"), "HOSTS=from-profile\n").unwrap();
    for command in ["node", "engine"] {
        for flags in [
            &["--min-hosts=1"][..],
            &["--ssh-config=/no-such-config"],
            &["--worker-stage-dir=/tmp"],
            &["--test-hosts="],
            &["--test-hosts=   "],
            &["--test-hosts=first", "--min-hosts=2"],
            &["--test-hosts=first", "--cgroup-slice=bad.private-marker"],
            &[
                "--spt-check-scope",
                "--test-hosts=first",
                "--cgroup-slice=bench.slice",
            ],
        ] {
            let mut cmd = Command::new(SPT);
            cmd.env_clear()
                .current_dir(dir)
                .env("HOME", dir)
                .env("HOSTS", "from-environment")
                .env("PATH", dir)
                .kill_on_drop(true)
                .arg(command)
                .args(flags);
            assert!(run(&mut cmd, 2).await.is_empty());
        }
    }
    assert!(!dir.join("contacted").exists());
    assert!(!dir.join("results").exists());
}

#[tokio::test]
async fn capacity_checks_the_worker_and_sizes_inputs_only_on_the_controller() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    if refused_without_provenance(dir, &mut verify(dir)).await {
        return;
    }
    let output = run(verify(dir).arg("--capacity"), 0).await;
    let inventory = run(
        verify(dir)
            .env("SPT_INTERFACES", "lo")
            .arg("--host-interfaces=localhost=none"),
        0,
    )
    .await;
    assert!(inventory.contains("NIC lo ") && !inventory.contains("Selected lo"));
    assert!(output.contains("Memory (bytes)") && !output.contains("Pool demand"));
    let args = [
        "--capacity",
        "--interfaces=lo",
        "-e",
        "http://127.0.0.1:9000",
        "-t4",
        "--rdma-pool-budget=1MiB",
    ];
    let sizing = || {
        let mut cmd = verify(dir);
        cmd.args(args);
        cmd
    };
    let output = run(
        verify(dir).args([
            "--test-hosts=localhost",
            "--host-interfaces=localhost=none",
            "--capacity",
            "--rdma-pool-budget=1EiB",
        ]),
        0,
    )
    .await;
    assert!(output.contains("Memory (bytes)") && !output.contains("Pool demand"));
    let output = run(verify(dir).arg("--rdma-pool-budget=1EiB"), 1).await;
    assert!(output.contains("non-pool reserve"));
    for range in ["0-4MiB", "1MiB-4MiB,2"] {
        let output = run(sizing().args(["--object-size", range]), 1).await;
        assert!(output.contains("required budget 16777216"), "{output}");
    }
    // A wrong threshold is an error even when there is nothing to size.
    run(sizing().arg("--rdma-threshold=bogus"), 2).await;
    run(sizing().arg("--rdma-threshold=0"), 0).await;
    let output = run(sizing().arg("--object-size=512KiB"), 0).await;
    assert!(output.contains("Step create  planned 0"));
    let output = run(
        sizing().args(["--object-size=512KiB", "--rdma-threshold=0"]),
        1,
    )
    .await;
    assert!(output.contains("required budget 4194304"), "{output}");
    let output = run(sizing().arg("--object-size=4MiB"), 1).await;
    assert!(output.contains("required budget 16777216"), "{output}");
    assert!(output.contains("FAIL pool shortfall for create on lo"));
    assert!(output.contains("FAIL pool shortfall for create on process"));
    let output = run(
        sizing().args(["--object-size=4MiB", "--rdma-pool-shortfall=warn"]),
        0,
    )
    .await;
    assert!(output.contains("WARNING pool shortfall"));
    assert!(output.contains("pool budget 1048576"));
    let output = run(sizing().args(["--object-size=4KiB", "--workload=read"]), 0).await;
    assert!(output.contains("Step seed  planned 0"));
    assert!(output.contains("Step read  planned 0"));
    fs::write(dir.join("private-marker"), "key,0,4194304,0/0\n").unwrap();
    let output = run(
        sizing().args(["--items-file=private-marker", "--workload=read"]),
        1,
    )
    .await;
    assert!(output.contains("Step read  planned 16777216") && !output.contains("Step seed"));
    fs::write(dir.join("private-marker"), "private-marker,0,bad,0/0\n").unwrap();
    let output = run(
        sizing().args([
            "--read-items-file=private-marker",
            "--workload=mixed",
            "--object-size=4MiB",
        ]),
        1,
    )
    .await;
    assert!(output.contains("WARNING unknown demand"));
    assert!(output.contains("Step mixed  planned 16777216  pre-warm 0"));
    // A run without buffer reuse registers as much, but nothing up front.
    let output = run(
        sizing().args(["--rdma-buffer-pool=false", "--object-size=4MiB"]),
        1,
    )
    .await;
    assert!(output.contains("Step create  planned 16777216  pre-warm 0"));
    // The preview applies the environment that the run would read.
    let output = run(
        sizing()
            .args(["--object-size=4KiB", "--rdma-pool-shortfall=warn"])
            .env("RDMA_THRESHOLD_BYTES", "0"),
        0,
    )
    .await;
    assert!(output.contains("Step create  planned 4194304"));
    let output = run(
        verify(dir).args([
            "--rdma-pool-budget=1EiB",
            "--rdma-pool-shortfall=warn",
            "--interfaces=lo",
            "-e",
            "http://127.0.0.1",
        ]),
        1,
    )
    .await;
    assert!(output.contains("non-pool reserve"));
}
