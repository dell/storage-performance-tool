use serde_json::json;
use spt_bin::{Scenario, StepError};
use spt_config::Config;
use std::{
    fs,
    net::TcpListener,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[test]
fn generated_shard_cannot_supply_an_s3_bucket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    for fleet in [false, true] {
        if fleet
            && !cfg!(all(
                target_os = "linux",
                any(target_arch = "x86_64", target_arch = "aarch64")
            ))
        {
            continue;
        }
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("work.js"), "CreateLoad.run();").unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_spt"));
        command
            .current_dir(root.path())
            .env_clear()
            .env("HOME", root.path())
            .env("S3_SECRET_KEY", "test-fixture")
            .args([
                "engine",
                "--storage-driver-type=s3",
                "--storage-auth-uid=fixture",
                "--storage-net-node-addrs=127.0.0.1",
                "--item-output-path=",
                "--item-naming-shards=4",
                "--load-op-limit-count=6",
                "--load-op-type=create",
            ])
            .arg(format!(
                "--storage-net-node-port={}",
                listener.local_addr().unwrap().port()
            ));
        if fleet {
            command.arg("--test-hosts=localhost");
        } else {
            command.arg("--run-scenario=work.js");
        }
        let output = command.output().unwrap();
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && err.contains("missing target bucket"),
            "{err}"
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert!(!root.path().join("results/log").exists());
    }
}

#[test]
fn rejects_invalid_direct_options_before_binding_or_persisting() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();
    for option in [
        "--load-step-limit-size=0.1B",
        "--load-step-limit-size=4Q",
        "--item-data-size=-1",
        "--storage-driver-limit-concurrency=0",
        "--storage-driver-threads=257",
        "--load-op-wait-limit=86401",
        "--output-metrics-quantiles=1.1",
        "--output-metrics-threshold=0.5",
    ] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spt"));
        command
            .current_dir(root.path())
            .env_remove("SPT_LOG_DIR")
            .args([
                "engine",
                "--storage-driver-type=s3",
                "--load-op-limit-count=3",
                "--item-output-file=inventory.csv",
                "--item-output-path=/bucket",
                "--storage-net-node-addrs=127.0.0.1",
                option,
            ])
            .arg(format!("--storage-net-node-port={port}"));
        // Invalid options win even over an occupied metrics listener.
        let result = command.arg(format!("--api-port={port}")).output().unwrap();
        assert_eq!(
            result.status.code(),
            Some(2),
            "{option}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        if cfg!(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )) {
            let fleet = command.arg("--test-hosts=localhost").output().unwrap();
            assert_eq!(
                fleet.status.code(),
                Some(2),
                "{option}: {}",
                String::from_utf8_lossy(&fleet.stderr)
            );
        }
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn arguments_and_runtime_failures_have_distinct_codes() {
    let root = tempfile::tempdir().unwrap();
    fs::write(
        root.path().join("invalid.js"),
        r#"Load.config({"load-step-limit-size":"4Q","load-op-limit-count":1}).run();"#,
    )
    .unwrap();
    for (args, code) in [
        (&["engine", "--run-scenario=invalid.js"][..], 1),
        (&["engine", "--read", "--item-input-file=missing.csv"], 1),
        (
            &[
                "run",
                "mock",
                "-n",
                "1",
                "--engine-override",
                "load.step.limit.size=4Q",
            ],
            2,
        ),
        (
            &[
                "run",
                "mock",
                "-n",
                "1",
                "--engine-override",
                "load.op.wait.limit=90000",
            ],
            2,
        ),
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_spt"))
            .current_dir(root.path())
            .env("SPT_LOG_DIR", root.path())
            .args(args)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(code),
            "{args:?}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(!root.path().join("log").exists());
    }
}

#[test]
fn generated_names_must_fit_the_storage_and_the_items_file() {
    let root = tempfile::tempdir().unwrap();
    let list = root.path().join("pool.csv");
    std::fs::write(&list, "/bucket/a,0,1,0/0\n").unwrap();
    let mut base = Config::load().unwrap();
    base.merge(
        &json!({"storage-auth-uid":"user","storage-auth-secret":"none","storage-driver-type":"s3","storage-net-node-addrs":["127.0.0.1"],
        "load-op-limit-count":1000,"item-output-path":"/bucket"}),
    )
    .unwrap();
    let runner = Scenario {
        home: root.path().to_owned(),
        trusted: true,
        base,
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(|_| {}),
        allowed: None,
    };
    let refused = |class: &str, settings: serde_json::Value| {
        let result = runner.validate(class, &settings, &[]);
        result.err().map(StepError::message).unwrap_or_default()
    };
    // Twelve digits follow the prefix. A mixed step adds 14 characters of its own.
    let prefix = |n: usize| "k".repeat(n);
    let create = |prefix: String| refused("CreateLoad", json!({"item-naming-prefix":prefix}));
    assert_eq!(create(prefix(1012)), "");
    assert!(create(prefix(1013)).contains("up to 1025 bytes"));
    // Serial names are as short as the number of objects allows.
    let serial = |count: u64| {
        let settings = json!({"item-naming-prefix":prefix(1022),"item-naming-type":"serial","item-naming-seed":0,"load-op-limit-count":count});
        refused("CreateLoad", settings)
    };
    assert_eq!(serial(36 * 36 - 1), "");
    assert!(serial(36 * 36).contains("up to 1025 bytes"));
    // Without a limit, nobody knows their number.
    assert!(serial(0).contains("up to 1034 bytes"));
    let mixed = |prefix: String| {
        let settings = json!({"item-naming-prefix":prefix,"item-input-file":list});
        refused("MixedLoad", settings)
    };
    assert_eq!(mixed(prefix(998)), "");
    assert!(mixed(prefix(999)).contains("up to 1025 bytes"));
    for bad in ["a,b/", "a\n"] {
        assert!(mixed(bad.into()).contains("a comma or a line break"));
        assert_eq!(create(bad.into()), "");
        let listed =
            json!({"item-naming-prefix":bad,"item-output-file":root.path().join("new.csv")});
        assert!(refused("CreateLoad", listed).contains("a comma or a line break"));
    }
    // The mock leaves the destination out of its lists.
    let mock = json!({"storage-driver-type":"dummy-mock","item-output-path":"/a,b","item-output-file":root.path().join("new.csv")});
    assert_eq!(refused("CreateLoad", mock), "");
}

#[test]
fn only_the_last_driver_and_operation_count() {
    let root = tempfile::tempdir().unwrap();
    let runner = Scenario {
        home: root.path().to_owned(),
        trusted: true,
        base: Config::load().unwrap(),
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(|_| {}),
        allowed: None,
    };
    let [mock, retired] = ["dummy-mock", "swift"]
        .map(|driver| json!({"storage-driver-type":driver,"load-op-limit-count":1}));
    let resolve = |given: [&serde_json::Value; 2]| {
        let result = runner.resolve("CreateLoad", &given.map(Clone::clone), &[]);
        result.err().map(StepError::message).unwrap_or_default()
    };
    assert_eq!(resolve([&retired, &mock]), "");
    assert!(resolve([&mock, &retired]).contains("retired"));
    let script = |ops: [&str; 2]| {
        let given = ops.map(|op| format!(".config({{load:{{op:{{type:'{op}'}}}}}})"));
        runner.script(&format!("Load.config({mock}){}.run()", given.concat()))
    };
    script(["get", "create"]).unwrap();
    let refused = script(["create", "get"]).unwrap_err();
    assert!(refused.contains("load.op.type"), "{refused}");
    // The weights say what a mixed step does, but v5 checks the name as well.
    for (name, known) in [("UPDATE", true), ("stat", true), ("get", false)] {
        let settings =
            json!({"storage-driver-type":"dummy-mock","load-op-limit-count":1,"load-op-type":name});
        let result = runner.validate("MixedLoad", &settings, &[]);
        let refused = result.err().map(StepError::message).unwrap_or_default();
        assert_eq!(
            refused.contains("load.op.type must be one of"),
            !known,
            "{refused}"
        );
    }
}

#[test]
fn runner_checks_final_overlay_and_publishes_after_closing_files() {
    let root = tempfile::tempdir().unwrap();
    let step = root.path().join("log/in-process");
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let saved = snapshots.clone();
    let mut runner = Scenario {
        home: root.path().to_owned(),
        trusted: false,
        base: Config::load().unwrap(),
        cancel: Arc::new(AtomicBool::new(false)),
        publish: Arc::new(move |row| {
            if row["terminal"] == true {
                assert!(step.join("metrics.total.csv").is_file());
                assert!(step.join("custody.json").is_file());
            }
            saved.lock().unwrap().push(row);
        }),
        allowed: None,
    };
    for overlay in [
        json!({"item-output-file":"escape"}),
        json!({"storage-driver-type":"s3"}),
        json!({"load-step-limit-size":"0.1B"}),
        json!({"output-metrics-quantiles":[1.2]}),
    ] {
        assert!(matches!(
            runner.prepare("Load", &overlay),
            Err(StepError::Configuration(_))
        ));
    }
    // None of the lists of a mixed step may come from a file of the host.
    for file in ["item-input-file", "load-op-delete-input-file"] {
        let overlay = json!({(file):"/etc/hostname","load-op-limit-count":1,
            "load-op-weights-get":0,"load-op-weights-stat":0});
        let error = runner.prepare("MixedLoad", &overlay).err().unwrap();
        assert!(error.message().contains("without host files"), "{file}");
    }
    // As in v5, the last of its loads counts, and only the step has an ID and a time limit.
    let step = json!({"load-step-id":"mix","load-step-limit-time":"1m","load-op-weights-put":5});
    let last = json!({"load-step-id":"other","load-step-limit-time":"2m","load-op-limit-count":7});
    let loads = [
        json!({"load-op-weights-put":9,"load-op-weights-get":1}),
        last,
    ];
    let steps = std::slice::from_ref(&step);
    let config = runner.resolve("MixedLoad", steps, &loads).unwrap().config;
    let load = &config.values()["load"];
    assert_eq!(load["step"]["id"], "mix");
    assert_eq!(load["step"]["limit"]["time"], "1m");
    assert_eq!(load["op"]["limit"]["count"], 7);
    assert_eq!(
        (&load["op"]["weights"]["put"], &load["op"]["weights"]["get"]),
        (&json!(5), &json!(45))
    );
    let wrong = [json!({"load-op-weights-post":1}), json!({})];
    assert!(runner.resolve("MixedLoad", steps, &wrong).is_err());
    // The last one wins, in whatever form it names a setting.
    let given = [
        json!({"load-op-limit-count":5,"load-op-type":"read"}),
        json!({"load":{"op":{"type":"create","limit":{"count":4}}}}),
    ];
    for (given, count, op) in [
        ([&given[0], &given[1]], 4, "create"),
        ([&given[1], &given[0]], 5, "read"),
    ] {
        let given = given.map(Clone::clone);
        let config = runner.resolve("Load", &given, &[]).unwrap().config;
        let op_settings = &config.values()["load"]["op"];
        assert_eq!(op_settings["limit"]["count"], count);
        assert_eq!(op_settings["type"], op);
    }
    assert!(runner.script(r#"Load.config({"load-op-limit-count":3,"load-step-id":"denied","item-output-file":"escape"}).run()"#).is_err());
    assert!(!root.path().join("log").exists());
    assert!(snapshots.lock().unwrap().is_empty());
    runner
        .base
        .merge(
            &json!({"load-op-limit-count":3,"load-step-id":"in-process","item-data-size":"1.5KiB"}),
        )
        .unwrap();
    let prepared = runner.prepare("CreateLoad", &json!({})).unwrap();
    runner.cancel.store(true, Ordering::Relaxed);
    assert!(prepared.execute(&runner.cancel, &runner.publish).is_err());
    assert!(!root.path().join("log").exists());
    runner.cancel.store(false, Ordering::Relaxed);
    runner.step("CreateLoad", &json!({})).unwrap();
    let rows = snapshots.lock().unwrap();
    let row = rows.last().unwrap();
    assert_eq!(row["metrics_schema"], 5);
    assert_eq!(row["test_state"], 2);
    assert_eq!(row["state"], "COMPLETED");
    assert_eq!(row["operations"]["success_count"], 3);
    assert_eq!(row["bandwidth"]["bytes_total"], 4608);
}

#[test]
fn invalid_cleanup_cannot_leave_seed_objects_or_results() {
    let root = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    for workload in ["read", "write"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_spt"));
        command
            .current_dir(root.path())
            .env("S3_ACCESS_KEY", "fixture")
            .env("S3_SECRET_KEY", "fixture")
            .args([
                "run",
                workload,
                "--cleanup",
                "-n",
                "1",
                "--headless",
                "-b",
                "fixture",
                "-e",
                &endpoint,
                "--engine-override",
                "load.op.recycle.mode=true",
                "--engine-override",
                "storage.net.timeoutMilliSec=250",
                "--log-dir",
                "out",
            ]);
        if workload == "read" {
            command.args(["--seed-objects", "1", "--read-phase-pause-seconds", "1"]);
        }
        let result = command.output().unwrap();
        let err = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.status.code(), Some(2), "{workload}: {err}");
        assert!(err.contains("cleanup requires"), "{workload}: {err}");
        assert!(result.stdout.is_empty());
        assert!(!root.path().join("out").exists());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[test]
fn invalid_settings_win_over_missing_inventory_and_scripts_precede_binding() {
    let root = tempfile::tempdir().unwrap();
    fs::write(root.path().join("empty.csv"), "").unwrap();
    fs::write(root.path().join("syntax.js"), "Load.(").unwrap();
    fs::write(
        root.path().join("side.js"),
        "spt.exec(['echo', 'x'], {stdout:{to:'touched'}})",
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    for (args, code, message) in [
        (
            &["--read", "--item-input-file=empty.csv"][..],
            1,
            "empty item input",
        ),
        (
            &[
                "--read",
                "--item-input-file=missing.csv",
                "--load-op-wait-limit=90000",
            ],
            2,
            "invalid concurrency",
        ),
        (
            &[
                "--read",
                "--item-input-file=missing.csv",
                "--storage-driver-type=s3",
                "--storage-auth-version=99",
            ],
            2,
            "storage.auth",
        ),
        (&["--run-scenario=missing.js"], 1, "cannot open scenario"),
        (&["--run-scenario=bad.groovy"], 2, "Unsupported"),
        (&["--run-scenario=syntax.js"], 1, "syntax error"),
        (
            &[
                "--run-scenario=side.js",
                "--item-data-input-layer-size=0.1B",
            ],
            2,
            "layer.size",
        ),
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_spt"))
            .current_dir(root.path())
            .arg("engine")
            .arg(format!(
                "--api-port={}",
                listener.local_addr().unwrap().port()
            ))
            .args(["--log-dir", "out"])
            .args(args)
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&result.stderr);
        assert_eq!(result.status.code(), Some(code), "{args:?}: {err}");
        assert!(err.contains(message), "{args:?}: {err}");
        assert!(!root.path().join("out").exists());
    }
}
