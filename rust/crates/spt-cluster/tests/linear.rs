use serde_json::{Value, json};
use spt_bin::Scenario;
use spt_cluster::LinearPlan;
use spt_config::Config;
use std::{
    fs,
    sync::{Arc, atomic::AtomicBool},
};

fn config(flags: &[&str]) -> Config {
    let mut config = Config::load().unwrap();
    config
        .apply_args(&flags.iter().map(|s| s.to_string()).collect::<Vec<_>>())
        .unwrap();
    config
}

#[test]
fn java_linear_slices() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../test-fixtures/native-config/slices.json"
    ))
    .unwrap();
    for case in cases {
        let flags = case["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap())
            .collect::<Vec<_>>();
        let base = config(&flags);
        let before = base.redacted();
        let plan = LinearPlan::new(&base);
        if case["error"] == true {
            assert!(plan.is_err());
            continue;
        }
        let plan = plan.unwrap();
        for (key, expected) in case["expect"].as_object().unwrap() {
            assert_eq!(
                expected.as_array().unwrap().len(),
                plan.participants().len()
            );
            for (index, value) in expected.as_array().unwrap().iter().enumerate() {
                let slice = plan.slice(index).unwrap();
                let tree = slice.values();
                assert_eq!(tree["load"]["step"]["node"]["addrs"], json!([]));
                assert_eq!(tree["storage"]["net"]["nodeInterfaces"], json!({}));
                let actual = tree.pointer(key).unwrap();
                if key == "/load/step/limit/size" {
                    // The native 'any' setter retains its text representation.
                    assert_eq!(actual.as_str(), Some(value.to_string().as_str()));
                } else {
                    assert_eq!(actual, value, "{} {key} {index}", case["name"]);
                }
            }
        }
        assert_eq!(base.redacted(), before);
    }
}

#[test]
fn default_step_and_single_participant_preserve_identity() {
    let base = config(&[
        "--storage-auth-secret=synthetic-value",
        "--item-naming-seed=25",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    assert_eq!(plan.participants(), ["entry"]);
    let slice = plan.slice(0).unwrap();
    assert_eq!(
        slice.values()["item"]["naming"],
        base.values()["item"]["naming"]
    );
    assert_eq!(
        slice.values()["storage"]["auth"],
        base.values()["storage"]["auth"]
    );
    assert!(!slice.redacted().to_string().contains("synthetic-value"));
    assert!(plan.slice(1).is_err());
}

#[test]
fn normalizes_ports_and_groups_endpoints_in_order() {
    let base = config(&[
        "--load-step-node-port=3000",
        "--load-step-node-addrs=ONE,two:7777,three",
        "--storage-net-interfaces=eth0",
        "--storage-net-nodeInterfaces-one=none",
        "--storage-net-nodeInterfaces-two:7777=auto",
        "--storage-net-node-slice=true",
        "--storage-net-node-addrs=a,b,c,d,e,f",
        "--load-op-limit-fail-count=0",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    assert_eq!(
        plan.participants(),
        ["entry", "one:3000", "two:7777", "three:3000"]
    );
    for (i, interfaces) in [json!(["eth0"]), json!([]), json!(["auto"]), json!(["eth0"])]
        .iter()
        .enumerate()
    {
        let slice = plan.slice(i).unwrap();
        let net = &slice.values()["storage"]["net"];
        assert_eq!(&net["interfaces"], interfaces);
        assert_eq!(
            net["node"]["addrs"],
            if i < 2 {
                json!(["a", "b", "c"])
            } else {
                json!(["d", "e", "f"])
            }
        );
        assert_eq!(slice.values()["load"]["op"]["limit"]["fail"]["count"], 0);
    }
}

#[test]
fn rejects_ambiguous_or_unsafe_inputs_without_echoing_values() {
    for flags in [
        vec!["--load-step-node-addrs=one:0"],
        vec!["--load-step-node-addrs=one,ONE:1099"],
        vec!["--load-step-node-addrs=one,two:65536"],
        vec!["--load-step-node-addrs=one,,two"],
        vec!["--load-step-node-addrs=http://synthetic"],
        vec!["--load-step-node-port=-1"],
        vec!["--storage-net-nodeInterfaces-synthetic=eth0"],
        vec![
            "--storage-net-nodeInterfaces-one=none",
            "--storage-net-nodeInterfaces-one:1099=eth0",
        ],
        vec!["--storage-net-nodeInterfaces-one=auto,eth0"],
        vec!["--storage-net-nodeInterfaces-one=none,eth0"],
        vec!["--storage-net-nodeInterfaces-entry=eth0,"],
        vec!["--storage-net-interfaces=eth0,eth0"],
        vec!["--storage-net-interfaces=none"],
        vec!["--storage-net-interfaces=AUTO"],
        vec!["--storage-net-interfaces=::1"],
        vec![
            "--storage-integrity-mode=metadata",
            "--storage-integrity-output-requireExactCount=true",
            "--load-op-limit-count=1",
            "--storage-net-nodeInterfaces-two=none,eth0",
        ],
        vec!["--storage-integrity-output-requireExactCount=true"],
        vec!["--load-op-limit-fail-count=4"],
        vec!["--load-step-limit-size=1B"],
        vec!["--load-step-limit-size=bad"],
        vec!["--load-op-limit-count=-1"],
        vec!["--load-op-limit-rate=-1"],
        vec!["--load-op-limit-rate=5e-324"],
        vec!["--item-naming-type=serial", "--item-naming-step=2147483647"],
        vec!["--item-naming-type=serial", "--item-naming-step=0"],
        vec!["--load-op-delete-standalone=true"],
    ] {
        let mut base = config(&["--load-step-node-addrs=one,two"]);
        base.apply_args(&flags.iter().map(|s| s.to_string()).collect::<Vec<_>>())
            .unwrap();
        let Err(error) = LinearPlan::new(&base) else {
            panic!("accepted {flags:?}")
        };
        assert!(!error.contains("synthetic"));
    }
}

#[test]
fn three_real_mock_steps_conserve_count_and_distinct_serial_names() {
    let home = tempfile::tempdir().unwrap();
    let base = config(&[
        "--load-step-node-addrs=one,two",
        "--storage-driver-type=dummy-mock",
        "--storage-driver-limit-concurrency=1",
        "--load-step-id=work",
        "--run-id=73",
        "--item-naming-type=serial",
        "--item-naming-seed=7",
        "--item-naming-radix=10",
        "--item-data-size=1KiB",
        "--load-op-limit-count=10",
        "--load-step-limit-time=60s",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    let mut names = Vec::new();
    for (i, share) in [4, 4, 2].into_iter().enumerate() {
        let mut slice = plan.slice(i).unwrap();
        let root = home.path().join(i.to_string());
        let dir = root.join("log/work");
        slice
            .merge(&json!({"item-output-file":dir.join("items.csv")}))
            .unwrap();
        assert_eq!(slice.values()["load"]["step"]["limit"]["time"], "60s");
        assert_eq!(
            slice.values()["storage"]["driver"]["limit"]["concurrency"],
            1
        );
        let scenario = Scenario {
            base: slice,
            home: root,
            trusted: true,
            cancel: Arc::new(AtomicBool::new(false)),
            publish: Arc::new(|_| {}),
        };
        scenario.step("Load", &json!({})).unwrap();
        let custody: Value =
            serde_json::from_slice(&fs::read(dir.join("custody.json")).unwrap()).unwrap();
        assert_eq!(custody["terminally_reconciled"], true);
        assert_eq!(custody["accepted"], share);
        for row in fs::read_to_string(dir.join("items.csv")).unwrap().lines() {
            names.push(row.split(',').next().unwrap().parse::<u64>().unwrap());
        }
    }
    names.sort_unstable();
    assert_eq!(names, [10, 11, 12, 13, 14, 15, 16, 17, 19, 20]);
}

#[test]
fn disabled_interfaces_and_serial_seed_wrap() {
    let base = config(&[
        "--load-step-node-addrs=one",
        "--storage-net-interfaces=",
        "--item-naming-type=serial",
        "--item-naming-seed=9223372036854775807",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    let worker = plan.slice(1).unwrap();
    assert_eq!(worker.values()["storage"]["net"]["interfaces"], json!([]));
    assert_eq!(
        worker.for_step().unwrap().values()["item"]["naming"]["seed"],
        i64::MIN
    );
}
