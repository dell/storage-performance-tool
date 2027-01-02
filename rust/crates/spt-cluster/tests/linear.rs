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
            assert_eq!(
                plan.err(),
                Some("operation count is below the Engine Participant count")
            );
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
        "--load-step-id=work",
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
fn participants_number_the_tables_of_a_catalog_one_after_the_other() {
    let first = |flags: &[&str]| {
        let mut all = vec![
            "--load-step-id=seed",
            "--storage-driver-type=s3-tables",
            "--storage-s3tables-opMode=catalogSeed",
            "--storage-s3tables-namespaceCount=3",
            "--storage-s3tables-tablesPerNamespace=10",
            "--load-step-node-addrs=one,two",
        ];
        all.extend(flags);
        let base = config(&all);
        let plan = LinearPlan::new(&base).unwrap();
        let naming = |index| plan.slice(index).unwrap().values()["item"]["naming"].clone();
        (0..3).map(naming).collect::<Vec<_>>()
    };
    let seeds = |flags: &[&str]| {
        let naming = first(flags);
        let serial = |naming: &Value| naming["type"] == "serial" && naming["step"] == 1;
        assert!(naming.iter().all(serial), "{naming:?}");
        let seeds = naming.iter().map(|naming| naming["seed"].as_u64().unwrap());
        seeds.collect::<Vec<_>>()
    };
    assert_eq!(seeds(&["--load-op-limit-count=30"]), [0, 10, 20]);
    assert_eq!(seeds(&["--load-op-limit-count=8"]), [0, 3, 6]);
    // Without a count, each of them has an even part of all tables.
    assert_eq!(seeds(&["--load-op-limit-count=0"]), [0, 10, 20]);
    let after = ["--item-naming-type=serial", "--item-naming-seed=100"];
    assert_eq!(seeds(&after), [100, 110, 120]);
    // Only this kind of step has such numbers.
    for other in [
        "--storage-s3tables-opMode=tableCatalog",
        "--storage-driver-type=s3",
    ] {
        assert!(
            first(&[other])
                .iter()
                .all(|naming| naming["type"] == "random")
        );
    }
}

#[test]
fn rejects_ambiguous_or_unsafe_inputs_without_echoing_values() {
    let cases: &[(&[&str], &str)] = &[
        (
            &["--load-step-node-addrs=one:0"],
            "expected worker hostname",
        ),
        (&["--load-step-node-addrs=one:+80"], "invalid worker port"),
        (
            &["--load-step-node-addrs=one,ONE:1099"],
            "duplicate worker address",
        ),
        (
            &["--load-step-node-addrs=one,two:65536"],
            "invalid worker port",
        ),
        (
            &["--load-step-node-addrs=one,,two"],
            "expected worker hostname",
        ),
        (
            &["--load-step-node-addrs=http://synthetic"],
            "invalid worker port",
        ),
        (&["--load-step-node-port=-1"], "invalid load.step.node.port"),
        (
            &["--storage-net-nodeInterfaces-synthetic=eth0"],
            "unconfigured worker",
        ),
        (
            &[
                "--storage-net-nodeInterfaces-one=none",
                "--storage-net-nodeInterfaces-one:1099=eth0",
            ],
            "duplicate Host Override",
        ),
        (
            &["--storage-net-nodeInterfaces-one=auto,eth0"],
            "NIC Set entry",
        ),
        (
            &["--storage-net-nodeInterfaces-one=none,eth0"],
            "NIC Set entry",
        ),
        (
            &["--storage-net-nodeInterfaces-entry=eth0,"],
            "NIC Set entry",
        ),
        (&["--storage-net-interfaces=eth0,eth0"], "NIC Set entry"),
        (&["--storage-net-interfaces=none"], "NIC Set entry"),
        (&["--storage-net-interfaces=AUTO"], "NIC Set entry"),
        (&["--storage-net-interfaces=::1"], "NIC Set entry"),
        (
            &[
                "--storage-integrity-mode=metadata",
                "--storage-integrity-output-requireExactCount=true",
                "--load-op-limit-count=1",
                "--storage-net-nodeInterfaces-two=none,eth0",
            ],
            "NIC Set entry",
        ),
        (
            &["--storage-integrity-output-requireExactCount=true"],
            "metadata integrity mode",
        ),
        (&["--load-op-limit-fail-count=4"], "unbounded"),
        (&["--load-step-limit-size=1B"], "unbounded"),
        (&["--load-step-limit-size=bad"], "invalid step size"),
        (&["--load-op-limit-count=-1"], "invalid operation count"),
        (&["--load-op-limit-rate=-1"], "operation rate"),
        (&["--load-op-limit-rate=5e-324"], "operation rate"),
        (
            &["--item-naming-type=serial", "--item-naming-step=2147483647"],
            "serial stride",
        ),
        (
            &["--item-naming-type=serial", "--item-naming-step=0"],
            "serial stride",
        ),
    ];
    for &(flags, expected) in cases {
        let mut base = config(&["--load-step-id=work", "--load-step-node-addrs=one,two"]);
        base.apply_args(&flags.iter().map(|s| s.to_string()).collect::<Vec<_>>())
            .unwrap();
        let Err(error) = LinearPlan::new(&base) else {
            panic!("accepted {flags:?}")
        };
        assert!(error.contains(expected), "{flags:?}: {error}");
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
            allowed: None,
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
        "--load-step-id=work",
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

#[test]
fn a_count_gives_each_row_of_a_list_its_turn() {
    let shares = |more: &[&str]| {
        let args = [
            "--load-step-id=work",
            "--load-step-node-addrs=one,two",
            "--load-op-limit-count=10",
        ];
        let base = config(&[&args, more].concat());
        let plan = LinearPlan::new(&base).unwrap();
        let count = |i| plan.slice(i).unwrap().values()["load"]["op"]["limit"]["count"].clone();
        (0..3).map(count).collect::<Vec<_>>()
    };
    let recycle = "--load-op-recycle-mode=true";
    for input in ["--item-input-file=a.csv", "--item-input-path=/bucket"] {
        assert_eq!(shares(&[input]), [4, 3, 3]);
        for other in [
            &[recycle][..],
            &["--load-op-randomItems=true"],
            &["--load-op-type=list"],
            &[
                "--load-op-type=delete",
                "--load-op-delete-standalone=true",
                "--load-op-delete-batchSize=2",
            ],
        ] {
            assert_eq!(shares(&[&[input], other].concat()), [4, 4, 2], "{other:?}");
        }
    }
    assert_eq!(shares(&[]), [4, 4, 2]);
    let mixed = config(&[
        "--load-step-id=work",
        "--load-step-node-addrs=one,two",
        "--load-op-limit-count=10",
        "--item-input-file=a.csv",
    ]);
    let plan = LinearPlan::mixed(&mixed).unwrap();
    assert_eq!(counts(&plan, 3), [4, 4, 2]);
}

fn counts(plan: &LinearPlan<'_>, n: usize) -> Vec<u64> {
    let slice = |i| plan.slice(i).unwrap().values()["load"]["op"]["limit"]["count"].as_u64();
    (0..n).map(|i| slice(i).unwrap()).collect()
}

#[test]
fn a_later_load_gets_to_what_the_ones_before_it_had() {
    let nodes = ["a", "b", "c", "d"];
    let load = |n: usize, count: u64, more: &[&str]| {
        let nodes = format!("--load-step-node-addrs={}", nodes[..n - 1].join(","));
        let count = format!("--load-op-limit-count={count}");
        config(&[&["--load-step-id=work", &nodes, &count], more].concat())
    };
    let input = "--item-input-file=a.csv";
    for n in 2..=5 {
        for first in n as u64..=17 {
            for second in n as u64..=17 {
                // New objects.
                let (one, two) = (load(n, first, &[]), load(n, second, &[]));
                let plans = [LinearPlan::new(&one).unwrap()];
                let after = LinearPlan::after(&two, &plans).unwrap();
                let (had, gets) = (counts(&plans[0], n), counts(&after, n));
                let used = |gets: &[u64], had: &[u64]| -> u64 {
                    gets.iter().zip(had).map(|(a, b)| a.min(b)).sum()
                };
                assert_eq!(gets.iter().sum::<u64>(), second);
                assert_eq!(used(&gets, &had), first.min(second), "{had:?} {gets:?}");
                assert!(first != second || gets == had);
                // And one more load.
                let plans = [plans.into_iter().next().unwrap(), after];
                let third = load(n, first.max(second), &[]);
                let last = counts(&LinearPlan::after(&third, &plans).unwrap(), n);
                let had: Vec<_> = had.iter().zip(&gets).map(|(a, b)| *a.min(b)).collect();
                assert_eq!(used(&last, &had), first.min(second));
                // Those of a list, which the first one may use again.
                for more in [&[input][..], &[input, "--load-op-recycle-mode=true"]] {
                    let one = load(n, first, more);
                    let plans = [LinearPlan::new(&one).unwrap()];
                    let gets = counts(&LinearPlan::after(&two, &plans).unwrap(), n);
                    // Of a list with as many objects as the second count.
                    let (rows, of) = (second, n as u64);
                    let rows = (0..of).map(|i| rows / of + u64::from(i < rows % of));
                    let had = counts(&plans[0], n);
                    for ((rows, had), gets) in rows.zip(had).zip(gets) {
                        assert!(gets >= rows.min(had), "{n} {first} {second}");
                    }
                }
            }
        }
    }
    let (any, some) = (load(3, 0, &[]), load(3, 10, &[]));
    let plans = [LinearPlan::new(&any).unwrap()];
    let after = LinearPlan::after(&some, &plans).unwrap();
    assert_eq!(counts(&after, 3), [4, 4, 2]);
}

#[test]
fn distributed_identity_and_endpoints_are_checked_before_any_slice() {
    for id in [Value::Null, json!(""), json!(" ")] {
        let mut base = config(&["--load-step-node-addrs=one,two"]);
        base.merge(&json!({"load-step-id":id})).unwrap();
        assert_eq!(
            LinearPlan::new(&base).err(),
            Some("resolve load.step.id before distribution")
        );
    }
    let base = config(&[
        "--load-step-id=work",
        "--load-step-node-addrs=one,two",
        "--storage-net-node-slice=true",
        "--storage-net-node-addrs=a,,b",
    ]);
    assert_eq!(
        LinearPlan::new(&base).err(),
        Some("invalid storage endpoints")
    );
}

#[test]
fn automatic_random_seeds_are_distinct_and_frozen_before_dispatch() {
    let mut base = config(&[
        "--load-step-node-addrs=one,two",
        "--load-step-id=work",
        "--load-step-idAutoGenerated=true",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    let mut seeds = std::collections::HashSet::new();
    for index in 0..3 {
        let slice = plan.slice(index).unwrap();
        let v = slice.values();
        assert_eq!(v["load"]["step"]["id"], "work");
        assert_eq!(v["load"]["step"]["idAutoGenerated"], false);
        let seed = v["item"]["naming"]["seed"].as_i64().unwrap();
        assert_ne!(seed, 0);
        assert!(seeds.insert(seed));
        assert_eq!(
            plan.slice(index).unwrap().values()["item"]["naming"]["seed"],
            seed
        );
        assert_eq!(
            slice.for_step().unwrap().values()["item"]["naming"]["seed"],
            seed
        );
    }
    base.merge(&json!({"item-naming-seed":125})).unwrap();
    let explicit = LinearPlan::new(&base).unwrap();
    for index in 0..3 {
        assert_eq!(
            explicit.slice(index).unwrap().values()["item"]["naming"]["seed"],
            125
        );
    }
}

#[test]
fn resolved_random_slices_generate_distinct_create_paths() {
    let mut base = config(&[
        "--load-step-id=keys",
        "--load-step-node-addrs=one,two",
        "--load-op-limit-count=9",
        "--item-data-input-layer-size=4KiB",
        "--item-data-size=1KiB",
        "--item-output-path=/bucket",
    ]);
    assert_distinct_create_paths(&base);
    base.merge(&json!({"item":{"naming":{"type":null}}}))
        .unwrap();
    assert_distinct_create_paths(&base);
    base.apply_args(&["--item-naming-offset=%{time:nanos()}".into()])
        .unwrap();
    // A coarse clock can repeat. Slicing must freeze the resolved number
    // even when that happens.
    let step = base.for_step().unwrap();
    let plan = LinearPlan::new(&step).unwrap();
    for i in 0..3 {
        let slice = plan.slice(i).unwrap();
        let seed = &slice.values()["item"]["naming"]["seed"];
        assert!(seed.is_i64());
        assert_eq!(
            seed,
            &plan.slice(i).unwrap().values()["item"]["naming"]["seed"]
        );
    }
    base.merge(&json!({"item":{"naming":{"type":"random","seed":"%{rnd.nextLong()}"}}}))
        .unwrap();
    assert_distinct_create_paths(&base);
}

#[test]
fn explicit_seeds_follow_the_last_successful_overlay() {
    let mut base = config(&[
        "--load-step-id=keys",
        "--load-step-node-addrs=one,two",
        "--item-naming-seed=%{time:nanos()}",
    ]);
    base.merge(&json!({"item-naming-seed":"%{int64:xor(6,3)}"}))
        .unwrap();
    assert!(
        base.merge(&json!({"item-naming-offset":88, "storage-driver-threads":"unknown"}))
            .is_err()
    );
    assert_eq!(base.evaluate_explicit_seed().unwrap(), Some(5));
    let check = |base: &Config, expected: i64| {
        let plan = LinearPlan::new(base).unwrap();
        for i in 0..3 {
            let slice = plan.slice(i).unwrap();
            assert_eq!(slice.values()["item"]["naming"]["seed"], expected);
            assert_eq!(slice.evaluate_explicit_seed().unwrap(), None);
        }
    };
    check(&base, 5);
    base.apply_args(&[
        "--item-naming-seed=%{time:nanos()}".into(),
        "--item-naming-offset=13".into(),
    ])
    .unwrap();
    assert_eq!(base.evaluate_explicit_seed().unwrap(), None);
    check(&base, 13);
    base.merge(&json!({"item":{"naming":{"seed":-100}}}))
        .unwrap();
    check(&base, -100);
    base.merge(&json!({"item-naming-seed":null})).unwrap();
    assert_eq!(LinearPlan::new(&base).err(), Some("invalid random seed"));
}

#[test]
fn serial_and_single_participant_keep_the_resolved_expression() {
    let mut base = config(&["--load-step-id=keys", "--item-naming-seed=%{time:nanos()}"]);
    let seed = base.values()["item"]["naming"]["seed"].as_i64().unwrap();
    let single = LinearPlan::new(&base).unwrap().slice(0).unwrap();
    assert_eq!(
        single.for_step().unwrap().values()["item"]["naming"]["seed"],
        seed
    );
    base.merge(&json!({"load-step-node-addrs":["one","two"],"item-naming-type":"SERIAL", "item-naming-step":2})).unwrap();
    let plan = LinearPlan::new(&base).unwrap();
    for i in 0..3 {
        let slice = plan.slice(i).unwrap();
        let naming = &slice.values()["item"]["naming"];
        assert_eq!(naming["seed"], seed + 2 * i as i64);
        assert_eq!(naming["step"], 6);
    }
}

fn assert_distinct_create_paths(base: &Config) {
    let plan = LinearPlan::new(base).unwrap();
    let mut paths = std::collections::HashSet::new();
    for i in 0..3 {
        let slice = plan.slice(i).unwrap();
        // Round-trip only the resolved settings. No private seed expression
        // or call to Config::for_step can change the worker's naming inputs.
        let wire = serde_json::to_vec(slice.values()).unwrap();
        let values: Value = serde_json::from_slice(&wire).unwrap();
        assert!(values["item"]["naming"]["seed"].is_i64());
        assert_eq!(values, *plan.slice(i).unwrap().values());
        assert_eq!(values, *slice.for_step().unwrap().values());
        assert_eq!(slice.evaluate_explicit_seed().unwrap(), None);
        let items = spt_data::Items::from_config(&values, "CREATE").unwrap();
        let count = values["load"]["op"]["limit"]["count"].as_u64().unwrap();
        for index in 0..count {
            let mut path = String::new();
            items.path(index, &mut path).unwrap();
            assert!(
                paths.insert(path),
                "repeated object path on participant {i}"
            );
        }
    }
    assert_eq!(paths.len(), 9);
}

#[test]
fn null_overlays_clear_inherited_interfaces_and_workers() {
    let mut base = config(&[
        "--load-step-id=clear",
        "--load-step-node-addrs=one,two",
        "--storage-net-interfaces=eth0",
    ]);
    base.merge(&json!({"storage":{"net":{"interfaces":null}}}))
        .unwrap();
    let plan = LinearPlan::new(&base).unwrap();
    assert_eq!(plan.participants().len(), 3);
    assert_eq!(
        plan.slice(1).unwrap().values()["storage"]["net"]["interfaces"],
        json!([])
    );
    base.merge(&json!({"load":{"step":{"node":{"addrs":null}}}}))
        .unwrap();
    let cleared = LinearPlan::new(&base).unwrap();
    assert_eq!(cleared.participants(), ["entry"]);
    assert_eq!(
        cleared.slice(0).unwrap().values()["load"]["step"]["node"]["addrs"],
        json!([])
    );
}

#[test]
fn metadata_mode_uses_java_whitespace_and_case_rules() {
    let base = config(&[
        "--load-step-id=exact",
        "--load-step-node-addrs=one,two",
        "--load-op-limit-count=2",
        "--storage-integrity-mode= MeTaDaTa ",
        "--storage-integrity-output-requireExactCount=true",
    ]);
    assert_eq!(
        LinearPlan::new(&base).unwrap().participants(),
        ["entry", "one:1099"]
    );
}

#[test]
fn entry_override_is_distinct_from_a_worker_named_entry() {
    let mut base = config(&[
        "--load-step-id=work",
        "--load-step-node-addrs=entry",
        "--storage-net-nodeInterfaces-entry=none",
        "--storage-net-nodeInterfaces-ENTRY:1099=eth0",
    ]);
    let plan = LinearPlan::new(&base).unwrap();
    assert_eq!(
        plan.slice(0).unwrap().values()["storage"]["net"]["interfaces"],
        json!([])
    );
    assert_eq!(
        plan.slice(1).unwrap().values()["storage"]["net"]["interfaces"],
        json!(["eth0"])
    );
    base.apply_args(&["--storage-net-nodeInterfaces-ENTRY=eth1".into()])
        .unwrap();
    assert_eq!(
        LinearPlan::new(&base).err(),
        Some("use entry for the Entry Node or an explicit worker port")
    );
    for invalid in ["..", "___", "-.-", "one..two"] {
        let base = config(&[
            "--load-step-id=work",
            &format!("--load-step-node-addrs={invalid}"),
        ]);
        assert_eq!(
            LinearPlan::new(&base).err(),
            Some("expected worker hostname or IPv4 address with optional port")
        );
    }
}

#[test]
fn a_single_blank_endpoint_is_left_to_the_driver() {
    for workers in [None, Some("--load-step-node-addrs=one")] {
        let mut flags = vec![
            "--load-step-id=mock",
            "--storage-driver-type=dummy-mock",
            "--storage-net-node-slice=true",
            "--storage-net-node-addrs=",
        ];
        flags.extend(workers);
        let base = config(&flags);
        let plan = LinearPlan::new(&base).unwrap();
        for i in 0..plan.participants().len() {
            let slice = plan.slice(i).unwrap();
            assert_eq!(
                slice.values()["storage"]["net"]["node"]["addrs"],
                json!([""])
            );
        }
    }
}

#[test]
fn ipv6_participant_names_keep_the_port_separate() {
    let base = config(&["--load-step-id=work", "--load-step-node-addrs=2001:db8::1"]);
    assert_eq!(
        LinearPlan::new(&base).unwrap().participants(),
        ["entry", "[2001:db8::1]:1099"]
    );
}

#[test]
fn admitted_workers_keep_their_own_overrides() {
    let base = config(&[
        "--load-step-id=fleet",
        "--load-step-node-addrs=one,two,entry",
        "--storage-net-interfaces=eth9",
        "--storage-net-nodeInterfaces-entry=eth0",
        "--storage-net-nodeInterfaces-TWO:1099=eth2",
        "--storage-net-nodeInterfaces-entry:1099=eth3",
    ]);
    let used = |kept: &[usize]| {
        let step = spt_cluster::admitted(&base, kept).unwrap();
        let plan = LinearPlan::new(&step).unwrap();
        let nics = (0..plan.participants().len())
            .map(|i| {
                plan.slice(i).unwrap().values()["storage"]["net"]["interfaces"][0]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>();
        (plan.participants()[1..].to_vec(), nics)
    };
    let names = |list: &[&str]| list.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        used(&[0, 1, 2, 3]),
        (
            names(&["one:1099", "two:1099", "entry:1099"]),
            names(&["eth0", "eth9", "eth2", "eth3"])
        )
    );
    // The promoted Entry Node takes its own override along, never the one
    // of the host that did not join.
    assert_eq!(
        used(&[2, 3]),
        (names(&["entry:1099"]), names(&["eth2", "eth3"]))
    );
    assert_eq!(used(&[1]), (vec![], names(&["eth9"])));
    assert_eq!(used(&[3]), (vec![], names(&["eth3"])));
    for outside in [&[0, 4][..], &[4], &[]] {
        assert!(spt_cluster::admitted(&base, outside).is_err());
    }
    let unknown = config(&["--storage-net-nodeInterfaces-one=eth0"]);
    assert!(spt_cluster::admitted(&unknown, &[0]).is_err());
}

#[test]
fn each_admitted_worker_watches_a_table_once() {
    let count = |mode: &str, count: u64| {
        let base = config(&[
            "--load-step-id=fleet",
            "--load-step-node-addrs=one,two",
            "--storage-driver-type=s3-tables",
            &format!("--storage-s3tables-opMode={mode}"),
            &format!("--load-op-limit-count={count}"),
        ]);
        let step = spt_cluster::admitted(&base, &[0, 2]).unwrap();
        step.values()["load"]["op"]["limit"]["count"].as_u64()
    };
    assert_eq!(count("tableCompactionPoll", 3), Some(2));
    assert_eq!(count("provision", 3), Some(2));
    assert_eq!(count("provision", 7), Some(7));
    assert_eq!(count("tableWrite", 3), Some(3));
}

#[test]
fn byte_limits_above_the_signed_range_are_refused() {
    let mut base = config(&["--load-step-id=sized", "--load-step-node-addrs=one"]);
    for (size, valid) in [(i64::MAX as u64, true), (i64::MAX as u64 + 1, false)] {
        let set = base.merge(&json!({"load-step-limit-size":size}));
        assert_eq!(set.is_ok() && LinearPlan::new(&base).is_ok(), valid);
    }
}
