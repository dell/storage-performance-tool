use serde_json::{Value, json};
use spt_config::Config;
use std::collections::HashMap;

const CASES: &str = include_str!("../../../../test-fixtures/native-config/cases.json");
const SCENARIOS: &str = include_str!("../../../../test-fixtures/native-config/scenarios.json");
const EXPRESSIONS: &str = include_str!("../../../../test-fixtures/native-config/expressions.json");

fn flags(config: &mut Config, args: &[&str]) -> Result<(), String> {
    config.apply_args(&args.iter().map(|a| a.to_string()).collect::<Vec<_>>())
}

#[test]
fn java_contract_and_go_generated_steps() {
    let cases: Vec<Value> = serde_json::from_str(CASES).unwrap();
    let scenarios: Vec<Value> = serde_json::from_str(SCENARIOS).unwrap();
    let mut compared = 0;
    let defaults = Config::load().unwrap();
    for test in cases {
        let name = test["name"].as_str().unwrap();
        let mut config = defaults.clone();
        let args: Vec<String> = serde_json::from_value(test["args"].clone()).unwrap();
        let result = config.apply_args(&args);
        if test["error"] == true {
            let error = result.expect_err(name);
            assert!(!error.contains("fixture-"), "{name}");
            assert!(config.values() == defaults.values());
            continue;
        }
        result.unwrap_or_else(|e| panic!("{name}: {e}"));
        let masked = config.redacted();
        for (path, expected) in test["expect"].as_object().unwrap() {
            assert_eq!(masked.pointer(path), Some(expected), "{name} at {path}");
        }
        assert!(!masked.to_string().contains("fixture-"));
        if let Some(step) = scenarios.iter().find(|s| s["name"] == name) {
            let mut scenario = defaults.clone();
            for overlay in step["overlays"].as_array().unwrap() {
                scenario.merge(overlay).unwrap();
            }
            assert!(
                config.values() == scenario.values(),
                "different typed trees for {name}"
            );
            assert_eq!(scenario.values()["storage"]["auth"]["uid"], "fixture-user");
            compared += 1;
        }
    }
    assert_eq!(compared, 3);
}

#[test]
fn profiles_share_schema_and_accept_unselected_drivers_options() {
    fn leaves(schema: &Value) -> usize {
        schema
            .as_object()
            .map_or(1, |obj| obj.values().map(leaves).sum())
    }
    let mut c = Config::load().unwrap();
    // The v5 snapshot and two settings of the native engine alone.
    assert_eq!(leaves(c.schema()), 222 + 2);
    assert_eq!(c.values()["storage"]["rdma"]["poolBudget"], "");
    assert_eq!(c.values()["storage"]["rdma"]["hugePages"], "");
    assert_eq!(c.values()["aliasing"].as_array().unwrap().len(), 47);
    flags(
        &mut c,
        &[
            "--storage-rdma-copyThreads=2",
            "--storage-crt-maxConcurrency=5",
            "--storage-s3tables-tableName=test",
            "--storage-net-http-fsAccess",
        ],
    )
    .unwrap();
    for (driver, feature, enabled) in [
        ("s3-rdma", "rdma", cfg!(feature = "rdma")),
        ("s3-aws", "s3-aws", cfg!(feature = "s3-aws")),
        ("s3-tables", "s3-tables", cfg!(feature = "s3-tables")),
    ] {
        let mut other = c.clone();
        other
            .merge(&json!({"storage":{"driver":{"type":driver}}}))
            .unwrap();
        let result = other.check();
        if enabled {
            result.unwrap();
        } else {
            let msg = result.unwrap_err();
            assert!(msg.contains("profile") && msg.contains(&format!("--features {feature}")));
            let arg = format!("--storage-driver-type={driver}");
            assert_eq!(flags(&mut c.clone(), &[&arg]).unwrap_err(), msg);
            // A later config() may choose another one.
            other.merge(&json!({"storage-driver-type":"s3"})).unwrap();
            other.check().unwrap();
        }
    }
    for driver in ["swift", "atmos"] {
        assert!(
            flags(&mut c, &[&format!("--storage-driver-type={driver}")])
                .unwrap_err()
                .contains("retired")
        );
    }
}

#[test]
fn aliases_scenario_lists_and_inheritance() {
    let mut c = Config::load().unwrap();
    flags(
        &mut c,
        &[
            "--item-data-verify",
            "--storage-net-http-headers-X-Test=first",
            "--load-op-limit-count=42",
        ],
    )
    .unwrap();
    let base = c.clone();
    c.merge(
        &json!({"item":{"data":{"verify":"false"}},"test-step-limit-count":"123","storage":{
            "net":{"http":{"headers":{"X-Test":"next","X-Num":42}},"node":{"addrs":["one","two"]}}}
        }),
    )
    .unwrap();
    assert_eq!(
        c.values()["storage"]["net"]["http"]["headers"]["X-Test"],
        "next"
    );
    assert_eq!(
        c.values()["storage"]["net"]["http"]["headers"]["X-Num"],
        "42"
    );
    assert_eq!(
        c.values()["storage"]["net"]["http"]["headers"]["Connection"],
        "Keep-Alive"
    );
    assert_eq!(c.values()["load"]["op"]["limit"]["count"], 123);
    assert_eq!(base.values()["load"]["op"]["limit"]["count"], 42);
    assert_eq!(base.values()["item"]["data"]["verify"], true);
    assert_eq!(c.values()["item"]["data"]["verify"], false);
    for value in [
        json!([""]),
        json!(["x,y"]),
        json!([{}]),
        json!([["nested"]]),
    ] {
        assert!(c.merge(&json!({"storage-net-node-addrs":value})).is_err());
    }
}

#[test]
fn failures_and_reporting_do_not_expose_credentials_or_mutate_credentials() {
    let mut c = Config::load().unwrap();
    c.merge(&json!({"storage":{"auth":{"uid":"canary-uid","secret":"canary-secret","token":"canary-token"},
        "net":{"http":{"headers":{"X-Auth-Token":"canary","PROXY-Authorization":"canary","Cookie":"canary","x-amz-security-token":"canary"},
        "uri":{"args":{"X-Amz-Signature":"canary"}}}}}})).unwrap();
    let masked = c.redacted();
    assert!(!masked.to_string().contains("canary"));
    assert_eq!(c.values()["storage"]["auth"]["secret"], "canary-secret");
    let base = c.clone();
    for input in [
        json!({"storage":{"auth":{"secret":{"canary":"bad"}}}}),
        json!({"storage":{"net":{"http":{"headers":{"Authorization":{"canary":true}}}}}}),
        json!({"storage-net-http-headers":{"Authorization":["canary"]}}),
        json!({"storage-net-http-headers":{"Authorization ":"canary"}}),
        json!({"storage-net-http-headers-Authorization":"canary\r\n"}),
        json!({"storage-auth-secret":"other","storage-driver-threads":"canary"}),
        json!({"storage-net-http-headers":{"canary":null}}),
        json!({"load":{"op":{"recycle":true}}}),
        json!({"aliasing":[{"name":"canary"}]}),
        json!({"canary".repeat(5000):"canary"}),
        json!({"load-op-limit-rate":"NaN"}),
    ] {
        let err = c.merge(&input).unwrap_err();
        assert!(!err.contains("canary") && err.len() < 256);
        assert!(base.values() == c.values());
    }
    c.merge(&json!({"storage-driver-type":"canary"})).unwrap();
    assert!(!c.check().unwrap_err().contains("canary"));
}

/// The path of a step with these settings that creates objects.
fn settled(config: &Config) -> Result<String, String> {
    let mut step = config.clone();
    step.settle_output(&mut HashMap::new())?;
    Ok(step.values()["item"]["output"]["path"]
        .as_str()
        .unwrap()
        .to_owned())
}

#[test]
fn the_path_of_a_step_names_a_bucket() {
    let mut c = Config::load().unwrap();
    let mut check = |storage: &str, names: Value, paths: [(&str, Option<&str>); 6]| {
        let storage = json!({"driver":{"type":storage},"targetBucket":{"names":names}});
        c.merge(&json!({"storage":storage})).unwrap();
        for (path, expected) in paths {
            c.merge(&json!({"item-output-path":path})).unwrap();
            // Until then, it is what somebody gave.
            assert_eq!(c.values()["item"]["output"]["path"], path);
            let found = settled(&c);
            assert_eq!(found.as_deref().ok(), expected, "{path}: {found:?}");
            if let Err(error) = found {
                assert!(error.contains("must yield one bucket name"), "{error}");
            }
        }
    };
    let (good, empty) = ("%{string:format('b')}", "%{string:format('')}");
    let (good, empty) = (
        [format!("{good}/%{{1+1}}"), format!("//x{good}y/a")],
        [format!("/{empty}/a"), format!("//{empty}")],
    );
    let two = "/%{string:format('x/y')}/a/%{1+1}";
    let plain = "b//c/";
    let all = |expected: [Option<&'static str>; 6]| {
        let paths = [&*good[0], &good[1], &empty[0], &empty[1], two, plain];
        std::array::from_fn(|i| (paths[i], expected[i]))
    };
    let literal = [
        Some("b/2"),
        Some("//xby/a"),
        Some("//a"),
        Some("//"),
        Some("/x/y/a/2"),
        Some(plain),
    ];
    check("dummy-mock", json!([]), all(literal));
    let [_, second, .., last] = literal;
    // Only then does it have to start with a slash, as in v5.
    let strict = [Some("/b/2"), second, None, None, None, last];
    check("s3", json!([]), all(strict));
    let listed = [
        Some("l/2"),
        Some("//l/a"),
        Some("/l/a"),
        Some("//l"),
        Some("/l/a/2"),
        Some(plain),
    ];
    check("s3", json!(["l", "m"]), all(listed));
    // The only name of a list will take the place of the empty one.
    let mut one = listed;
    (one[1], one[3]) = (literal[1], literal[3]);
    check("s3", json!(["l"]), all(one));
}

#[test]
fn settings_on_top_can_have_a_path_of_their_own() {
    let mut c = Config::load().unwrap();
    c.merge(&json!({"item-output-path":"/a"})).unwrap();
    for (overlay, path, own) in [
        (json!({}), json!("/a"), false),
        (json!({"item":{"output":{"delay":1}}}), json!("/a"), false),
        (json!({"item-output-path":"/a"}), json!("/a"), true),
        (json!({"item":{"output":{"path":"/b"}}}), json!("/b"), true),
        (
            json!({"item":{"output":{"path":false}}}),
            json!("false"),
            true,
        ),
        (json!({"item":{"output":{"path":null}}}), Value::Null, true),
    ] {
        let (with, has_path) = c.with(&overlay).unwrap();
        assert_eq!(with.values()["item"]["output"]["path"], path, "{overlay}");
        assert_eq!(has_path, own, "{overlay}");
        assert_eq!(c.values()["item"]["output"]["path"], "/a");
    }
}

#[test]
fn loads_share_what_an_expression_gave() {
    let mut c = Config::load().unwrap();
    c.merge(&json!({"item-output-path":"/%{rnd.nextInt(1000000)}/%{rnd.nextInt(1000000)}"}))
        .unwrap();
    let mut known = HashMap::new();
    let path = |known: &mut _| {
        let mut load = c.clone();
        load.settle_output(known).unwrap();
        load.values()["item"]["output"]["path"].clone()
    };
    let first = path(&mut known);
    assert_eq!(path(&mut known), first);
    assert_ne!(path(&mut HashMap::new()), first);
}

#[test]
fn expressions_match_java_and_resolve_shipped_initializers() {
    let mut c = Config::load().unwrap();
    assert!(c.values()["item"]["naming"]["seed"].is_i64());
    let path = settled(&c).unwrap();
    assert_eq!(path.len(), 19);
    assert_eq!(&path[8..9], ".");
    assert_eq!(&path[15..16], ".");
    let date = c.values()["storage"]["net"]["http"]["headers"]["Date"]
        .as_str()
        .unwrap();
    assert!(date.ends_with(" GMT") && date.contains(", "));
    for pair in serde_json::from_str::<Vec<[String; 2]>>(EXPRESSIONS).unwrap() {
        flags(&mut c, &[&format!("--item-naming-prefix={}", pair[0])]).unwrap();
        assert_eq!(c.values()["item"]["naming"]["prefix"], pair[1]);
    }
    c.merge(&json!({"item":{"naming":{"seed":"%{int64:xor(6,3)}","prefix":"part-%{string:format('%04d',12)}-"},"output":{"path":"/bucket-%{1+1}/%{int64:toString(42,16)}"}},
        "storage-net-http-headers-X-Trace":"%{string:join('-', 'one', 'two')}"})).unwrap();
    assert_eq!(c.values()["item"]["naming"]["seed"], 5);
    assert_eq!(c.values()["item"]["naming"]["prefix"], "part-0012-");
    assert_eq!(settled(&c).unwrap(), "/bucket-2/2a");
    assert_eq!(
        c.values()["storage"]["net"]["http"]["headers"]["X-Trace"],
        "one-two"
    );
}

#[test]
fn invalid_or_unbounded_expressions_fail_closed() {
    let mut c = Config::load().unwrap();
    for body in [
        "%{not:available('canary')}",
        "%{env:get('canary')}",
        "%{42",
        "%{}",
        "%{1 / 0}",
        "%{string:format('%999999999d', 1)}",
        "%{math:sqrt(-1)}",
        "%{path:random(1,2147483647)}",
        "%{rnd.nextInt(0)}",
        "%{date:format('invalid')}",
        &format!("%{{{}1{}}}", "(".repeat(500), ")".repeat(500)),
        &format!("%{{{}}}", "1".repeat(20000)),
    ] {
        let msg = flags(&mut c, &[&format!("--item-naming-prefix={body}")]).unwrap_err();
        assert!(msg.contains("expression") && !msg.contains("canary") && msg.len() < 128);
        // Not every step needs this one.
        let mut step = c.clone();
        let given = flags(&mut step, &[&format!("--item-output-path={body}")]);
        let msg = given.and_then(|_| settled(&step)).unwrap_err();
        assert!(msg.contains("expression") && !msg.contains("canary") && msg.len() < 128);
    }
    for seed in ["%{1}2", "%{1}%{2}", "%{'x'}", "no", "%{pi}", "${1}"] {
        assert!(flags(&mut c, &[&format!("--item-naming-seed={seed}")]).is_err());
    }
    // A later config() may replace one that only a running step can evaluate.
    let mut step = c.clone();
    step.merge(&json!({"item-naming-seed":"${1}"})).unwrap();
    let refused = step.check().unwrap_err();
    assert!(refused.contains("dynamic configuration expression in item-naming-seed"));
    step.merge(&json!({"item-naming-seed":1})).unwrap();
    step.check().unwrap();
    // A running step evaluates these, and somebody looks at them first.
    let text = "${this.last() + 1}%{0}";
    for path in [
        "item-output-path",
        "item-naming-prefix",
        "storage-net-http-headers-X-Test",
        "storage-net-http-uri-args-x",
    ] {
        c.merge(&json!({path: text})).unwrap();
        c.check().unwrap();
    }
    let http = &c.values()["storage"]["net"]["http"];
    assert_eq!(http["headers"]["X-Test"], text);
    assert_eq!(http["uri"]["args"]["x"], text);
}

#[test]
fn step_seeds_refresh_the_default_and_preserve_explicit_choices() {
    let mut base = Config::load().unwrap();
    let seed = || base.for_step().unwrap().values()["item"]["naming"]["seed"].clone();
    let first = seed();
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_ne!(first, seed());
    flags(&mut base, &["--item-naming-seed=42"]).unwrap();
    assert_eq!(
        base.for_step().unwrap().values()["item"]["naming"]["seed"],
        42
    );
    base.merge(&json!({"item":{"naming":{"seed":-100}}}))
        .unwrap();
    assert_eq!(
        base.for_step().unwrap().values()["item"]["naming"]["seed"],
        -100
    );
}

#[test]
fn objects_can_lead_to_old_names() {
    let mut config = Config::load().unwrap();
    let old = json!({
        "test": {"step": {"id": "old", "limit": {"count": 5, "time": "3s"}}},
        "item": {"data": {"content": {"seed": "7a42d9c483244167"}, "size": "1KB"}},
        "load": {"queue": {"size": 9}, "generator": {"shuffle": true}},
    });
    config.merge(&old).unwrap();
    let values = config.values();
    assert_eq!(values["load"]["step"]["id"], "old");
    assert_eq!(values["load"]["op"]["limit"]["count"], 5);
    assert_eq!(values["load"]["op"]["limit"]["recycle"], 9);
    assert_eq!(values["load"]["op"]["shuffle"], true);
    assert_eq!(values["item"]["data"]["input"]["seed"], "7a42d9c483244167");
    let listed = config.settings(&old).unwrap();
    assert!(
        listed
            .iter()
            .any(|one| one.path == "load-step-limit-time" && one.value == "3s")
    );
    assert_eq!(listed.len(), 7);
    // This name is an alias itself, and others begin with it.
    let mut config = Config::load().unwrap();
    config.merge(&json!({"list": {"accel": "none"}})).unwrap();
    assert_eq!(config.values()["load"]["op"]["type"], "create");
    assert_eq!(
        config.values()["load"]["op"]["list"]["sharding"]["mode"],
        "none"
    );
    for (wrong, reason) in [
        (
            json!({"list": {"no": true}}),
            "unknown configuration option",
        ),
        (
            json!({"test": {"step": {"no": 1}}}),
            "unknown configuration option",
        ),
        (json!({"test": {"step": 1}}), "unknown configuration option"),
        (
            json!({"load": {"queue": {"no": 1}}}),
            "unknown option under load",
        ),
        (
            json!({"test": {"step": {"distributed": true}}}),
            "--test-step-distributed is unsupported. no longer supported",
        ),
    ] {
        assert_eq!(config.settings(&wrong).unwrap_err(), reason);
        assert_eq!(config.merge(&wrong).unwrap_err(), reason);
    }
}

#[test]
fn a_patch_lists_its_settings() {
    let config = Config::load().unwrap();
    let patch = json!({
        "load-op-limit-count": 5,
        "item": {"data": {"size": "${SIZE}"}},
        "test-step-id": "old",
        "read": true,
        "storage": {"net": {"http": {"headers": {"X-A-B": 1}}}},
        "storage-net-http-uri-args-a-b": "c",
    });
    let mut settings = config.settings(&patch).unwrap();
    settings.sort_by(|a, b| a.path.cmp(&b.path));
    let settings: Vec<_> = settings
        .iter()
        .map(|one| (&*one.path, one.key.as_deref(), &one.value))
        .collect();
    assert_eq!(
        settings,
        [
            ("item-data-size", None, &json!("${SIZE}")),
            ("load-op-limit-count", None, &json!(5)),
            ("load-op-type", None, &json!("read")),
            ("load-step-id", None, &json!("old")),
            ("storage-net-http-headers", Some("X-A-B"), &json!(1)),
            ("storage-net-http-uri-args", Some("a-b"), &json!("c")),
        ]
    );
    for (patch, reason) in [
        (json!({"item": 1}), "item requires an object"),
        (json!({"no": 1}), "unknown configuration option"),
        (json!({"item": {"no": 1}}), "unknown option under item"),
    ] {
        assert_eq!(config.settings(&patch).unwrap_err(), reason);
    }
}
