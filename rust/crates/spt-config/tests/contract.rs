use serde_json::{Value, json};
use spt_config::Config;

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
    assert_eq!(leaves(c.schema()), 221 + 2);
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

#[test]
fn expressions_match_java_and_resolve_shipped_initializers() {
    let mut c = Config::load().unwrap();
    assert!(c.values()["item"]["naming"]["seed"].is_i64());
    let path = c.values()["item"]["output"]["path"].as_str().unwrap();
    // As v5 gives it to a storage with buckets.
    assert_eq!((&path[..1], path.len()), ("/", 20));
    assert_eq!((&path[9..10], &path[16..17]), (".", "."));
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
    assert_eq!(c.values()["item"]["output"]["path"], "/bucket-2/2a");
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
        "${this.last() + 1}",
        "#{time:nanos()}",
        &format!("%{{{}1{}}}", "(".repeat(500), ")".repeat(500)),
        &format!("%{{{}}}", "1".repeat(20000)),
    ] {
        let msg = flags(&mut c, &[&format!("--item-output-path={body}")]).unwrap_err();
        assert!(msg.contains("expression") && !msg.contains("canary") && msg.len() < 128);
    }
    for seed in ["%{1}2", "%{1}%{2}", "%{'x'}", "no", "%{pi}", "${1}"] {
        assert!(flags(&mut c, &[&format!("--item-naming-seed={seed}")]).is_err());
    }
    // A later config() may replace one that only a running step can evaluate.
    for (given, last) in [
        (
            json!({"item":{"output":{"path":"/a/${path:random(16, 2)}"}}}),
            json!({"item-output-path":"/a"}),
        ),
        (
            json!({"item-naming-seed":"${1}"}),
            json!({"item-naming-seed":1}),
        ),
        (
            json!({"storage-net-http-headers":{"X-Test":"#{date:now()}"}}),
            json!({"storage-net-http-headers-X-Test":"a"}),
        ),
    ] {
        let mut step = c.clone();
        step.merge(&given).unwrap();
        let refused = step.check().unwrap_err();
        assert!(refused.contains("dynamic configuration expression in "));
        step.merge(&last).unwrap();
        step.check().unwrap();
    }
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
