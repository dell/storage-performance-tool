//! Initialization expressions through the same getters, flags and overlays as the engine.
use serde_json::json;
use spt_config::{Config, Template};
use std::collections::HashMap;
use std::{collections::BTreeSet, process::Command};

// Deterministic vectors from Java CompositeExpressionInputBuilder, including
// conversion of function arguments to the declared Java primitive type.
const VECTORS: &[(&str, &str)] = &[
    (
        "date:format('yyyyMMdd.HHmmss.SSS').format(date:from(123))",
        "19700101.000000.123",
    ),
    ("date:from(0)", "Thu Jan 01 00:00:00 UTC 1970"),
    ("int64:toString(-42,16)", "-2a"),
    ("int64:toUnsignedString(-1,10)", "18446744073709551615"),
    ("int64:reverse(2)", "4611686018427387904"),
    ("int64:reverseBytes(2)", "144115188075855872"),
    ("int64:rotateLeft(1,65)", "2"),
    ("int64:rotateRight(1024,4)", "64"),
    ("int64:xor('4',9)", "13"),
    ("int64:xorShift(-345)", "11188311255"),
    ("math:absInt32(-2147483648)", "-2147483648"),
    ("math:absInt64(math:pow(2,3))", "8"),
    ("math:absFloat32(-0.1)", "0.1"),
    ("math:absFloat64(-1e-4)", "1.0E-4"),
    ("math:acos(1)", "0.0"),
    ("math:asin(0)", "0.0"),
    ("math:atan(0)", "0.0"),
    ("math:ceil(3.2)", "4.0"),
    ("math:cos(0)", "1.0"),
    ("math:exp(0)", "1.0"),
    ("math:floor(-2.25)", "-3.0"),
    ("math:log(1)", "0.0"),
    ("math:log10(1000)", "3.0"),
    ("math:maxInt32(2147483648,7)", "7"),
    ("math:maxInt64(2147483648,7)", "2147483648"),
    ("math:maxFloat32(0.123,0.12)", "0.123"),
    ("math:maxFloat64(1e9,7)", "1.0E9"),
    ("math:minInt32(-2147483649,7)", "7"),
    ("math:minInt64(-2147483649,7)", "-2147483649"),
    ("math:minFloat32(0.1,0.2)", "0.1"),
    ("math:minFloat64(9,3)", "3.0"),
    ("math:pow(2,10)", "1024.0"),
    ("math:sin(0)", "0.0"),
    ("math:sqrt(9)", "3.0"),
    ("math:tan(0)", "0.0"),
    ("path:random(1,1)", "0/"),
    (
        "string:format('%2$-5s%1$04X/%3$.2f',42,'a',2.25)",
        "a    002A/2.25",
    ),
    ("string:join('-', 'alpha', 'beta')", "alpha-beta"),
];

const NONDETERMINISTIC: &[&str] = &[
    "date:formatNowAmazonStyle()",
    "date:formatNowIso8601()",
    "date:formatNowRfc1123()",
    "time:millisSinceEpoch()",
    "time:nanos()",
    "env:get('S3_BUCKET')",
];

const CONSTANTS: &[&str] = &["e", "lineSep", "pathSep", "pi", "rnd.nextLong(1)"];

fn prefix(c: &mut Config, body: &str) -> String {
    c.apply_args(&[format!("--item-naming-prefix=%{{{body}}}")])
        .unwrap_or_else(|e| panic!("{body}: {e}"));
    c.values()["item"]["naming"]["prefix"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn cover_java_registry() {
    let java = include_str!(
        "../../../../engine/core/spt-base/src/main/java/com/dell/spt/base/config/el/Language.java"
    );
    let registered = |map: &str| {
        java.lines()
            .filter_map(|line| line.trim().strip_prefix(map)?.split('"').nth(1))
            .collect::<BTreeSet<_>>()
    };
    let functions = VECTORS
        .iter()
        .map(|(body, _)| body)
        .chain(NONDETERMINISTIC)
        .map(|body| body.split_once('(').unwrap().0)
        .collect::<BTreeSet<_>>();
    let constants = CONSTANTS
        .iter()
        .map(|body| body.split('.').next().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(functions, registered("functions.put("));
    assert_eq!(constants, registered("values.put("));
}

#[test]
fn constant_results_match_java() {
    let mut c = Config::load().unwrap();
    for &(body, expected) in VECTORS {
        assert_eq!(prefix(&mut c, body), expected, "{body}");
    }
    for (body, expected) in CONSTANTS.iter().zip([
        "2.718281828459045",
        if cfg!(windows) { "\r\n" } else { "\n" },
        if cfg!(windows) { ";" } else { ":" },
        "3.141592653589793",
        "0",
    ]) {
        assert_eq!(prefix(&mut c, body), expected, "{body}");
    }
    assert_eq!(
        prefix(
            &mut c,
            "date:format('G EEE MMMM dd D HH:mm:ss zzz Z XXX').format(date:from(0))"
        ),
        "CE Thu Jan 01 1 00:00:00 UTC +0000 Z"
    );
    assert_eq!(prefix(&mut c, "2 * 7 mod 5 div 2"), "2.0");
    assert_eq!(prefix(&mut c, "int64:toString(14.8,10)"), "14");
    assert_eq!(prefix(&mut c, "math:maxFloat64(-0.0,0.0)"), "0.0");
    assert_eq!(prefix(&mut c, "math:minFloat32(0.0,-0.0)"), "-0.0");
    assert_eq!(
        prefix(
            &mut c,
            "string:format('%.2f %.2f %.2f %.0f %08.2f %1.18f', 2.345,1.005,-9.995,0.5,-1.125,0.12)"
        ),
        "2.35 1.01 -10.00 1 -0001.13 0.120000000000000000"
    );
}

#[test]
fn clock_and_random_initializers_have_the_expected_shape() {
    let mut c = Config::load().unwrap();
    let amazon = prefix(&mut c, NONDETERMINISTIC[0]);
    assert_eq!(amazon.len(), 16);
    assert!(amazon.ends_with('Z') && amazon.as_bytes()[8] == b'T');
    let iso = prefix(&mut c, NONDETERMINISTIC[1]);
    assert_eq!(iso.len(), 23);
    assert!(iso.as_bytes()[10] == b'T' && iso.as_bytes()[19] == b',');
    assert!(prefix(&mut c, NONDETERMINISTIC[2]).ends_with(" GMT"));
    assert!(prefix(&mut c, NONDETERMINISTIC[3]).parse::<u64>().unwrap() > 0);
    let start = prefix(&mut c, NONDETERMINISTIC[4]).parse::<u64>().unwrap();
    assert!(prefix(&mut c, NONDETERMINISTIC[4]).parse::<u64>().unwrap() >= start);
    for width in ["rnd.nextInt(7)", "rnd.nextLong(7)"] {
        assert!(prefix(&mut c, width).parse::<u64>().unwrap() < 7);
    }
    assert!((0.0..1.0).contains(&prefix(&mut c, "rnd.nextDouble()").parse::<f64>().unwrap()));
}

#[test]
fn local_environment_is_explicit_and_isolated() {
    // Use a fresh subprocess so the concurrent test suite never mutates its environment.
    if std::env::var_os("SPT_TEST_EL_CHILD").is_none() {
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "local_environment_is_explicit_and_isolated"])
            .env_clear()
            .env("SPT_TEST_EL_CHILD", "1")
            .env("S3_BUCKET", "fixture")
            .env("COUNT_LIMIT", "42")
            .env("S3_SECRET_KEY", "marker")
            .env("LOAD_STEP_ID", "%{1+1}")
            .env("ITEM_OUTPUT_PATH", "abc\r\nInjected")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let mut local = Config::load_local().unwrap();
    assert_eq!(prefix(&mut local, NONDETERMINISTIC[5]), "fixture");
    // Nobody evaluates what a variable has.
    let nested = json!({"item":{"naming":{"prefix":"%{env:get('LOAD_STEP_ID')}"}}});
    let reason = local.merge(&nested).unwrap_err();
    assert!(reason.contains("gives another one"), "{reason}");
    assert_eq!(prefix(&mut local, "env:get('S3_REGION')"), "");
    let mut step = local.clone();
    let overlay = json!({"item":{"output":{"path":"/%{env:get('S3_BUCKET')}"},"naming":{"seed":"%{int64:xor(env:get('COUNT_LIMIT'),1)}"}}});
    step.merge(&overlay).unwrap();
    step.settle_output(&mut HashMap::new()).unwrap();
    assert_eq!(step.values()["item"]["output"]["path"], "/fixture");
    // One for the start of a step can be next to one for each object.
    for (text, settled) in [
        (
            "/%{env:get('S3_BUCKET')}/${rnd.nextInt(5)}",
            "/fixture/${rnd.nextInt(5)}",
        ),
        (
            "/a%{1+1}/#{this.last()}%{1}%{2}${e}%{",
            "/a2/#{this.last()}%{1}2${e}%{",
        ),
    ] {
        let overlay = json!({"item":{"output":{"path":text},"naming":{"prefix":text}}});
        step.merge(&overlay).unwrap();
        step.settle_output(&mut HashMap::new()).unwrap();
        let item = &step.values()["item"];
        assert_eq!(item["output"]["path"], settled);
        assert_eq!(item["naming"]["prefix"], settled);
    }
    // What one gives never makes an expression with the text next to it.
    for text in [
        "/a/%{'$'}{this.last()+1}-${1}",
        "/a/$%{''}{1}${1}",
        "/a/%{'#'}%{'{1'}}",
        "/a/%{'$'}{1}",
        "/a/%{'${1}'}",
        "/%{'%'}{'b'}/${1}",
        "/%{'%{1}'}/${1}",
        "/%{'%'}{'b'}",
    ] {
        for overlay in [
            json!({"item":{"output":{"path":text}}}),
            json!({"item":{"naming":{"prefix":text}}}),
        ] {
            let mut step = step.clone();
            let merged = step.merge(&overlay);
            let all = merged.and_then(|()| step.settle_output(&mut HashMap::new()));
            let reason = all.unwrap_err();
            // An expression ends at the first brace, also within a text.
            let whole = !text.contains("1}'}");
            assert!(
                reason.contains("expression gives another one") == whole,
                "{text}: {reason}"
            );
        }
    }
    assert_eq!(step.values()["item"]["naming"]["seed"], 43);
    assert_eq!(step.evaluate_explicit_seed().unwrap(), Some(43));
    let mut participant = step.for_participant(&[]);
    assert_eq!(participant.evaluate_explicit_seed().unwrap(), None);
    assert_eq!(
        participant.for_step().unwrap().values()["item"]["naming"]["seed"],
        43
    );
    assert!(participant.merge(&overlay).is_err());
    let mut node = Config::load().unwrap();
    assert!(node.merge(&overlay).is_err());
    assert!(
        node.apply_args(&["--item-naming-prefix=%{env:get('S3_BUCKET')}".into()])
            .is_err()
    );
    for blocked in [
        "S3_SECRET_KEY",
        "SPT_TEST_EL_CHILD",
        "PATH",
        "S3_ACCESS_KEY",
        "SPT_API_TOKEN",
    ] {
        let error = local
            .apply_args(&[format!("--item-naming-prefix=%{{env:get('{blocked}')}}")])
            .unwrap_err();
        assert!(!error.contains(blocked) && !error.contains("marker"));
        let path = json!({"item-output-path":format!("%{{env:get('{blocked}')}}")});
        let (mut step, _) = local.with(&path).unwrap();
        let error = step.settle_output(&mut HashMap::new()).unwrap_err();
        assert!(!error.contains(blocked) && !error.contains("marker"));
    }
    assert!(
        local
            .merge(&json!({"storage-net-http-headers-X-Test":"%{env:get('ITEM_OUTPUT_PATH')}"}))
            .is_err()
    );
    assert!(!local.redacted().to_string().contains("marker"));
}

#[test]
fn malformed_or_oversized_values_leave_the_snapshot_unchanged() {
    let mut config = Config::load().unwrap();
    let original = config.clone();
    for body in [
        "rnd.nextLong(0)",
        "math:absFloat32(1e99)",
        "1e-",
        "int64:xor('abc',2)",
        "string:format('%0$s',1)",
        "string:format('%0d',1)",
        "string:format('%.99999999f',2.0)",
        "string:format('%16384d!',1)",
        "date:format('XXXX').format(date:from(0))",
    ] {
        assert!(
            config
                .apply_args(&[format!("--item-naming-prefix=%{{{body}}}")])
                .is_err(),
            "{body}"
        );
        assert_eq!(config.values(), original.values());
    }
}

#[test]
fn a_template_is_evaluated_for_each_use() {
    let uses = |text: &str| {
        let template = Template::parse(text).unwrap();
        [(); 3].map(|()| template.now().unwrap())
    };
    for (text, values) in [
        ("plain", ["plain"; 3]),
        ("${this.last() + 1}%{41}", ["42", "43", "44"]),
        // Without an initial value there is nothing at first, which counts as 0.
        ("${this.last() + 1}", ["1", "2", "3"]),
        ("${this.last()}", [""; 3]),
        (
            "a%{1 + 1}b${2 * this.last()}%{3}-%{'x'}",
            ["a2b6-x", "a2b12-x", "a2b24-x"],
        ),
        (
            "${string:join('/', this.last(), 'a')}%{'é'}",
            ["é/a", "é/a/a", "é/a/a/a"],
        ),
        (
            "${int64:xorShift(this.last())}%{-345}",
            ["11188311255", "389169941639432743", "-3238630585996613119"],
        ),
        // Nothing of these is an expression.
        ("${} $ {1} %{} #{ ${1", ["${} $ {1} %{} #{ ${1"; 3]),
        // It has a value at first, and its later ones are empty.
        (
            "<${1000 div (this.last() - 1)}%{1001}>",
            ["<1.0>", "<>", "<>"],
        ),
    ] {
        assert_eq!(uses(text), values, "{text}");
    }
    for (text, kinds) in [("${rnd.nextLong()}", 2), ("%{rnd.nextLong()}", 1)] {
        assert_eq!(BTreeSet::from(uses(text)).len().min(2), kinds, "{text}");
    }
    // This one changes with the time and not with each use.
    let often = Template::parse("#{this.last() + 1}%{0}").unwrap();
    let now = std::time::Instant::now();
    let mut last = String::new();
    while now.elapsed().as_millis() < 20 {
        last = often.now().unwrap();
    }
    assert!((2..=21).contains(&last.parse().unwrap()), "{last}");
    for bad in [
        "${canary}",
        "a${1 +}",
        "%{this.last()}",
        "${env:get('canary')}",
        "${1}%{1 / 0}",
        "${1 / 0}",
        "%{'$'}{1}-${1}",
        "${1}-%{'%{1}'}",
    ] {
        let reason = Template::parse(bad).err().unwrap();
        assert!(
            reason.contains("expression") && !reason.contains("canary"),
            "{bad}"
        );
    }
}
