//! Archived runs as a user gives them, without a network.
use spt_replay::{Problem, Replay, Selection, Shape, Target, class, convert, fetch, problem};
use std::collections::BTreeMap;

const STAMP: &str = "20260605.121400.000";
const FROM: &str = "http://results.example/runs/42";
const LAUNCH: &str = "#!/bin/bash
export MONGOOSE_DIR=/opt/mongoose/current
export RUN_TIME=900 RUN_TIME_FOR_SMALL_OBJ=1800 WAIT_TIME=60s
export DATA_NODE=192.0.2.10 DATA_NODE_2=192.0.2.11 DATA_NODE_3=192.0.2.12
export CLIENT=archived-client CLIENT_2=archived-client-2
export BUCKET=archive-bucket
export USER_ID=someone
export KEY=archived-sensitive-value
java -jar mongoose.jar --storage-net-node-addrs=$DATA_NODE,$DATA_NODE_2 \\
  --storage-auth-uid=$USER_ID --storage-auth-secret=$KEY --item-output-path=archive-bucket \\
  --run-scenario=scenarios/NAME
";

fn target() -> Target {
    Target {
        endpoints: vec![
            "http://198.51.100.1:8333".into(),
            "http://198.51.100.2:8334".into(),
        ],
        hosts: vec!["worker-1".into(), "worker-2".into()],
        bucket: "local-bucket".into(),
        driver: "s3".into(),
        label: "replay".into(),
        stamp: STAMP.into(),
        selection: Selection::default(),
    }
}

/// What becomes of a folder with a launch script and the scenario `name`.
fn replay_with(name: &str, scenario: &str, launch: &str, target: &Target) -> Replay {
    let files = BTreeMap::from([
        (
            "/runs/42/",
            format!(r#"<a href="../">..</a> <a href="run.sh">run.sh</a> <a href='{name}'>"#),
        ),
        ("/runs/42/run.sh", launch.replace("NAME", name)),
        ("/runs/42/scenario", scenario.to_owned()),
    ]);
    let archive = fetch(FROM, |url| {
        let path = url.path().replace(name, "scenario");
        let file = files.get(&*path).cloned().map(String::into_bytes);
        file.ok_or_else(|| problem(class::HTTP, format!("no {path}")))
    });
    convert(&archive.expect("an archive"), target)
}

fn replay(name: &str, scenario: &str) -> Replay {
    replay_with(name, scenario, LAUNCH, &target())
}

fn id(number: u32, operation: &str) -> String {
    format!("replay-{number:03}-{STAMP}-{operation}")
}

fn script(replay: &Replay) -> &str {
    replay.script.as_deref().unwrap_or_else(|| {
        panic!("{:?}", replay.problem());
    })
}

fn has(text: &str, parts: &[&str]) {
    for part in parts {
        assert!(text.contains(part), "no {part:?} in\n{text}");
    }
}

fn steps(steps: &[&str]) -> String {
    format!(r#"{{"steps": [{}]}}"#, steps.join(","))
}

/// A step that creates objects for a minute, with more settings.
fn create(id: &str, more: &str) -> String {
    format!(
        r#"{{"type": "load", "config": {{"test": {{"step": {{"id": "{id}", "limit": {{"time": "60"}}}}}}{more}}}}}"#
    )
}

fn command(line: &str) -> String {
    serde_json::json!({"type": "command", "value": line}).to_string()
}

#[test]
fn a_scenario_in_javascript_is_replayed() {
    let replay = replay("sanity.js", include_str!("archives/sanity.js"));
    let text = script(&replay);
    let create = id(1, "create");
    has(
        text,
        &[
            "spt.sleep(60000);",
            &format!(r#""id": "{create}""#),
            &format!(r#""id": "{}""#, id(2, "read")),
            r#""time": "1800s""#,
            r#""time": "900s""#,
            &format!(r#""file": home + "/log/{create}/items.csv""#),
            r#""path": "/local-bucket""#,
            r#""concurrency": 70"#,
            r#""verify": true"#,
            "Load.config({",
            "ReadLoad.config({",
        ],
    );
    let preflight = replay.preflight();
    has(
        &preflight,
        &[
            "  Folder: http://results.example/runs/42/\n",
            "  Format: JS\n",
            "  Endpoints: 2 configured locally\n  Archived storage nodes: 2\n  Local test hosts: 2\n",
            "  Bucket: local-bucket\n",
            &format!(
                "  MAX-W10KB -> {create}  create  size=10KB  concurrency=70  duration=1800s\n"
            ),
            "  - converted: sleep ${WAIT_TIME} (sleep converted to a pause)\n",
            "  - adapted legacy JS scenario for replay\n",
            "  - source uses unauthenticated HTTP\n",
        ],
    );
    let metadata = replay.metadata("2027-01-01T00:00:00Z", 42);
    let all = [text, &preflight, &metadata].concat();
    for old in [
        "ProcessBuilder",
        "9020",
        "archived-sensitive-value",
        "192.0.2",
        "archive-bucket",
        "archived-client",
    ] {
        assert!(!all.contains(old), "{old} in\n{all}");
    }
    let metadata: serde_json::Value = serde_json::from_str(&metadata).expect("JSON");
    assert_eq!(metadata["runId"], 42);
    assert_eq!(metadata["sourceUrl"], "http://results.example/runs/42/");
    assert_eq!(metadata["steps"][1]["archiveId"], "MAX-R10KB");
    assert_eq!(metadata["steps"][1]["concurrency"], 160);
    assert_eq!(
        replay.shape(),
        Shape {
            size: "10KB".into(),
            ..Shape::default()
        }
    );
    assert_eq!(replay.step_ids().count(), 2);
}

#[test]
fn files_of_the_archive_get_new_places() {
    let text = include_str!("archives/cpcatrm_fileprep.json");
    let replay = replay("prep.json", text);
    let create = id(1, "create");
    let list = format!(r#"home + "/log/{create}/items.csv""#);
    has(
        script(&replay),
        &[
            // The engine writes that list only if it is told to.
            &format!(r#""file": {list}"#),
            &format!(r#"spt.exec(["cp", {list}, "a"]);"#),
            &format!(
                r#"spt.exec(["cat", "a", "a", "a", "a", "a"], {{stdout: {{appendTo: {list}}}}});"#
            ),
            r#"spt.exec(["rm", "a"]);"#,
        ],
    );
    let shape = Shape {
        size: "10MB".into(),
        concurrency: 20,
        duration: "60s".into(),
        count: 0,
    };
    assert_eq!(replay.shape(), shape);

    let replay = self::replay("sed.json", include_str!("archives/sed_fileprep.json"));
    has(
        script(&replay),
        &[
            r#"spt.exec(["sed", "/^.\\{6\\}./d", home + "/log/items.w.10KB.csv"], {stdout: {to: home + "/log/items.w.10KB.csv.1"}});"#,
        ],
    );
}

#[test]
fn steps_keep_their_operation() {
    let update = replay("a.json", include_str!("archives/update_op.json"));
    has(
        script(&update),
        &[
            "UpdateLoad.config({",
            r#""type": "update""#,
            &id(1, "update"),
        ],
    );
    let sleep = replay("a.json", include_str!("archives/sleep_resolved.json"));
    has(script(&sleep), &["Load.config({", "spt.sleep(60000);"]);
}

#[test]
fn a_step_makes_its_own_directory() {
    let text = include_str!("archives/path_label_forward_reference.json");
    let text = replay("forward.json", text);
    let (read, create) = (id(1, "read"), id(2, "create"));
    let place = format!(r#"home + "/files/{create}"#);
    has(
        script(&text),
        &[
            &format!(r#"new java.io.File({place}").mkdirs();"#),
            &format!(r#""file": {place}/items.csv""#),
            &format!(r#""id": "{read}""#),
        ],
    );
    assert!(
        !script(&text).contains("home + \"/log"),
        "{}",
        script(&text)
    );
    has(
        &text.preflight(),
        &["step MAX-R10KB reads a file of the later step MAX-W10KB"],
    );
}

#[test]
fn a_file_is_that_of_the_last_step_with_its_name() {
    let output = r#", "item": {"output": {"file": "/opt/mongoose/log/A/list.csv"}}"#;
    let all = [
        create("A", output),
        command("cat /opt/mongoose/log/A/list.csv > ${MONGOOSE_DIR}/log/all.csv"),
        create("A", output),
        command(
            "cd /opt/mongoose/log/A; for i in {1..3}; do cat list.csv >> ${MONGOOSE_DIR}/log/all.csv; done; sleep 2",
        ),
    ];
    let all: Vec<_> = all.iter().map(String::as_str).collect();
    let replay = replay("twice.json", &steps(&all));
    let (one, two) = (id(1, "create"), id(2, "create"));
    has(
        script(&replay),
        &[
            &format!(r#""file": home + "/log/{one}/list.csv""#),
            &format!(
                r#"spt.exec(["cat", home + "/log/{one}/list.csv"], {{stdout: {{to: home + "/log/all.csv"}}}});"#
            ),
            &format!(r#""file": home + "/log/{two}/list.csv""#),
            &format!(
                r#"for (let i = 0; i < 3; i++) spt.exec(["cat", "list.csv"], {{cwd: home + "/log/{two}", stdout: {{appendTo: home + "/log/all.csv"}}}});"#
            ),
            "spt.sleep(2000);",
        ],
    );
}

#[test]
fn old_settings_are_known_or_reported() {
    let all = create(
        "A",
        r#", "load": {"limit": {"count": "${COUNT}", "concurrency": 8}, "generator": {"recycle": {"enabled": true}}},
           "item": {"data": {"size": "${SIZE}"}, "naming": {"radix": 36}, "input": {"path": null}},
           "output": {"metrics": {"threshold": "${NOBODY}"}},
           "storage": {"net": {"http": {"headers": {"a": "b"}}, "ssl": true}, "driver": {"type": "s3", "limit": {"queue": {"input": 0}}}},
           "scenario": {"odd": 1}"#,
    );
    let launch = LAUNCH.replace("WAIT_TIME", "SIZE=4MB COUNT=1000 WAIT_TIME");
    let replay = replay_with("old.json", &steps(&[&all]), &launch, &target());
    let text = script(&replay);
    has(
        text,
        &[
            r#""count": "1000""#,
            r#""concurrency": 8"#,
            r#""size": "4MB""#,
            r#""mode": true"#,
            r#""enabled": true"#,
        ],
    );
    assert!(
        !text.contains("threshold") && !text.contains("queue"),
        "{text}"
    );
    has(
        &replay.preflight(),
        &[
            "step A ignores unmodeled JSON config path item.naming\n",
            "step A ignores unmodeled JSON config path scenario.odd\n",
            "step A ignores unmodeled JSON config path storage.net.http\n",
            "step A has unresolved variable NOBODY in output-metrics",
            "step A archived SSL enabled=true conflicts with local endpoint scheme SSL enabled=false",
            "count=1000",
        ],
    );
}

fn refusal(replay: &Replay) -> Problem {
    assert!(replay.script.is_none(), "{:?}", replay.script);
    replay.problem().expect("a reason")
}

#[test]
fn what_no_replay_can_do_is_refused() {
    let noload = include_str!("archives/js_processbuilder_noload.js");
    for (name, text, class, part) in [
        (
            "a.json",
            include_str!("archives/external_tool.json"),
            class::COMMAND,
            "ssh ${CLIENT}",
        ),
        (
            "a.json",
            include_str!("archives/parallel.json"),
            class::PARALLEL,
            "parallel",
        ),
        (
            "a.json",
            include_str!("archives/fs_protocol.json"),
            class::PROTOCOL,
            "type fs",
        ),
        (
            "a.json",
            include_str!("archives/unknown_path_label.json"),
            class::ITEM_PATH_LABEL,
            "label MAX-W10KB",
        ),
        (
            "a.js",
            noload,
            class::JS_COMMAND,
            "scenario contains no load steps",
        ),
        ("a.json", "{", class::JSON, "parse legacy JSON scenario"),
        ("a.json", "{}", class::NO_STEPS, "no steps or jobs"),
        (
            "a.yaml",
            "",
            class::SCENARIO_FORMAT,
            "\"yaml\" is not implemented",
        ),
        (
            "a.js",
            "Load.config({}).run()",
            class::NO_LIMIT,
            "step archive-step-001 has no time or count limit",
        ),
        (
            "a.js",
            "MixedLoad.config({}).run()",
            class::JS_LOAD,
            "load factory MixedLoad",
        ),
        (
            "a.js",
            "Load.config({load: {step: {limit: {time: MINUTES}}}}).run()",
            class::VARIABLE,
            "unresolved variable MINUTES",
        ),
        (
            "a.js",
            "Load.config({odd: 1, load: {step: {limit: {time: 1}}}}).run()",
            class::SETTING,
            "unknown configuration option: odd",
        ),
        ("a.js", "let a = ;", class::SCRIPT, ""),
    ] {
        let problem = refusal(&replay(name, text));
        assert_eq!(problem.class, class, "{text}: {}", problem.text);
        has(&problem.text, &[part]);
    }
    let unresolved = LAUNCH.replace("WAIT_TIME=60s", "");
    let text = include_str!("archives/sleep_unresolved.json");
    let problem = refusal(&replay_with("a.json", text, &unresolved, &target()));
    assert_eq!(problem.class, class::VARIABLE, "{}", problem.text);

    for (line, part) in [
        ("rm -rf /", "unsupported command step: rm -rf /; "),
        ("cat a | sh", "no shell"),
        ("cat $(id)", "no shell"),
        ("cat a", "nobody would get its output"),
        (
            "cat /etc/passwd > a",
            "unsupported command argument \"/etc/passwd\"",
        ),
        ("cat ../a > b", "unsupported command argument \"../a\""),
        (
            "cat ${MONGOOSE_DIR}/../a > b",
            "unsupported command argument",
        ),
        (
            "cat a > ${MONGOOSE_DIR}/log/B/b",
            "references unknown path label B",
        ),
        (
            "cd /tmp; cat a > b",
            "unsupported command working directory: /tmp",
        ),
        ("sed 's/a/b/w /tmp/x' a > b", ""),
        ("echo $KEY > a", "needs an archived credential"),
    ] {
        let all = [create("A", ""), command(line)];
        let problem = refusal(&replay("a.json", &steps(&[&all[0], &all[1]])));
        assert_eq!(problem.class, class::COMMAND, "{line}: {}", problem.text);
        has(&problem.text, &[part]);
        assert!(!problem.text.contains("sensitive"), "{}", problem.text);
    }

    for (more, class, part) in [
        (
            r#", "item": {"output": {"file": "/tmp/a"}}"#,
            class::ITEMS,
            "outside of the results",
        ),
        (
            r#", "item": {"input": {"file": "../a"}}"#,
            class::ITEMS,
            "outside of the results",
        ),
        (
            r#", "item": {"input": {"file": "${NOBODY}/a"}}"#,
            class::VARIABLE,
            "variable NOBODY",
        ),
        (
            r#", "load": {"op": {"type": "noop"}}"#,
            class::LOAD_OPERATION,
            "\"noop\" in step A",
        ),
        (
            r#", "load": {"op": {"shuffle": "perhaps"}}"#,
            class::SETTING,
            "step A",
        ),
    ] {
        let problem = refusal(&replay("a.json", &steps(&[&create("A", more)])));
        assert_eq!(problem.class, class, "{more}: {}", problem.text);
        has(&problem.text, &[part]);
    }
}

#[test]
fn a_target_is_needed() {
    let text = steps(&[&create("A", "")]);
    let nowhere = Target {
        endpoints: Vec::new(),
        bucket: String::new(),
        ..target()
    };
    let replay = replay_with("a.json", &text, LAUNCH, &nowhere);
    assert_eq!(refusal(&replay).class, class::NO_ENDPOINTS);
    // The launch script has a bucket of its own.
    assert_eq!(replay.bucket, "archive-bucket");
    let launch = LAUNCH.replace("archive-bucket", "");
    let launch = launch.replace("--item-output-path= ", "");
    let replay = replay_with("a.json", &text, &launch, &nowhere);
    has(
        &refusal(&replay).text,
        &["bucket is required; set --bucket"],
    );
}

#[test]
fn the_way_to_the_endpoints_is_kept() {
    let text = |all: &[u32]| {
        let all = all.iter().map(|connect| {
            format!(
                "Load.config({{load: {{step: {{limit: {{time: 60}}}}}}, storage: {{net: {{endpoint: \
                 {{selection: 'round-robin', connect: {{timeoutMilliSec: {connect}}}}}}}}}}}).run();"
            )
        });
        all.collect::<String>()
    };
    let one = text(&[250, 250]);
    let replay = replay("a.js", &one);
    script(&replay);
    let found = Selection {
        mode: Some("round-robin".into()),
        connect_timeout: Some(250),
        dns_timeout: None,
    };
    assert_eq!(replay.selection, found);
    has(
        &replay.preflight(),
        &["replay uses the archived endpoint selection round-robin"],
    );

    let two = text(&[250, 300]);
    let problem = refusal(&self::replay("a.js", &two));
    assert_eq!(problem.class, class::ENDPOINT_SELECTION);
    has(
        &problem.text,
        &["different connect timeouts (250, 300 ms); set --endpoint-connect-timeout"],
    );
    let mut chosen = target();
    chosen.selection.connect_timeout = Some(9);
    script(&replay_with("a.js", &two, LAUNCH, &chosen));

    chosen.selection.mode = Some("default".into());
    let replay = replay_with("a.js", &two, LAUNCH, &chosen);
    assert_eq!(replay.selection, Selection::default());
    has(
        &replay.preflight(),
        &["--endpoint-selection default overrides"],
    );
}
