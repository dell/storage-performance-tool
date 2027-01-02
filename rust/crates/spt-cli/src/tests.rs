use super::*;
use serde_json::json;

fn args(line: &str) -> Vec<String> {
    line.split_whitespace().map(str::to_owned).collect()
}

fn s3_env() -> Environment {
    Environment(
        [
            ("S3_ENDPOINT", "https://store.example"),
            ("S3_ACCESS_KEY", "sample-id"),
            ("S3_SECRET_KEY", "sample-value"),
            ("S3_BUCKET", "sample-bucket"),
        ]
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect(),
    )
}

fn resolve(line: &str, env: Environment) -> Result<Run, String> {
    flags(&args(line))?.resolve(env)
}

fn run(line: &str) -> Run {
    resolve(line, s3_env()).unwrap()
}

#[test]
fn mock_defaults_and_short_flags() {
    let plan = resolve("run mock", Environment::default()).unwrap();
    let step = &plan.steps[0];
    assert_eq!(step.class, "Load");
    assert_eq!(
        step.overlay["storage"]["driver"],
        json!({"type":"dummy-mock","limit":{"concurrency":1}})
    );
    assert_eq!(step.overlay["item"]["data"]["size"], "1MB");
    assert_eq!(step.overlay["load"]["op"]["limit"]["count"], 100);
    let plan = run(
        "run dummy-mock -t4 -o 1KiB -d 5s --headless --minimal --label a/b --auto-terminate-seconds 8",
    );
    assert!(plan.headless && plan.minimal);
    assert_eq!(plan.auto_terminate_seconds, 8);
    let overlay = &plan.steps[0].overlay;
    assert_eq!(overlay["load"]["step"]["limit"]["time"], "5s");
    assert!(overlay["load"]["op"]["limit"].is_null());
    assert!(
        overlay["load"]["step"]["id"]
            .as_str()
            .unwrap()
            .starts_with("a_b-001-")
    );
    assert_eq!(overlay["storage"]["driver"]["limit"]["concurrency"], 4);
    assert!(!plan.engine_args.iter().any(|arg| arg.contains("sample-")));
    assert!(help().contains("--endpoints"));
}

#[test]
fn each_run_has_its_own_results_directory() {
    let output = |line: &str| run(line).output;
    let is_below = |path: PathBuf, root: &str| {
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        assert!(name.starts_with("x-20") && name.len() == 21, "{name}");
        assert_eq!(path.parent().unwrap(), Path::new(root));
    };
    is_below(output("run mock --label x"), "./results");
    is_below(
        output("run mock --label x --results-dir some/where"),
        "some/where",
    );
    assert_eq!(
        output("run mock --label x --log-dir some/where"),
        Path::new("some/where")
    );
    let env = |line: &str| {
        let env = Environment([("SPT_LOG_DIR".into(), "from-env".into())].into());
        resolve(line, env).unwrap().output
    };
    assert_eq!(env("run mock"), Path::new("from-env"));
    is_below(env("run mock --label x --results-dir given"), "given");
    for line in ["run mock --log-dir=", "run mock --results-dir="] {
        assert!(resolve(line, s3_env()).is_err(), "{line}");
    }
}

#[test]
fn results_repeat_the_options_without_secrets() {
    let params = |line: &str| {
        let params = run(line).params;
        let text = serde_json::to_string(&params).unwrap();
        assert!(
            !text.contains("sample-id") && !text.contains("sample-value"),
            "{text}"
        );
        let given = serde_json::to_value(&params.scenario_params).unwrap();
        assert!(given["RunID"].as_i64().unwrap() > 0);
        (params.workload_type, given)
    };
    // Those that differ from a run without any.
    let given = |line: &str| {
        let (workload, given) = params(line);
        let none = serde_json::to_value(spt_results::Workload::default()).unwrap();
        let given = given.as_object().unwrap().clone().into_iter();
        let given = given.filter(|(name, value)| name != "RunID" && *value != none[name]);
        (workload, Value::Object(given.collect()))
    };
    let (workload, read) = given(
        "run get -d 10s -t 8 -e https://a:9000,https://b:9000, --interfaces eth0,eth1 --slice-endpoints",
    );
    assert_eq!(workload, "read");
    assert_eq!(
        read,
        json!({
            "Endpoints": ["https://a:9000", "https://b:9000"], "Bucket": "sample-bucket", "Threads": 8, "S3Driver": "default",
            "ObjectSize": "1MB", "Duration": "10s", "SliceEndpoints": true, "Interfaces": ["eth0", "eth1"],
        })
    );
    assert_eq!(given("run read --range-size 4KiB").1["Cleanup"], true);
    assert_eq!(given("run read --range-size 4KiB").1["RangeSize"], "4KiB");
    let common = json!({"Endpoints": ["https://store.example"], "Bucket": "sample-bucket", "Threads": 1, "S3Driver": "default"});
    let with = |more: Value| {
        let mut all = common.clone();
        all.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        all
    };
    for (line, more) in [
        (
            "run write -n 7 --bucket-count 3 --s3-driver aws",
            json!({"ObjectSize": "1MB", "ObjectCount": 7, "BucketCount": 3, "S3Driver": "aws"}),
        ),
        (
            "run write --cleanup --buckets one,two --use-rdma",
            json!({"ObjectSize": "1MB", "Cleanup": true, "Bucket": "one", "BucketCount": 2, "BucketNames": ["one", "two"], "S3Driver": "rdma"}),
        ),
        (
            "run read --items-file a.csv -n 3",
            json!({"ObjectCount": 3}),
        ),
        (
            "run read --items-file a.csv -n 3 -o 4KB",
            json!({"ObjectCount": 3, "ObjectSize": "4KB"}),
        ),
        ("run delete --items-file a.csv -o 4KB", json!({})),
        (
            "run delete --delete-existing --prefix a/ -o 4KB",
            json!({"Prefix": "a/"}),
        ),
        (
            "run write --items-file a.csv -n 3",
            json!({"ObjectCount": 3, "ObjectSize": "1MB"}),
        ),
        (
            "run mixed -d 5s --read-items-file a.csv --get-distrib 50 --stat-distrib 50 --put-distrib 0 --delete-distrib 0",
            json!({"Duration": "5s", "GetDistrib": 50, "StatDistrib": 50}),
        ),
        (
            "run delete -n 300 --prefix a/ --cleanup",
            json!({"ObjectSize": "1KB", "ObjectCount": 300, "Prefix": "a/", "Cleanup": true}),
        ),
        ("run list --prefix a/", json!({"Prefix": "a/"})),
        (
            "run mixed -d 5s --get-distrib 50 --stat-distrib 20 --put-distrib 30 --delete-distrib 0",
            json!({"ObjectSize": "1MB", "Duration": "5s", "GetDistrib": 50, "StatDistrib": 20, "PutDistrib": 30}),
        ),
    ] {
        assert_eq!(given(line).1, with(more), "{line}");
    }
    let (workload, tables) = given("run tables --table-bucket lake -t 4");
    assert_eq!(
        (&*workload, tables),
        (
            "tables",
            json!({"Endpoints": ["https://store.example"], "Bucket": "lake"})
        )
    );
    assert_eq!(
        given("run mock -t 2").1,
        json!({"Threads": 2, "ObjectSize": "1MB"})
    );
}

#[test]
fn seeded_read_reuses_exact_inventory_and_counts_past_seed() {
    let plan = run(
        "run read --seed-objects 2 -n 5 --cleanup --log-dir out --read-phase-pause-seconds 1 --shuffle --shuffle-batch-size 12",
    );
    let pauses: Vec<_> = plan.steps.iter().map(|step| step.pause_seconds).collect();
    assert_eq!(pauses, [0, 1, 1]);
    assert_eq!(
        plan.steps
            .iter()
            .map(|step| step.class.as_str())
            .collect::<Vec<_>>(),
        ["PreconditionLoad", "ReadLoad", "DeleteLoad"]
    );
    let seed = &plan.steps[0].overlay;
    let read = &plan.steps[1].overlay;
    let delete = &plan.steps[2].overlay;
    let file = Path::new("out/log")
        .join(seed["load"]["step"]["id"].as_str().unwrap())
        .join("items.csv");
    assert_eq!(seed["item"]["output"]["file"], json!(file));
    assert_eq!(seed["load"]["op"]["limit"]["count"], 2);
    assert_eq!(read["load"]["op"]["limit"]["count"], 5);
    assert_eq!(read["load"]["op"]["recycle"], json!({"mode":true}));
    assert_eq!(read["load"]["batch"]["size"], 12);
    assert!(delete["load"]["op"]["limit"].is_null());
    assert!(delete["load"]["op"]["recycle"].is_null());
    for phase in [read, delete] {
        assert_eq!(phase["item"]["input"]["file"], json!(file));
        assert_eq!(phase["storage"]["targetBucket"]["provision"], false);
        assert!(phase["item"]["output"]["file"].is_null());
    }
}

#[test]
fn reads_default_to_one_minute_and_external_items_skip_seed() {
    let default = run("run read");
    assert_eq!(default.steps.len(), 3);
    assert_eq!(
        default.steps[0].overlay["load"]["op"]["limit"]["count"],
        2500
    );
    assert_eq!(
        default.steps[1].overlay["load"]["step"]["limit"]["time"],
        "60s"
    );
    let plan = run("run get -d 2m --items-file input.csv --save-items");
    assert_eq!(plan.steps.len(), 1);
    assert_eq!(plan.warnings.len(), 1);
    let read = &plan.steps[0].overlay;
    assert_eq!(read["load"]["step"]["limit"]["time"], "2m");
    assert_eq!(read["load"]["op"]["recycle"]["mode"], true);
    assert!(read["load"]["op"]["limit"].is_null());
    assert_eq!(read["item"]["input"]["file"], "input.csv");
    let cleanup = run("run read -n 2 --items-file input.csv --cleanup");
    assert_eq!(
        cleanup.steps[1].overlay["item"]["input"]["file"],
        "input.csv"
    );
}

#[test]
fn write_prefix_and_inventory_scope() {
    let default = run("run write");
    assert_eq!(
        default.steps[0].overlay["load"]["op"]["limit"]["count"],
        1000
    );
    assert!(default.steps[0].overlay["item"]["output"]["file"].is_null());
    let plan = run(
        "run put --cleanup --prefix /my-dir/ -n 5 --prefix-shards 0 -o 8KiB --provision-target-bucket=false",
    );
    let write = &plan.steps[0].overlay;
    let delete = &plan.steps[1].overlay;
    assert_eq!(plan.steps[1].pause_seconds, 10);
    assert_eq!(json!(plan.temporary_items), write["item"]["output"]["file"]);
    assert_eq!(write["item"]["data"]["size"], "8KiB");
    assert_eq!(write["item"]["naming"]["prefix"], "my-dir/");
    assert_eq!(write["item"]["output"]["path"], "/sample-bucket");
    assert_eq!(
        write["item"]["output"]["file"],
        delete["item"]["input"]["file"]
    );
    assert!(delete["item"]["naming"].is_null());
    assert!(
        plan.engine_args
            .contains(&"--storage-targetBucket-provision=false".into())
    );
    assert!(
        !plan
            .engine_args
            .iter()
            .any(|arg| arg.starts_with("--item-naming-shards"))
    );
    let save = run("run write --save-items -d 3s");
    assert!(save.steps[0].overlay["item"]["output"]["file"].is_string());
    assert_eq!(save.steps.len(), 1);
    assert!(
        run("run write --cleanup --save-items")
            .temporary_items
            .is_none()
    );
    assert!(
        run("run read --items-file input.csv --cleanup")
            .temporary_items
            .is_none()
    );
}

#[test]
fn env_and_flag_precedence() {
    let mut env = s3_env();
    env.0.insert(
        "S3_ENDPOINTS".into(),
        "https://a.example,https://a.example:443".into(),
    );
    env.0.insert("S3_BUCKETS".into(), "list".into());
    env.0.insert("THREADS".into(), "3".into());
    env.0.insert(
        "SPT_ENGINE_OVERRIDES".into(),
        "load.op.limit.rate=20; storage.driver.threads=4".into(),
    );
    let plan = resolve("run write", env).unwrap();
    assert_eq!(plan.warnings.len(), 1);
    assert_eq!(plan.steps[0].overlay["item"]["output"]["path"], "/list");
    for value in [
        "--storage-net-node-addrs=a.example",
        "--storage-net-node-port=443",
        "--storage-net-ssl-enabled=true",
        "--item-naming-shards=3",
        "--load-op-limit-rate=20",
        "--storage-driver-threads=4",
    ] {
        assert!(plan.engine_args.iter().any(|a| a == value));
    }
    let mut env = s3_env();
    env.0.insert("S3_BUCKETS".into(), "one,two".into());
    env.0.insert("THREADS".into(), "invalid".into());
    env.0
        .insert("SPT_ENGINE_OVERRIDES".into(), "invalid".into());
    let plan = resolve("run write -b chosen --endpoint http://a.example -e http://a.example:80 -a key -s data=42 -t 8 --s3-driver netty --engine-override storage.region=us-east-1",env).unwrap();
    assert_eq!(plan.steps[0].overlay["item"]["output"]["path"], "/chosen");
    assert!(
        plan.engine_args
            .contains(&"--storage-net-node-addrs=a.example".into())
    );
    assert!(
        plan.engine_args
            .contains(&"--storage-net-node-port=80".into())
    );
    assert!(
        plan.engine_args
            .contains(&"--storage-auth-secret=data=42".into())
    );
    assert!(!plan.steps[0].overlay.to_string().contains("data=42"));
}

#[test]
fn select_worker_sessions_only_for_remote_multi_host_or_placed_runs() {
    for args in [
        "run mock --test-hosts --bad",
        "run mock --test-hosts host --worker-stage-dir relative",
        "run mock --test-hosts host --ssh-config relative",
        "run mock --cgroup-slice bad",
        "run mock --hosts 127.0.0.1,localhost",
        "run mock --min-hosts 2",
        "run mock --attach-existing",
        "run mock --api-port 0",
        "run mock --api-port 65536",
        "run --scenario a.js --generate-only",
        "run --scenario a.js --keep-scenario",
        "run mock --engine-override load.step.node.addrs=outside.example",
    ] {
        assert!(resolve(args, Environment::default()).is_err());
    }
    let hosts = || Environment([("HOSTS".into(), "a@outside.example,localhost".into())].into());
    let fleet = resolve("run mock --min-hosts 1", hosts())
        .unwrap()
        .fleet
        .unwrap();
    assert_eq!(fleet.hosts[0].address, "outside.example");
    assert_eq!(fleet.hosts[0].label, "a@outside.example");
    assert!(fleet.hosts[1].local);
    assert_eq!(fleet.minimum, 1);
    assert!(run("run mock --test-hosts outside.example").fleet.is_some());
    assert!(run("run mock --cgroup-slice bench.slice").fleet.is_some());
    assert!(
        resolve("run mock --test-hosts localhost", hosts())
            .unwrap()
            .fleet
            .is_none()
    );
    let legacy = Environment([("WORKER_HOSTS".into(), "outside.example".into())].into());
    assert!(resolve("run mock", legacy).is_err());
}

#[test]
fn scripts_only_get_explicit_setters() {
    let mut env = s3_env();
    env.0.insert(
        "SPT_ENGINE_OVERRIDES".into(),
        "storage.auth.secret=sample-value".into(),
    );
    let run = resolve(
        "run --scenario example.js --engine-override load.op.limit.count=2",
        env,
    )
    .unwrap();
    assert!(run.steps.is_empty());
    assert_eq!(run.script, Some("example.js".into()));
    assert_eq!(run.engine_args, ["--load-op-limit-count=2"]);
}

#[test]
fn a_mock_run_deletes_what_it_creates() {
    for (line, count) in [("run mock --cleanup", 100), ("run mock --cleanup -n 7", 7)] {
        let plan = run(line);
        let [step] = &*plan.steps else {
            panic!("one step")
        };
        assert_eq!(step.class, "PipelineLoad");
        assert_eq!(step.overlay["load"]["op"]["limit"]["count"], count);
        let types = step.loads.iter().map(|load| &load["load"]["op"]["type"]);
        assert_eq!(types.collect::<Vec<_>>(), [&json!(null), &json!("delete")]);
        assert!(plan.warnings.is_empty());
    }
    let plan = run("run mock --cleanup -d 2s");
    assert_eq!((plan.steps.len(), &*plan.steps[0].class), (1, "Load"));
    assert!(plan.steps[0].loads.is_empty() && plan.warnings.len() == 1);
}

#[test]
fn a_read_repeats_its_objects_unless_told_otherwise() {
    let read = |flags: &str| {
        let plan = run(&format!("run read -n 5 {flags}"));
        let read = (plan.steps.iter()).find(|step| step.class == "ReadLoad");
        let op = &read.unwrap().overlay["load"]["op"];
        let random = op.get("randomItems").cloned().unwrap_or_default();
        (op["recycle"]["mode"].clone(), random)
    };
    let recycle = "--engine-override load.op.recycle.mode";
    for files in ["", "--items-file a.csv"] {
        for (flags, mode) in [
            (String::new(), true),
            (format!("{recycle}=false"), false),
            (format!("{recycle}=FALSE"), false),
            (format!("{recycle}=\"false\""), false),
            (format!("{recycle}='false'"), false),
            (format!("{recycle}=\"f\\x61lse\""), false),
            (format!("{recycle}=true"), true),
            (format!("{recycle}=false {recycle}=true"), true),
        ] {
            assert_eq!(
                read(&format!("{files} {flags}")),
                (json!(mode), json!(null))
            );
        }
        let random = format!("{files} --random-objects=false");
        assert_eq!(read(&random), (json!(true), json!(null)));
        let random = format!("{files} --random-objects");
        assert_eq!(read(&random), (json!(false), json!(true)));
        let random = format!("{random} {recycle}=false");
        assert_eq!(read(&random), (json!(false), json!(true)));
        // The last one counts, whatever its name.
        let shuffle = "--engine-override load.op.shuffle=true --engine-override";
        let random = format!("{random} {shuffle} load-generator-shuffle=false");
        assert_eq!(read(&random), (json!(false), json!(true)));
    }
    let seeded = run("run read -n 5 --random-objects --cleanup");
    for step in [&seeded.steps[0], &seeded.steps[2]] {
        assert!(step.overlay["load"]["op"]["randomItems"].is_null());
    }
    assert!(seeded.params.scenario_params.read_random_objects);
    for (line, reason) in [
        ("read --random-objects --shuffle", "with --shuffle"),
        (
            "mixed -d 1s --random-objects",
            "already choose their objects",
        ),
        ("write --random-objects", "not supported for write"),
        ("write --random-objects=false", "not supported for write"),
        ("mixed -d 1s --random-objects=false", "already choose"),
        ("list --random-objects", "not supported for list"),
        (
            "read-verify --random-objects",
            "not supported for read-verify",
        ),
        (
            "read --random-objects --engine-override load.op.shuffle=true",
            "load.op.shuffle=true",
        ),
        (
            "read --random-objects --engine-override load-generator-shuffle=true",
            "load.op.shuffle=true",
        ),
        (
            "read --random-objects --engine-override load.op.recycle.mode=True",
            "load.op.recycle.mode=true",
        ),
        (
            "read --engine-override load.op.randomItems=false",
            "Use --random-objects",
        ),
        (
            "write --engine-override load-op-randomItems=true",
            "Use --random-objects",
        ),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err();
        assert!(
            error.as_ref().is_some_and(|e| e.contains(reason)),
            "{line}: {error:?}"
        );
    }
    assert!(resolve("run --scenario a.js --random-objects", s3_env()).is_err());
}

#[test]
fn invalid_arguments_never_echo_values() {
    for line in [
        "run mock -n 1 -d 2s",
        "run mock -t 0",
        "run mock -d 0s",
        "run mock -d 9w",
        "run mock -o 9EiB",
        "run read --prefix private",
        "run read --shuffle-batch-size 3",
        "run write --s3-driver aws --interfaces lo",
        "run write --auth-version 3",
        "run write -e http://a,https://b",
        "run write -e http://private@host",
        "run write -e http://host:65536",
        "run write --engine-override private",
        "run write --secret-key private --bad=private",
        "run write --threads private",
        "run mock --spt-image private",
        "run mock --scenario private.js",
        "run --scenario private.py",
        "run --scenario private.groovy",
    ] {
        let error = resolve(line, s3_env()).err().expect(line);
        assert!(!error.contains("private"));
    }
    assert!(resolve("run write", Environment::default()).is_err());
}

#[test]
fn data_settings_and_ignored_options() {
    let mut env = s3_env();
    env.0
        .insert("SPT_OBJECT_DATA_COMPRESSIBILITY".into(), "20.5".into());
    env.0
        .insert("SPT_OBJECT_DATA_DEDUPABLE".into(), "true".into());
    env.0.insert("SPT_PART_SIZE".into(), "8MiB".into());
    let plan = resolve("run read --items-file data.csv -n 5 --object-data-dedupable=false --verbose --auto-results=false",env).unwrap();
    assert!(
        plan.engine_args
            .contains(&"--item-data-input-compressibility=20.5".into())
    );
    assert!(
        plan.engine_args
            .contains(&"--item-data-dedupable=false".into())
    );
    assert_eq!(plan.warnings.len(), 2);
    assert!(resolve("run write --object-data-compressibility NaN", s3_env()).is_err());
}

#[test]
fn a_run_can_store_and_read_objects_in_parts() {
    let with = |line: &str, size: &str| {
        let mut env = s3_env();
        env.0.insert("SPT_PART_SIZE".into(), size.into());
        resolve(line, env)
    };
    let threshold = |step: &Step| step.overlay["item"]["data"]["ranges"]["threshold"].clone();
    let limits = |step: &Step| step.overlay["storage"]["driver"]["limit"]["multipart"].clone();
    let plan = run(
        "run write -o 10MB --part-size 4MiB --mpu-concurrent-objects 2 --mpu-concurrent-parts=3",
    );
    assert!(plan.warnings.is_empty() && plan.notes.is_empty());
    assert_eq!(threshold(&plan.steps[0]), "4MiB");
    assert_eq!(limits(&plan.steps[0]), json!({"objects":2, "parts":3}));
    let plan = with("run write -o 10MB", " 4MiB ").unwrap();
    assert_eq!(threshold(&plan.steps[0]), "4MiB");
    assert_eq!(limits(&plan.steps[0]), Value::Null);
    // An empty flag is one.
    let plan = with("run write -o 10MB --part-size=", "4MiB").unwrap();
    assert_eq!(threshold(&plan.steps[0]), Value::Null);
    // The seed and the reads that follow.
    let plan = with("run read -o 10MB --seed-objects 3 -n 9", "4MiB").unwrap();
    assert!(plan.steps.iter().take(2).all(|s| threshold(s) == "4MiB"));
    // Objects of 1MB do not need any.
    let plan = run("run write --part-size 4MiB");
    assert_eq!(
        plan.warnings,
        ["no object is in parts of 4MiB, as all of them have 1MB"]
    );
    for (line, reason) in [
        ("write --part-size 0", "Use a positive size"),
        ("write --part-size x", "Use a positive size"),
        (
            "write -o 4MB --part-size 4MiB",
            "--part-size (4MiB) must be smaller than --object-size (4MB)",
        ),
        (
            "write --mpu-concurrent-objects 1",
            "--mpu-concurrent-objects can only be used when --part-size",
        ),
        (
            "write --mpu-concurrent-parts 1",
            "--mpu-concurrent-parts can only be used when --part-size",
        ),
        (
            "write -o 9MB --part-size 4MiB --mpu-concurrent-parts=-1",
            "invalid or missing value for --mpu-concurrent-parts",
        ),
        (
            "read-verify --mpu-concurrent-parts 0",
            "--mpu-concurrent-parts is not supported for read-verify",
        ),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err();
        let error = error.unwrap_or_else(|| panic!("{line} is accepted"));
        assert!(error.contains(reason), "{line}: {error}");
    }
    assert!(with("run write -o 4MB", "4MiB").is_err());
    assert!(with("run read-verify", "4MiB").is_err());
    assert!(resolve("run read-verify --part-size 4MiB", s3_env()).is_err());
    assert!(with("run read-verify --part-size=", "4MiB").is_ok());
    assert!(resolve("run --scenario a.js --mpu-concurrent-parts 1", s3_env()).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn only_the_written_objects_of_a_verification_are_in_parts() {
    let plan = run("run write-verify -o 10MB --part-size 4MiB --checksum sha256 --cleanup");
    let sizes: Vec<_> = plan
        .steps
        .iter()
        .map(|step| step.overlay["item"]["data"]["ranges"]["threshold"].clone())
        .collect();
    assert_eq!(sizes, [json!("4MiB"), Value::Null, Value::Null]);
    assert_eq!(plan.notes.len(), 2);
    assert!(plan.notes[0].contains("fully pre-hashed before multipart initiation"));
    assert!(plan.notes[1].contains("additional payload digest pass"));
    // The default objects are too small for that.
    let plan = run("run write-verify --part-size 4MiB --checksum sha256");
    assert!(plan.notes.is_empty(), "{:?}", plan.notes);
}

#[test]
fn a_run_says_why_it_ignores_a_part_size() {
    const OVERRIDE: &str = "--engine-override item.data.ranges.threshold=1MB";
    for (line, warning) in [
        (
            "read --items-file a.csv --mpu-concurrent-parts 2",
            "read --items-file ignores SPT_PART_SIZE=8MiB and --mpu-concurrent-parts: each object is read whole",
        ),
        (
            "read --items-file a.csv --part-size 4MiB --mpu-concurrent-parts 2 --mpu-concurrent-objects 1",
            "read --items-file ignores --part-size 4MiB, --mpu-concurrent-objects and --mpu-concurrent-parts: each object is read whole",
        ),
        // That of the environment may be for other runs.
        (
            "read --items-file a.csv --range-size 1 -o 1MB",
            "read --items-file ignores SPT_PART_SIZE=8MiB: each object is read whole",
        ),
        (
            "mixed -d 1s",
            "mixed ignores SPT_PART_SIZE=8MiB: its seed and CREATE operations send single PUTs and its READs whole GETs",
        ),
        (
            "mixed -d 1s --put-distrib 0 --delete-distrib 0 --get-distrib 70",
            "mixed ignores SPT_PART_SIZE=8MiB: its seed sends single PUTs and its READs whole GETs",
        ),
        (
            "mixed -d 1s --get-distrib 0 --stat-distrib 75 --read-items-file a.csv",
            "mixed ignores SPT_PART_SIZE=8MiB: its CREATE operations send single PUTs",
        ),
        (
            "delete",
            "delete ignores SPT_PART_SIZE=8MiB: its seed sends single PUTs",
        ),
        (
            "mock",
            "mock ignores SPT_PART_SIZE=8MiB: it sends no PUT or GET that a part size applies to",
        ),
    ] {
        let mut env = s3_env();
        env.0.insert("SPT_PART_SIZE".into(), "8MiB".into());
        let plan = resolve(&format!("run {line}"), env).unwrap();
        assert_eq!(plan.warnings, [warning], "{line}");
        for step in &plan.steps {
            assert_eq!(step.overlay["item"]["data"]["ranges"], Value::Null);
            let limits = &step.overlay["storage"]["driver"]["limit"]["multipart"];
            assert_eq!(*limits, Value::Null);
        }
    }
    let plan = run(&format!(
        "run mixed -d 1s -o 4MB --part-size 2MiB --mpu-concurrent-parts 2 {OVERRIDE}"
    ));
    assert_eq!(
        plan.warnings,
        [
            "mixed ignores --part-size 2MiB: the engine override of item.data.ranges.threshold applies instead"
        ]
    );
    for step in &plan.steps {
        let limits = &step.overlay["storage"]["driver"]["limit"]["multipart"];
        assert_eq!(*limits, json!({"parts":2}));
    }
}

#[cfg(unix)]
#[test]
fn process_and_dotenv_precedence() {
    // A separate process avoids changing the environment or cwd of concurrent tests.
    use std::{env, fs, process::Command};
    if env::var_os("SPT_CLI_TEST_CHILD").is_some() {
        let plan = parse(&args("run write --region chosen")).unwrap();
        assert_eq!(plan.steps[0].overlay["item"]["output"]["path"], "/local");
        assert_eq!(
            plan.steps[0].overlay["storage"]["driver"]["limit"]["concurrency"],
            3
        );
        assert!(plan.engine_args.contains(&"--storage-region=chosen".into()));
        assert!(
            plan.engine_args
                .contains(&"--storage-net-node-addrs=example.org".into())
        );
        assert!(env::var_os("S3_SECRET_KEY").is_none());
        fs::write(".env", "HOSTS=outside.example\n").unwrap();
        assert_eq!(
            parse(&args("run mock")).unwrap().fleet.unwrap().hosts[0].address,
            "outside.example"
        );
        assert!(parse(&args("run mock --test-hosts 127.0.0.1")).is_ok());
        fs::write(".env", "S3_SECRET_KEY='private\n").unwrap();
        let err = parse(&args("run write")).err().unwrap();
        assert!(!err.contains("private"));
        return;
    }
    let home = env::temp_dir().join(format!("spt-cli-env-{}", std::process::id()));
    let cwd = home.join("cwd");
    fs::create_dir(&home).unwrap();
    fs::create_dir(&cwd).unwrap();
    fs::write(home.join(".env"),"NAME=example.org\nS3_ENDPOINT=https://${NAME}\nS3_ACCESS_KEY=sample-id\nS3_SECRET_KEY='example value'\nS3_BUCKET=home\nTHREADS=1\n").unwrap();
    fs::write(cwd.join(".env"), "S3_BUCKET=local\nTHREADS=2\n").unwrap();
    let status = Command::new(env::current_exe().unwrap())
        .env_clear()
        .env("SPT_CLI_TEST_CHILD", "1")
        .env("HOME", &home)
        .env("THREADS", "3")
        .env("S3_REGION", "env")
        .current_dir(&cwd)
        .args(["--exact", "tests::process_and_dotenv_precedence"])
        .status()
        .unwrap();
    fs::remove_dir_all(home).unwrap();
    assert!(status.success());
}

#[test]
fn time_units_and_config_expressions_survive_planning() {
    for duration in ["9", "2D", "3.minutes", "1h"] {
        let plan = run(&format!("run mock -d {duration}"));
        assert_eq!(
            plan.steps[0].overlay["load"]["step"]["limit"]["time"],
            duration
        );
    }
    for args in [
        "run write -o %{size}",
        "run read -d 500ms",
        "run read --endpoints https://a.example,http://b.example",
        "run write -e ,",
    ] {
        assert!(resolve(args, s3_env()).is_err(), "{args}");
    }
}

#[test]
fn cli_object_size_uses_engine_fractions_and_trims_only_outer_whitespace() {
    let mut argv = args("run mock -o");
    argv.push(" 1.5MiB ".to_string());
    let plan = flags(&argv)
        .unwrap()
        .resolve(Environment::default())
        .unwrap();
    assert_eq!(plan.steps[0].overlay["item"]["data"]["size"], "1.5MiB");
    for size in ["4 KiB", "8EiB", "4Q", "1 0K", "0.1B"] {
        *argv.last_mut().unwrap() = size.into();
        let result = flags(&argv).unwrap().resolve(Environment::default());
        assert!(result.is_err_and(|e| e.contains("--object-size")));
    }
}

#[test]
fn local_nic_settings_keep_ports_and_clear_the_profile() {
    let mut env = s3_env();
    env.0.insert("SPT_INTERFACES".into(), "auto".into());
    let preview = resolve("run write -n 8 -e http://a,http://b:9001,http://a", env).unwrap();
    assert!(
        preview
            .engine_args
            .contains(&"--storage-net-node-addrs=a:80,b:9001".into())
    );
    assert!(
        preview
            .engine_args
            .contains(&"--storage-net-interfaces=auto".into())
    );
    let mut env = s3_env();
    env.0.insert("SPT_INTERFACES".into(), "lo".into());
    let plain = resolve("run write -n 4 --interfaces=", env).unwrap();
    assert!(!plain.engine_args.iter().any(|s| s.contains("interfaces")));
    for bad in [
        "run mock --interfaces lo",
        "run write --interfaces lo --engine-override storage.net.interfaces=",
        "run write --interfaces auto,lo",
        "run write --host-interfaces absent=lo --test-hosts host",
        "run write --host-interfaces host=lo --host-interfaces HOST=none --test-hosts host",
        "run mock --host-interfaces localhost=lo",
    ] {
        assert!(resolve(bad, s3_env()).is_err());
    }
}

#[test]
fn an_override_keeps_the_names_of_headers_and_arguments() {
    let r = run(
        "run write -n 1 --engine-override storage.net.http.headers.x-amz-acl=private \
         --engine-override storage.net.http.uri.args.b.c=0012 \
         --engine-override storage.net.http.uri.args.d%20~=1",
    );
    for arg in [
        "--storage-net-http-headers-x-amz-acl=private",
        "--storage-net-http-uri-args-b.c=0012",
        "--storage-net-http-uri-args-d%20~=1",
    ] {
        assert!(r.engine_args.contains(&arg.to_owned()), "{arg}");
    }
    for name in ["", "a b", "a,b"] {
        let line = format!("run write -n 1 --engine-override storage.net.http.headers.{name}=1");
        assert!(resolve(&line, s3_env()).is_err(), "{name}");
    }
}

#[test]
fn a_checksum_is_a_flag_or_in_the_environment() {
    let setting = |line: &str, env: Environment| {
        let run = resolve(line, env)?;
        let all = run.engine_args.into_iter();
        Ok::<_, String>(all.filter(|a| a.contains("checksum")).collect::<Vec<_>>())
    };
    let given = |name: &str| {
        let mut env = s3_env();
        env.0.insert("SPT_CHECKSUM".into(), name.into());
        env
    };
    let expected = |name| {
        [
            "--storage-checksum-enabled=true".to_owned(),
            format!("--storage-checksum-algorithm={name}"),
        ]
    };
    let line = "run write -n 1";
    assert!(setting(line, s3_env()).unwrap().is_empty());
    assert_eq!(setting(line, given(" CRC32 ")).unwrap(), expected("crc32"));
    let flag = format!("{line} --checksum Crc64-Nvme");
    let found = setting(&flag, given("sha1")).unwrap();
    assert_eq!(found, expected("crc64-nvme"));
    assert!(setting(line, given("md5")).is_err());
    assert!(setting("run --scenario a.js --checksum crc32", s3_env()).is_err());
}

#[test]
fn nic_overrides_follow_host_identity_and_respect_profile_precedence() {
    let mut env = s3_env();
    env.0.insert(
        "SPT_HOST_INTERFACES".into(),
        " first=none;;\r\nlocalhost=lo;".into(),
    );
    let line = "run write -n 4 --test-hosts first,localhost --interfaces auto --slice-endpoints";
    let r = resolve(line, env).unwrap();
    assert!(r.host_interfaces["first"].is_empty());
    assert_eq!(r.host_interfaces["127.0.0.1"], ["lo"]);
    assert!(
        r.engine_args
            .contains(&"--storage-net-node-slice=true".to_string())
    );
    let mut env = s3_env();
    env.0
        .insert("SPT_HOST_INTERFACES".into(), "unused=lo".into());
    let r = resolve(
        "run read -n 3 --interfaces auto --host-interfaces localhost=none",
        env,
    )
    .unwrap();
    assert!(r.fleet.is_none());
    assert!(
        !r.engine_args
            .iter()
            .any(|a| a.starts_with("--storage-net-interfaces="))
    );
}

fn setting<'a>(run: &'a Run, key: &str) -> Option<&'a str> {
    let prefix = format!("--storage-{key}=");
    run.engine_args
        .iter()
        .find_map(|arg| arg.strip_prefix(&prefix))
}

#[test]
fn rdma_options_match_the_v5_settings() {
    let run = resolve(
        "run write -e http://a:9000,http://b:9000 --use-rdma --rdma-threshold 256KiB \
         --rdma-timeout-ms=500 --rdma-buffer-pool=false --rdma-pool-shortfall warn \
         --rdma-copy-threads 4 --rdma-pool-budget 8GiB --rdma-device mlx5_1 --rdma-log-level INFO",
        s3_env(),
    )
    .unwrap();
    assert_eq!(run.steps[0].overlay["storage"]["driver"]["type"], "s3-rdma");
    for (key, value) in [
        ("rdma-enabled", "true"),
        ("rdma-thresholdBytes", "262144"),
        ("rdma-timeoutMs", "500"),
        ("rdma-bufferPool", "false"),
        ("rdma-poolShortfall", "warn"),
        ("rdma-copyThreads", "4"),
        ("rdma-poolBudget", "8589934592"),
        ("rdma-device", "mlx5_1"),
        ("rdma-localIp", ""),
        ("rdma-fallback", "false"),
        ("rdma-allowMissingBytesHeader", "false"),
        ("net-node-addrs", "a:9000,b:9000"),
    ] {
        assert_eq!(setting(&run, key), Some(value), "{key}");
    }
    assert_eq!(run.warnings.len(), 1);

    let mut env = s3_env();
    for (key, value) in [
        ("SPT_S3_DRIVER", "rdma"),
        ("RDMA_THRESHOLD_BYTES", "0"),
        ("RDMA_FALLBACK_ENABLED", "1"),
        ("RDMA_TIMEOUT_MS", "7"),
        ("RDMA_LOCAL_IP", "10.0.0.1"),
        ("RDMA_ALLOW_MISSING_BYTES_HEADER", "T"),
        ("RDMA_BUFFER_POOL", "f"),
        ("RDMA_COPY_THREADS", "2"),
        ("RDMA_POOL_SHORTFALL", "warn"),
    ] {
        env.0.insert(key.into(), value.into());
    }
    // A flag wins over the environment.
    let run = resolve("run read --rdma-fallback=false", env).unwrap();
    assert_eq!(
        run.steps.last().unwrap().overlay["storage"]["driver"]["type"],
        "s3-rdma"
    );
    for (key, value) in [
        ("rdma-thresholdBytes", "0"),
        ("rdma-fallback", "false"),
        ("rdma-timeoutMs", "7"),
        ("rdma-localIp", "10.0.0.1"),
        ("rdma-allowMissingBytesHeader", "true"),
        ("rdma-bufferPool", "false"),
        ("rdma-copyThreads", "2"),
        ("rdma-poolShortfall", "warn"),
    ] {
        assert_eq!(setting(&run, key), Some(value), "{key}");
    }
}

#[test]
fn rdma_selection_rejects_conflicts_and_leaves_plain_s3_alone() {
    for line in [
        "run write --s3-driver default --use-rdma",
        "run write --s3-driver other",
        "run write --use-rdma --interfaces eth0 --rdma-device mlx5_0",
        "run write --use-rdma --interfaces eth0 --rdma-local-ip 10.0.0.1",
        "run write --use-rdma --rdma-threshold x",
        "run write --use-rdma --rdma-copy-threads 0",
        "run write --use-rdma --rdma-pool-shortfall other",
        "run write --use-rdma --rdma-pool-budget 0",
        "run --scenario a.js --rdma-fallback",
    ] {
        assert!(resolve(line, s3_env()).is_err(), "{line}");
    }
    let mut env = s3_env();
    env.0.insert("RDMA_COPY_THREADS".into(), "0".into());
    env.0.insert("SPT_RDMA".into(), "false".into());
    let run = resolve("run write", env).unwrap();
    assert_eq!(run.steps[0].overlay["storage"]["driver"]["type"], "s3");
    assert!(run.engine_args.iter().all(|arg| !arg.contains("rdma")));

    let run = resolve("run write --use-rdma --interfaces eth0", s3_env()).unwrap();
    assert_eq!(setting(&run, "net-interfaces"), Some("eth0"));
    assert_eq!(setting(&run, "rdma-device"), Some("auto"));
}

#[test]
fn rdma_flags_outrank_the_environment() {
    let resolve = |line: &str, pairs: &[(&str, &str)]| {
        let mut env = s3_env();
        for (key, value) in pairs {
            env.0.insert((*key).into(), (*value).into());
        }
        resolve(line, env)
    };
    for (line, pairs, rdma) in [
        (
            "run write --use-rdma",
            vec![("SPT_S3_DRIVER", "default")],
            true,
        ),
        (
            "run write --use-rdma=false",
            vec![("SPT_RDMA", "true")],
            false,
        ),
        (
            "run write --use-rdma=false",
            vec![("SPT_S3_DRIVER", "rdma")],
            false,
        ),
        (
            "run write --s3-driver default",
            vec![("SPT_RDMA", "true")],
            false,
        ),
        (
            "run write --s3-driver rdma",
            vec![("SPT_RDMA", "false")],
            true,
        ),
        ("run write", vec![("SPT_RDMA", "true")], true),
        (
            "run write",
            vec![("SPT_S3_DRIVER", "RDMA"), ("SPT_RDMA", "true")],
            true,
        ),
    ] {
        let run = resolve(line, &pairs).unwrap_or_else(|e| panic!("{line} {pairs:?}: {e}"));
        assert_eq!(run.rdma, rdma, "{line} {pairs:?}");
        let driver = if rdma { "s3-rdma" } else { "s3" };
        assert_eq!(
            run.steps[0].overlay["storage"]["driver"]["type"], driver,
            "{line}"
        );
    }
    for (line, pairs) in [
        ("run write --s3-driver AWS", vec![]),
        ("run write", vec![("SPT_S3_DRIVER", "aws")]),
    ] {
        let run = resolve(line, &pairs).unwrap_or_else(|e| panic!("{line} {pairs:?}: {e}"));
        let driver = &run.steps[0].overlay["storage"]["driver"]["type"];
        assert!(!run.rdma && driver == "s3-aws", "{line}");
    }
    let conflict = [("SPT_S3_DRIVER", "default"), ("SPT_RDMA", "true")];
    assert!(resolve("run write", &conflict).is_err());

    // Each NIC of a NIC Set has its own device, also over plain HTTP.
    let device = [("RDMA_DEVICE", "mlx5_0")];
    assert!(resolve("run write --interfaces eth0 --rdma-device mlx5_0", &[]).is_err());
    assert!(resolve("run write --interfaces eth0", &device).is_err());
    assert!(resolve("run write --interfaces eth0 --rdma-device auto", &device).is_ok());
    assert!(resolve("run write", &device).is_ok());
}

#[test]
fn rdma_values_follow_the_v5_grammar() {
    let line = |flag: &str, value: &str| {
        let words = ["run", "write", "--use-rdma", flag, value];
        flags(&words.map(String::from))?.resolve(s3_env())
    };
    for (value, bytes) in [("0", "0"), ("4 MiB", "4194304"), ("1MB", "1048576")] {
        let run = line("--rdma-threshold", value).unwrap_or_else(|e| panic!("{value}: {e}"));
        assert_eq!(setting(&run, "rdma-thresholdBytes"), Some(bytes), "{value}");
    }
    for value in ["", "1.5MB", "-1", "MB"] {
        assert!(line("--rdma-threshold", value).is_err(), "{value:?}");
    }
    let run = line("--rdma-timeout-ms", "-5").unwrap();
    assert_eq!(setting(&run, "rdma-timeoutMs"), Some("0"));
    // The mock target never uses RDMA, but a wrong value is still an error.
    // It accepts the name of every v5 driver.
    let mock = |line: &str| resolve(&format!("run mock {line}"), Environment::default());
    assert!(mock("--use-rdma --rdma-threshold x").is_err());
    assert!(mock("--rdma-pool-shortfall other").is_err());
    assert!(mock("--s3-driver other").is_err());
    assert!(mock("--s3-driver aws --use-rdma").is_err());
    for line in [
        "--s3-driver aws",
        "--rdma-pool-shortfall warn",
        "--rdma-threshold x",
    ] {
        assert!(mock(line).is_ok(), "{line}");
    }
}

/// The file that a phase reads or writes, below the results directory `out`.
fn item_file<'a>(step: &'a Step, way: &str) -> &'a str {
    let path = step.overlay["item"][way]["file"].as_str();
    path.unwrap().strip_prefix("out/").unwrap()
}

fn step_id(step: &Step) -> &str {
    step.overlay["load"]["step"]["id"].as_str().unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn write_verify_hands_its_objects_from_phase_to_phase() {
    use verification::Source;
    let plan = run("run write-verify --log-dir out --prefix /a/b/ -t 3 --cleanup");
    let [create, verify, delete] = &plan.steps[..] else {
        panic!("expected three phases")
    };
    let classes = [create, verify, delete].map(|step| step.class.as_str());
    assert_eq!(classes, ["CreateLoad", "ReadLoad", "DeleteLoad"]);
    assert!(step_id(create).ends_with("-create") && step_id(verify).ends_with("-verify"));
    let at = |step, name| format!("log/{}/{name}", step_id(step));
    assert_eq!(item_file(create, "output"), at(create, "written.csv"));
    assert_eq!(item_file(verify, "input"), at(create, "written.csv"));
    assert_eq!(item_file(verify, "output"), at(verify, "verified.csv"));
    // Only what was verified is deleted.
    assert_eq!(item_file(delete, "input"), at(verify, "verified.csv"));
    for (step, provenance, producer) in [
        (create, "none", ""),
        (verify, "engine_step", step_id(create)),
        (delete, "engine_step", step_id(verify)),
    ] {
        let integrity = &step.overlay["storage"]["integrity"];
        assert_eq!(integrity["mode"], "metadata");
        assert_eq!(integrity["input"]["provenance"], provenance);
        assert_eq!(integrity["input"]["expectedProducerId"], producer);
        assert_eq!(
            step.overlay["output"]["metrics"]["summary"]["persist"],
            true
        );
    }
    assert_eq!(create.overlay["item"]["naming"]["prefix"], "a/b/");
    assert_eq!(create.overlay["load"]["op"]["limit"]["count"], 1000);
    assert!(plan.engine_args.contains(&"--item-naming-shards=3".into()));
    let spec = plan.verification.unwrap();
    assert!(matches!(&spec.source, Source::Written(id) if id == step_id(create)));
    assert_eq!(spec.reader.as_deref(), Some(step_id(verify)));
    assert!(!spec.allow_empty && spec.console_failures == 20);

    let plan =
        run("run write-verify --defer-verification -d 5s --integrity-max-console-failures 0");
    assert_eq!(plan.steps.len(), 1);
    assert_eq!(plan.steps[0].overlay["load"]["step"]["limit"]["time"], "5s");
    let spec = plan.verification.unwrap();
    assert!(spec.reader.is_none() && spec.console_failures == 0);
}

#[cfg(target_os = "linux")]
#[test]
fn read_verify_takes_a_manifest_or_lists_the_bucket() {
    use verification::{STAGER, Source};
    let plan = run(
        "run read-verify --log-dir out --items-file some.csv --allow-empty-selection --prefix x",
    );
    let [verify] = &plan.steps[..] else {
        panic!("expected one phase")
    };
    // The caller puts a checked copy there.
    assert_eq!(item_file(verify, "input"), "verify-input.csv");
    let input = &verify.overlay["storage"]["integrity"]["input"];
    assert_eq!(
        *input,
        json!({"provenance":"cli_stager", "expectedProducerId":STAGER})
    );
    assert!(
        plan.warnings
            .iter()
            .any(|w| w.contains("ignoring --prefix"))
    );
    let spec = plan.verification.unwrap();
    assert!(matches!(&spec.source, Source::Supplied(path) if path == Path::new("some.csv")));
    assert!(spec.allow_empty);

    let plan = run("run read-verify --log-dir out --prefix /a/ --versions all -n 7");
    let [list, verify] = &plan.steps[..] else {
        panic!("expected two phases")
    };
    let overlay = &list.overlay;
    assert_eq!(overlay["item"]["input"]["path"], "/sample-bucket");
    assert_eq!(overlay["item"]["naming"]["prefix"], "a/");
    assert_eq!(overlay["load"]["op"]["type"], "list");
    assert_eq!(overlay["load"]["op"]["list"]["include_versions"], true);
    assert_eq!(overlay["storage"]["integrity"]["selection"]["maxCount"], 7);
    assert_eq!(item_file(list, "output"), item_file(verify, "input"));
    let spec = plan.verification.unwrap();
    assert!(matches!(&spec.source, Source::Listed(id) if id == step_id(list)));
}

#[cfg(target_os = "linux")]
#[test]
fn verification_refuses_what_would_change_its_meaning() {
    for (line, reason) in [
        ("write --defer-verification", "not supported for write"),
        ("write --versions all", "--versions is not supported"),
        ("write --integrity-max-console-failures 3", "not supported"),
        ("read --allow-empty-selection", "not supported for read"),
        (
            "read-verify --defer-verification",
            "not supported for read-verify",
        ),
        (
            "read-verify --items-file a --versions all",
            "only applies to discovery",
        ),
        (
            "read-verify --items-file=",
            "invalid or missing value for --items-file",
        ),
        ("read-verify --duration 5s", "--duration is not supported"),
        (
            "read-verify --object-size 1KB",
            "--object-size is not supported",
        ),
        ("read-verify --cleanup", "--cleanup is not supported"),
        (
            "read-verify --prefix-shards 0",
            "--prefix-shards is not supported",
        ),
        (
            "write-verify --items-file a",
            "--items-file is not supported",
        ),
        (
            "write-verify --allow-empty-selection",
            "not supported for write-verify",
        ),
        (
            "write-verify --defer-verification --cleanup",
            "cannot be used with --cleanup",
        ),
        (
            "write-verify --auto-results=false",
            "require --auto-results=true",
        ),
        ("write-verify --prefix //", "other than a slash"),
        (
            "write-verify --engine-override load.op.recycle.mode=true",
            "load.op.recycle.mode is excluded",
        ),
        (
            "read-verify --engine-override item.input.file=x",
            "item.input.file is excluded",
        ),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err();
        assert!(
            error.as_ref().is_some_and(|e| e.contains(reason)),
            "{line}: {error:?}"
        );
    }
    for (line, flag) in [
        ("read", "Use --items-file"),
        ("mixed --duration 1s", "Use --read-items-file"),
    ] {
        // The seed would write over the objects of this list.
        let list = "--engine-override item.input.file=";
        let error = resolve(&format!("run {line} {list}x"), s3_env()).err();
        assert!(error.is_some_and(|e| e.contains(flag)), "{line}");
        resolve(&format!("run {line} {list}"), s3_env()).unwrap();
    }
    let deferred = || {
        let mut env = s3_env();
        env.0.insert("SPT_DEFER_VERIFICATION".into(), "true".into());
        env
    };
    assert!(resolve("run read-verify", deferred()).is_err());
    // A flag outranks the environment.
    let plan = resolve("run write-verify --defer-verification=false", deferred()).unwrap();
    assert_eq!(plan.steps.len(), 2);
}

#[test]
fn a_delete_consumes_a_list_that_is_complete_before() {
    let classes = |plan: &Run| -> Vec<_> { plan.steps.iter().map(|s| s.class.clone()).collect() };
    // Its own objects, and then what is left of them.
    let plan = run("run delete --log-dir out --prefix /a/ -n 300 -o 2KB -t 2 --cleanup");
    assert_eq!(classes(&plan), ["CreateLoad", "DeleteLoad", "DeleteLoad"]);
    let [seed, delete, cleanup] = &plan.steps[..] else {
        panic!("expected three phases")
    };
    let names = &seed.overlay["item"]["naming"]["prefix"];
    assert_eq!(*names, format!("a/spt-delete-{}/", plan.id));
    assert_eq!(seed.overlay["load"]["op"]["limit"]["count"], 300);
    assert_eq!(item_file(seed, "output"), item_file(delete, "input"));
    let at = |step, name| format!("log/{}/{name}", step_id(step));
    assert_eq!(item_file(cleanup, "input"), at(delete, "items.csv"));
    assert!(cleanup.best_effort && !delete.best_effort && !seed.best_effort);
    assert!(cleanup.optional.is_some() && cleanup.overlay["storage"]["integrity"].is_null());
    let load = &delete.overlay["load"];
    assert_eq!(load["batch"]["size"], 100);
    assert_eq!(
        load["op"]["delete"],
        json!({"standalone":true, "batchSize":100, "duration":false, "selectionOrder":"canonical"})
    );
    assert_eq!(
        load["op"]["failureBudget"],
        json!({"mode":"fixed", "maxFailedObjects":100_000, "maxFailurePercent":0.0, "graceSeconds":30})
    );
    assert_eq!(
        delete.overlay["storage"]["integrity"]["input"],
        json!({"provenance":"engine_step", "expectedProducerId":step_id(seed)})
    );
    let spec = plan.deletion.unwrap();
    assert!(spec.step == 1 && spec.setup == Some("seedMillis") && spec.supplied.is_none());

    // A time limit applies to the delete and not to its seeds.
    let plan = run(
        "run delete --log-dir out -d 5s --seed-objects 9 --delete-batch-size 1 --validate-inventory --verification-timeout 1.5s --max-failure-percent 2.5 --failure-budget-grace 0",
    );
    let [seed, delete] = &plan.steps[..] else {
        panic!("expected two phases")
    };
    assert_eq!(seed.overlay["load"]["op"]["limit"]["count"], 9);
    assert!(seed.overlay["load"]["step"]["limit"]["time"].is_null());
    let load = &delete.overlay["load"];
    assert_eq!(load["step"]["limit"]["time"], "5s");
    assert_eq!(
        load["op"]["delete"],
        json!({"standalone":true, "batchSize":1, "duration":true, "selectionOrder":"canonical",
            "preValidation":true, "postVerification":true, "verificationTimeoutMillis":1500})
    );
    assert_eq!(load["op"]["failureBudget"]["mode"], "percentage");
    assert_eq!(load["op"]["failureBudget"]["graceSeconds"], 0);

    // What is there. No setting for the whole run can leave out a part.
    let plan = run("run delete --log-dir out --delete-existing --prefix a/b --verify");
    assert_eq!(classes(&plan), ["Load", "DeleteLoad"]);
    let [list, delete] = &plan.steps[..] else {
        panic!("expected two phases")
    };
    assert_eq!(list.overlay["item"]["naming"]["prefix"], "a/b");
    assert_eq!(list.overlay["load"]["op"]["limit"]["count"], 0);
    assert_eq!(
        list.overlay["storage"]["integrity"]["selection"]["requireNonEmpty"],
        true
    );
    assert_eq!(item_file(list, "output"), item_file(delete, "input"));
    assert!(plan.notes.iter().any(|note| note.starts_with("DANGER: ")));
    assert_eq!(plan.deletion.unwrap().setup, Some("discoveryMillis"));

    // The user's list, which can name the buckets.
    let mut env = s3_env();
    env.0.remove("S3_BUCKET");
    let line = "run delete --log-dir out --items-file some.csv -n 7";
    let plan = resolve(line, env).unwrap();
    assert_eq!(classes(&plan), ["DeleteLoad"]);
    assert_eq!(item_file(&plan.steps[0], "input"), "verify-input.csv");
    let supplied = plan.deletion.unwrap().supplied.unwrap();
    assert!(supplied.file == Path::new("some.csv") && supplied.bucket.is_none());
    assert!(supplied.max == Some(7) && supplied.batches);
    let supplied = run(line).deletion.unwrap().supplied.unwrap();
    assert_eq!(supplied.bucket.as_deref(), Some("sample-bucket"));
}

#[test]
fn a_delete_refuses_what_could_mean_something_else() {
    for (line, reason) in [
        ("write --verify", "--verify is not supported for write"),
        ("read --delete-existing", "not supported for read"),
        ("mock --max-failed-objects 1", "not supported for mock"),
        ("delete --delete-batch-size 1001", "between 1 and 1000"),
        ("delete --delete-batch-size 0", "between 1 and 1000"),
        ("delete --max-failed-objects -1", "greater than or equal"),
        ("delete --max-failure-percent 100.1", "between 0 and 100"),
        ("delete --max-failure-percent NaN", "between 0 and 100"),
        (
            "delete --max-failed-objects 1 --max-failure-percent 1",
            "mutually exclusive",
        ),
        (
            "delete --failure-budget-grace 1s",
            "requires a positive --max-failure-percent",
        ),
        (
            "delete --max-failure-percent 1 --failure-budget-grace 1500ms",
            "whole number of seconds",
        ),
        ("delete --verification-timeout 0s", "greater than zero"),
        ("delete --verification-timeout 1us", "whole milliseconds"),
        ("delete --verification-timeout 5", "such as 30s"),
        ("delete -d 5s --seed-objects 0", "greater than zero"),
        ("delete --items-file=", "--items-file"),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err();
        assert!(
            error.as_ref().is_some_and(|e| e.contains(reason)),
            "{line}: {error:?}"
        );
    }
}

#[test]
fn a_list_needs_a_bucket_and_creates_nothing() {
    let plan = run("run list -t 3");
    let [step] = &plan.steps[..] else { panic!() };
    assert_eq!(step.class, "Load");
    let mut settings = step.overlay.clone();
    let id = settings["load"]["step"]["id"].take();
    assert!(id.as_str().is_some_and(|id| id.ends_with("-list")), "{id}");
    assert_eq!(
        settings,
        json!({
            "storage":{
                "driver":{"type":"s3","limit":{"concurrency":3}},
                "targetBucket":{"provision":false}
            },
            "item":{"type":"path","input":{"path":"/sample-bucket"}},
            "load":{"op":{"type":"list"},"step":{"id":null}}
        })
    );
    let shards = |run: &Run| setting(run, "item-naming-shards").is_some();
    assert!(!shards(&plan) && plan.warnings.is_empty());
    for (line, limit) in [
        ("-n 7", json!({"op":{"count":7},"step":null})),
        ("-d 9s", json!({"op":null,"step":{"time":"9s"}})),
    ] {
        let plan = run(&format!("run list --prefix=//logs/2025/ {line}"));
        let step = &plan.steps[0].overlay;
        assert_eq!(step["item"]["naming"], json!({"prefix":"logs/2025/"}));
        let load = &step["load"];
        let limits = json!({"op":load["op"]["limit"],"step":load["step"]["limit"]});
        assert_eq!(limits, limit);
    }
    assert!(run("run list --prefix=/").steps[0].overlay["item"]["naming"].is_null());
    assert!(
        run("run list --prefix-shards=0 --cleanup=false")
            .warnings
            .is_empty()
    );
    for (line, reason) in [
        ("--cleanup", "--cleanup is not supported for list"),
        ("--prefix-shards=4", "invalid --prefix-shards"),
        (
            "--bucket-count=2",
            "not supported for list, which lists a single bucket",
        ),
        (
            "--buckets=a1b,a2b",
            "not supported for list, which lists a single bucket",
        ),
        (
            "-n 7 -d 9s",
            "cannot specify both --object-count and --duration",
        ),
    ] {
        let error = resolve(&format!("run list {line}"), s3_env()).err();
        let error = error.unwrap_or_else(|| panic!("{line} is accepted"));
        assert!(error.contains(reason), "{line}: {error}");
    }
    let ignored = run("run list --part-size=4MiB --save-items --items-file=a.csv --seed-objects=9");
    assert_eq!(ignored.warnings.len(), 4, "{:?}", ignored.warnings);
    assert_eq!(ignored.steps.len(), 1);
}

#[test]
fn mixed_seeds_mixes_and_removes_only_its_own_objects() {
    let plan = run("run mixed -d 2m -t 4 -o 4KiB --cleanup --log-dir out");
    let classes: Vec<_> = plan.steps.iter().map(|step| step.class.as_str()).collect();
    assert_eq!(
        classes,
        ["PreconditionLoad", "MixedLoad", "DeleteLoad", "DeleteLoad"]
    );
    let names: Vec<_> = plan
        .steps
        .iter()
        .map(|step| step_id(step).splitn(4, '-').nth(3).unwrap())
        .collect();
    assert_eq!(names, ["seed", "mixed", "cleanup-seed", "cleanup-put"]);
    let pauses: Vec<_> = plan.steps.iter().map(|step| step.pause_seconds).collect();
    assert_eq!(pauses, [0, 10, 10, 0]);
    let [seed, mixed, seeded, created] = &plan.steps[..] else {
        unreachable!()
    };
    let load = &mixed.overlay["load"];
    assert_eq!(
        load["op"]["weights"],
        json!({"get":45,"put":15,"delete":10,"stat":30})
    );
    assert_eq!(load["step"]["limit"]["time"], "2m");
    assert!(load["op"]["limit"].is_null() && load["op"]["delete"].is_null());
    assert_eq!(seed.overlay["load"]["op"]["limit"]["count"], 2500);
    let inventory = item_file(seed, "output");
    assert_eq!(item_file(mixed, "input"), inventory);
    assert_eq!(item_file(seeded, "input"), inventory);
    let rest = format!("log/{}/put-remaining.csv", step_id(mixed));
    assert_eq!(item_file(created, "input"), rest);
    for step in [mixed, seeded, created] {
        assert_eq!(step.overlay["storage"]["targetBucket"]["provision"], false);
    }
    assert!(plan.engine_args.contains(&"--item-naming-shards=4".into()));
    let nothing_created = run(
        "run mixed -d 1s --seed-objects 3 --cleanup --get-distrib 50 --stat-distrib 50 --put-distrib 0 --delete-distrib 0",
    );
    assert_eq!(nothing_created.steps.len(), 3);
    assert_eq!(
        nothing_created.steps[0].overlay["load"]["op"]["limit"]["count"],
        3
    );
    assert_eq!(run("run mixed -d 1s").steps.len(), 2);
}

#[test]
fn mixed_takes_existing_objects_from_files() {
    let plan = run(
        "run mixed -d 1m --read-items-file pool.csv --delete-items-file old.csv --put-distrib 5 --delete-distrib 20",
    );
    let [mixed] = &plan.steps[..] else {
        unreachable!()
    };
    assert_eq!(step_id(mixed).split('-').nth(1), Some("001"));
    assert_eq!(mixed.overlay["item"]["input"]["file"], "pool.csv");
    assert_eq!(
        mixed.overlay["load"]["op"]["delete"]["input"]["file"],
        "old.csv"
    );
    assert_eq!(mixed.pause_seconds, 0);
    // The new objects are still spread over prefixes.
    assert!(plan.engine_args.contains(&"--item-naming-shards=1".into()));
    assert!(plan.warnings.is_empty());
}

#[test]
fn mixed_seeds_do_not_replace_the_objects_to_delete() {
    let prefix = |more: &str| {
        let plan = run(&format!("run mixed -d 1m --seed-objects 3 {more}"));
        let seed = &plan.steps[0].overlay["item"]["naming"]["prefix"];
        seed.as_str().map(str::to_owned)
    };
    assert_eq!(prefix(""), None);
    let own = prefix("--delete-items-file old.csv").unwrap();
    assert!(own.starts_with("seed-2") && own.ends_with('-'), "{own}");
    let given = prefix("--delete-items-file old.csv --engine-override item.naming.prefix=a/");
    assert!(given.unwrap().starts_with("a/seed-2"));
    // The override does the same as the flag.
    let list = "--engine-override load.op.delete.input.file=";
    assert!(prefix(&format!("{list}old.csv")).is_some());
    assert!(
        prefix(&format!(
            "{list}old.csv --put-distrib 5 --delete-distrib 20"
        ))
        .is_some()
    );
    assert_eq!(prefix(&format!("{list}old.csv {list}")), None);
    let cleanup = format!("run mixed -d 1m --cleanup {list}old.csv");
    let refused = resolve(&cleanup, s3_env()).err().unwrap();
    assert!(
        refused.contains("spt did not create those objects"),
        "{refused}"
    );
}

#[test]
fn mixed_refuses_what_v5_refuses() {
    let some = "--read-items-file pool.csv";
    for (flags, reason) in [
        (
            "",
            "--duration is required for mixed workload (e.g. --duration 2m)",
        ),
        (
            "-n 5",
            "--duration is required for mixed workload (e.g. --duration 2m)",
        ),
        (
            "-d 1s -n 5",
            "cannot specify both --object-count and --duration",
        ),
        (
            "-d 0s",
            "invalid --duration. Use a positive duration such as 30s or 5m",
        ),
        (
            "-d 1s --get-distrib 46",
            "distribution percentages sum to 101, must equal 100 (got: --get-distrib 46 --put-distrib 15 --delete-distrib 10 --stat-distrib 30)",
        ),
        (
            "-d 1s --get-distrib -5 --put-distrib 65",
            "negative distribution value for --get-distrib (-5)",
        ),
        (
            "-d 1s --get-distrib 100 --put-distrib 0 --delete-distrib 0 --stat-distrib 0",
            "at least two operation types must have a non-zero distribution",
        ),
        (
            "-d 1s --put-distrib 10 --delete-distrib 15",
            "delete-distrib (15) exceeds put-distrib (10): PUT must sustain the DELETE queue (use --delete-items-file to relax this constraint)",
        ),
        (
            "-d 1s --seed-objects 0",
            "--seed-objects must be > 0 when --read-items-file is not provided",
        ),
        (
            "-d 1s --cleanup --delete-items-file old.csv",
            "--cleanup cannot be used with --read-items-file or --delete-items-file: spt did not create those objects",
        ),
        (
            "-d 1s --prefix a/",
            "--prefix is only supported on write, write-verify, read-verify, delete and list",
        ),
        (
            "-d 1s --shuffle",
            "shuffle and read phase pause flags require read",
        ),
    ] {
        let result = resolve(&format!("run mixed {flags}"), s3_env());
        assert_eq!(result.err().as_deref(), Some(reason), "{flags}");
    }
    let plan = run(&format!(
        "run mixed -d 1s {some} --seed-objects 0 --items-file a.csv --save-items --part-size 8MiB"
    ));
    assert_eq!(plan.warnings.len(), 4);
    let plan = run("run write --delete-distrib 5 --read-items-file a.csv");
    assert_eq!(plan.warnings.len(), 2);
    for flags in ["--stat-distrib 30", some, "--delete-items-file a.csv"] {
        assert!(resolve(&format!("run --scenario a.js {flags}"), s3_env()).is_err());
    }
}

#[test]
fn only_the_read_phase_has_a_range() {
    let plan = resolve(
        "run read --seed-objects 9 -n 5 --cleanup --range-size 64KiB --range-align 4KiB --range-offset 8k",
        s3_env(),
    )
    .unwrap();
    let ranges: Vec<_> = plan
        .steps
        .iter()
        .map(|step| &step.overlay["load"]["op"]["read"])
        .collect();
    let range = json!({"range":{"size":"65536","align":"4096","offset":"8192"}});
    assert_eq!(ranges, [&Value::Null, &range, &Value::Null]);
    let plan = resolve("run read --items-file a.csv -n 5 --range-size 7", s3_env()).unwrap();
    let range = &plan.steps[0].overlay["load"]["op"]["read"]["range"];
    assert_eq!(*range, json!({"size":"7","align":"1"}));
    for (line, reason) in [
        ("read --range-offset 0", "require --range-size"),
        ("read --range-align 1", "require --range-size"),
        ("read --range-size=", "--range-size must not be empty"),
        ("read --range-size 1.5KiB", "invalid --range-size"),
        ("read --range-size=-1", "invalid --range-size"),
        (
            "read --range-size 1 --range-offset 8EiB",
            "invalid --range-offset",
        ),
        ("read --range-size 0", "the size has to be positive"),
        (
            "read --range-size 1 --range-offset 3 --range-align 2",
            "a multiple of the alignment",
        ),
        (
            "read --range-size 2 --range-offset 9223372036854775807",
            "exceeds 2^63-1",
        ),
        ("write --range-size 1", "only the read workload"),
        ("mock --range-size 1", "only the read workload"),
        ("mixed -d 1s --range-size 1", "only the read workload"),
        (
            "read --range-size 1 --use-rdma --interfaces eth0",
            "without --use-rdma",
        ),
        (
            "read --items-file a.csv --range-size 1 --part-size 8MiB",
            "conflicts with --part-size",
        ),
        (
            "read --range-size 1 --engine-override load.op.read.range.offset=1",
            "instead of load.op.read.range overrides",
        ),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err();
        let error = error.unwrap_or_else(|| panic!("{line} is accepted"));
        assert!(error.contains(reason), "{line}: {error}");
    }
    for line in [
        "run read --items-file a.csv --range-size 1 --part-size=",
        "run read --range-size 1 --range-align 0",
    ] {
        resolve(line, s3_env()).unwrap();
    }
    assert!(resolve("run --scenario a.js --range-size 1", s3_env()).is_err());
}

#[test]
fn several_endpoints_share_a_port_or_have_their_own() {
    let plan = run("run write -n 4 -e http://a:9020,http://b:9020 -e ,http://a:9020");
    assert_eq!(setting(&plan, "net-node-addrs"), Some("a,b"));
    assert_eq!(setting(&plan, "net-node-port"), Some("9020"));
    assert_eq!(setting(&plan, "net-endpoint-selection"), None);
    let plan = run("run write -n 4 -e https://a,https://b:9020");
    assert_eq!(setting(&plan, "net-node-addrs"), Some("a:443,b:9020"));
    assert_eq!(setting(&plan, "net-node-port"), None);
    let plan = run("run write -n 4 -e http://a,http://b --slice-endpoints --test-hosts x,y");
    assert_eq!(setting(&plan, "net-node-slice"), Some("true"));
}

#[test]
fn a_selection_has_its_own_settings() {
    let plan = run(
        "run write -n 4 -e http://192.0.2.1:9020,http://192.0.2.2:9020 \
         --endpoint-selection round-robin --endpoint-hostname s3.example \
         --endpoint-connect-timeout 1.5s",
    );
    assert_eq!(
        setting(&plan, "net-node-addrs"),
        Some("192.0.2.1,192.0.2.2")
    );
    for (name, value) in [
        ("selection", Some("round-robin")),
        ("hostname", Some("s3.example")),
        ("connect-timeoutMilliSec", Some("1500")),
        ("dns-server", None),
        ("dns-timeoutMilliSec", None),
    ] {
        assert_eq!(setting(&plan, &format!("net-endpoint-{name}")), value);
    }
    let plan = run(
        "run read -n 4 -e https://s3.example --endpoint-selection per-request-dns \
         --dns-server 192.0.2.53 --dns-timeout 250ms",
    );
    assert_eq!(
        setting(&plan, "net-endpoint-dns-server"),
        Some("192.0.2.53")
    );
    assert_eq!(
        setting(&plan, "net-endpoint-dns-timeoutMilliSec"),
        Some("250")
    );
    let plan = run("run write -n 4 --endpoint-selection default");
    assert_eq!(setting(&plan, "net-endpoint-selection"), None);

    for (line, reason) in [
        ("--dns-server 192.0.2.53", "--dns-server requires"),
        (
            "--endpoint-selection default --endpoint-hostname a",
            "--endpoint-hostname requires",
        ),
        (
            "--endpoint-selection round-robin --dns-timeout 1s",
            "--dns-timeout requires --endpoint-selection per-request-dns",
        ),
        (
            "--endpoint-selection per-request-dns --dns-timeout 0s",
            "--dns-timeout must be a whole number",
        ),
        (
            "--endpoint-selection round-robin --slice-endpoints",
            "cannot be combined",
        ),
        (
            "--endpoint-selection round-robin --interfaces lo",
            "cannot be combined",
        ),
        (
            "--endpoint-selection round-robin --s3-driver rdma",
            "cannot be combined",
        ),
        (
            "--endpoint-selection round-robin --s3-driver aws",
            "needs the default S3 driver",
        ),
        (
            "--endpoint-selection round-robin -e http://192.0.2.1,http://192.0.2.1:80",
            "is there twice",
        ),
    ] {
        let error = resolve(&format!("run write -n 4 {line}"), s3_env()).err();
        let error = error.unwrap_or_else(|| panic!("{line} is accepted"));
        assert!(error.contains(reason), "{line}: {error}");
    }
    assert!(resolve("run mock --endpoint-selection round-robin", s3_env()).is_err());
}

#[test]
fn new_objects_can_go_to_several_buckets() {
    let target = |run: &Run, step: usize| {
        let overlay = &run.steps[step].overlay;
        let path = &overlay["item"]["output"]["path"];
        (overlay["storage"]["targetBucket"].clone(), path.clone())
    };
    let counted = json!("/sample-bucket");
    let read = run("run read --bucket-count 3 --cleanup");
    assert_eq!(
        read.notes,
        ["Buckets: 3 (sample-bucket-0 ... sample-bucket-2)"]
    );
    let set = json!({"count":3});
    let existing = json!({"count":3,"provision":false});
    assert_eq!(target(&read, 0), (set.clone(), counted.clone()));
    for step in [1, 2] {
        assert_eq!(target(&read, step), (existing.clone(), counted.clone()));
    }
    // The steps that delete name no path for new objects, but the names of
    // the buckets follow from it.
    let delete = run("run delete --bucket-count 3 --delete-batch-size 1 --cleanup");
    assert_eq!(delete.steps.len(), 3);
    for step in [1, 2] {
        assert_eq!(target(&delete, step), (existing.clone(), counted.clone()));
    }
    assert!(target(&run("run delete --cleanup"), 1).1.is_null());

    let listed = run("run write-verify --buckets c,a --buckets b --bucket-metrics=false -n 9");
    assert_eq!(listed.notes, ["Buckets: 3 (c ... b)"]);
    let (set, path) = target(&listed, 0);
    assert_eq!((set, path), (json!({"names":["c","a","b"]}), json!("/c")));
    let off = "--output-metrics-bucket-enabled=false";
    assert!(listed.engine_args.contains(&off.into()) && !read.engine_args.contains(&off.into()));
    let one = run("run write --buckets one");
    assert!(one.notes.is_empty());
    assert_eq!(target(&one, 0), (Value::Null, json!("/one")));
    // Nobody has created the buckets of new objects before.
    let mixed = run("run mixed -d 1s --bucket-count 2 --read-items-file pool.csv");
    assert_eq!(target(&mixed, 0).0, json!({"count":2}));
    let mixed = run("run mixed -d 1s --bucket-count 2");
    assert_eq!(target(&mixed, 1).0, json!({"count":2,"provision":false}));
}

#[test]
fn a_file_or_the_environment_can_list_the_buckets() {
    use std::fs;
    let dir = std::env::temp_dir().join(format!("spt-cli-buckets-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let file = dir.join("buckets");
    let line = format!("run write --buckets-file {}", file.display());
    let names = |run: &Run| run.steps[0].overlay["storage"]["targetBucket"]["names"].clone();
    fs::write(
        &file,
        "\u{feff}# ours\r\n\n  one \r\ntwo\n# three\nfour.x_y-Z",
    )
    .unwrap();
    assert_eq!(names(&run(&line)), json!(["one", "two", "four.x_y-Z"]));
    for (content, problem) in [
        ("#one\n\n", "lists no bucket names"),
        ("one\none\n", "bucket name 2 \"one\" repeats bucket name 1"),
        (&"x\n".repeat(1001), "lists more than 1000 bucket names"),
    ] {
        fs::write(&file, content).unwrap();
        let error = resolve(&line, s3_env()).err().unwrap();
        assert!(error.contains(problem), "{error}");
    }
    let error = resolve(
        &format!("run write --buckets-file {}", dir.display()),
        s3_env(),
    );
    fs::remove_dir_all(&dir).unwrap();
    assert!(error.err().unwrap().contains("is not a regular file"));

    let env = || {
        let mut env = s3_env();
        env.0.insert("S3_BUCKETS".into(), "one, two".into());
        env
    };
    let listed = resolve("run write", env()).unwrap();
    assert_eq!(names(&listed), json!(["one", "two"]));
    assert_eq!(
        listed.warnings,
        ["using S3_BUCKETS for the target buckets, S3_BUCKET is ignored"]
    );
    // A bucket or a number on the command line means that one.
    let counted = resolve("run write --bucket-count 2", env()).unwrap();
    assert_eq!(
        counted.steps[0].overlay["storage"]["targetBucket"],
        json!({"count":2})
    );
    assert!(names(&resolve("run write -b one", env()).unwrap()).is_null());
    for (line, problem) in [
        (
            "run read-verify",
            "is not supported for read-verify, which lists a single bucket; choose one bucket with --bucket",
        ),
        (
            "run delete --items-file some.csv",
            "the manifest names its own buckets, so clear both variables for this run (S3_BUCKET= S3_BUCKETS= spt run ...)",
        ),
    ] {
        let error = resolve(line, env()).err().unwrap();
        assert!(
            error.starts_with("S3_BUCKETS with 2 buckets ") && error.ends_with(problem),
            "{error}"
        );
    }
}

#[test]
fn several_buckets_need_a_workload_that_creates_objects() {
    for (line, problem) in [
        (
            "write --bucket-count 0",
            "--bucket-count must be between 1 and 1000, got 0",
        ),
        (
            "write --bucket-count=-1",
            "--bucket-count must be between 1 and 1000, got -1",
        ),
        (
            "write --bucket-count 1001",
            "--bucket-count must be between 1 and 1000, got 1001",
        ),
        (
            "write --buckets a --buckets-file b",
            "--buckets and --buckets-file cannot be used together",
        ),
        (
            "write --buckets a,b --bucket c",
            "--buckets and --bucket cannot be used together",
        ),
        (
            "write --buckets a,b --bucket-count 1",
            "--buckets and --bucket-count cannot be used together",
        ),
        ("write --buckets a,b/c", "--buckets: bucket name 2 \"b/c\" "),
        ("write --buckets a,,b", "--buckets: bucket name 2 \"\" "),
        ("write --buckets-file /", "--buckets-file / is not a "),
        ("write --buckets-file=", "--buckets-file needs a file path"),
        (
            "read --items-file x --bucket-count 2",
            "--bucket-count 2 is not supported for read --items-file: the items file records each object's bucket",
        ),
        (
            "delete --items-file x --buckets a,b",
            "--buckets with 2 buckets is not supported for delete --items-file: the items file",
        ),
        (
            "delete --delete-existing --prefix x --bucket-count 2",
            "--bucket-count 2 is not supported for delete --delete-existing, which discovers objects in a single bucket",
        ),
        (
            "read-verify --bucket-count 2",
            "--bucket-count 2 is not supported for read-verify, which lists a single bucket",
        ),
        (
            "delete --bucket-count 2",
            "--bucket-count 2 with seeded delete requires --delete-batch-size=1",
        ),
        (
            "delete --buckets a,b",
            "--buckets with 2 buckets and seeded delete requires --delete-batch-size=1",
        ),
    ] {
        let error = resolve(&format!("run {line}"), s3_env()).err().expect(line);
        assert!(error.starts_with(problem), "{line}: {error}");
    }
    let long = format!("run write --bucket-count 11 -b {}", "x".repeat(61));
    let error = resolve(&long, s3_env()).err().unwrap();
    assert!(error.starts_with("--bucket-count: "), "{error}");
    let mut env = s3_env();
    env.0.remove("S3_BUCKET");
    let error = resolve("run write --bucket-count 2", env).err().unwrap();
    assert_eq!(error, "missing or invalid --bucket or S3_BUCKET");
}

#[test]
fn tables_runs_have_the_phases_of_v5() {
    let steps = |line: &str| {
        let run = resolve(line, s3_env()).unwrap();
        let steps = run.steps.iter().map(|step| {
            assert_eq!((step.class.as_str(), step.pause_seconds), ("Load", 0));
            let v = &step.overlay;
            let storage = &v["storage"];
            assert_eq!(storage["driver"]["type"], "s3-tables");
            let id = step.id().unwrap().rsplit('-').next().unwrap().to_owned();
            let own = storage["s3tables"].clone();
            let limit = [&v["load"]["op"]["limit"], &v["load"]["step"]["limit"]];
            let limit = limit.into_iter().find(|limit| !limit.is_null()).unwrap();
            let op = v["load"]["op"]["type"].as_str().unwrap().to_owned();
            let lanes = storage["driver"]["limit"]["concurrency"].as_u64().unwrap();
            (id, op, lanes, limit.clone(), own)
        });
        (steps.collect::<Vec<_>>(), run)
    };
    let table = |mode: &str, more: Value| {
        let mut all = json!({"bucket":"spt-tables","namespace":"default","tableName":"spt_bench","opMode":mode});
        let more = more.as_object().into_iter().flatten();
        more.for_each(|(key, value)| all[key] = value.clone());
        all
    };
    let phase = |name: &str, op: &str, lanes: u64, limit: Value, own: Value| {
        (name.to_owned(), op.to_owned(), lanes, limit, own)
    };
    let provision = |own: Value| phase("provision", "noop", 1, json!({"count":1}), own);
    let (found, run) = steps("run tables");
    assert!(run.warnings.is_empty() && !run.rdma, "{:?}", run.warnings);
    let args = run.engine_args.join(" ");
    assert!(
        args.contains("--storage-net-node-addrs=store.example")
            && args.contains("--storage-auth-version=4")
            && !args.contains("bucket"),
        "{args}"
    );
    let commits = json!({"commitFreqMs":500,"targetFileSizeBytes":67_108_864});
    let write = table("tableWrite", commits);
    let expected = [
        provision(table("provision", json!({}))),
        phase("write", "create", 10, json!({"time":"5m"}), write),
    ];
    assert_eq!(found, expected);

    let (found, run) = steps(
        "run tables --test-vector compaction --no-provision --table-name a_b --concurrent-writers 3 --total-ingest 3GB --ingest-file-size 1MB --compaction-timeout 1h30m -d x",
    );
    assert_eq!(run.warnings, ["tables ignores --duration"]);
    let files = json!({"commitFreqMs":0,"targetFileSizeBytes":1 << 20,"tableName":"a_b"});
    let merge = json!({"targetFileSizeBytes":67_108_864,"totalIngestBytes":i32::MAX,
        "compactionPollTimeoutMs":5_400_000,"tableName":"a_b"});
    let expected = [
        phase(
            "write",
            "create",
            3,
            json!({"count":3072}),
            table("tableWrite", files),
        ),
        phase(
            "compaction",
            "noop",
            1,
            json!({"count":1}),
            table("tableCompactionPoll", merge),
        ),
    ];
    assert_eq!(found, expected);

    let (found, run) = steps(
        "run tables --test-vector=catalog --namespace-count 3 --tables-per-ns 4 --read-concurrency 7 -d 30s -t 9 -o x --test-hosts 192.0.2.1,192.0.2.2",
    );
    assert_eq!(run.warnings, ["tables ignores --threads, --object-size"]);
    let all = json!({"namespaceCount":3,"tablesPerNamespace":4});
    let expected = [
        phase(
            "provision",
            "noop",
            1,
            json!({"count":2}),
            table("provision", all.clone()),
        ),
        phase(
            "seed",
            "create",
            10,
            json!({"count":12}),
            table("catalogSeed", all.clone()),
        ),
        phase(
            "catalog",
            "create",
            7,
            json!({"time":"30s"}),
            table("tableCatalog", all),
        ),
    ];
    assert_eq!(found, expected);
}

#[test]
fn tables_options_are_checked() {
    for (more, text) in [
        (
            "--test-vector other",
            "unknown --test-vector: must be tps, compaction, or catalog",
        ),
        (
            "--concurrent-writers 0",
            "--concurrent-writers must be between 1",
        ),
        (
            "--target-file-size 2GB",
            "--target-file-size must be smaller than 2GB",
        ),
        ("--ingest-file-size 0", "invalid --ingest-file-size"),
        ("--total-ingest x", "invalid --total-ingest"),
        (
            "--compaction-timeout 0s",
            "--compaction-timeout must be between 1ms and 24 days",
        ),
        ("--compaction-timeout 5", "invalid --compaction-timeout"),
        ("--duration x", "invalid --duration"),
        (
            "--duration 5s --object-count 3",
            "cannot specify both --object-count and --duration",
        ),
        (
            "--interfaces auto",
            "--interfaces does not support the tables workload",
        ),
        (
            "--endpoint-selection round-robin",
            "--endpoint-selection does not support the tables workload",
        ),
        ("--buckets a,b", "is not supported for tables workload"),
        (
            "--bucket-count 2 --bucket a",
            "is not supported for tables workload",
        ),
        ("--prefix a", "--prefix is only supported on"),
        ("--verify", "--verify is not supported for tables"),
    ] {
        let error = resolve(&format!("run tables {more}"), s3_env()).err();
        let error = error.unwrap_or_default();
        assert!(error.contains(text), "{more}: {error}");
    }
    let run = run("run write --table-bucket a");
    assert_eq!(run.warnings, ["ignoring --table-bucket outside tables"]);
    let both = resolve("run --scenario a.js --test-vector tps", s3_env());
    assert!(both.is_err());
}

#[test]
fn options_of_containers_have_no_effect_any_more() {
    let run = |line: &str| resolve(line, Environment::default());
    let plan = run(
        "run mock -n 1 --force --rmi-port-start 40000 --rmi-port-count=9 --rmi-registry-port 1 --service-threads=4 --shutdown-on-complete=false --shutdown-linger 9 --auto-results-debug --create-prefix --attach-existing=false --trace-append=true -O there",
    );
    assert_eq!(
        plan.unwrap().warnings,
        [
            "ignoring --attach-existing, --force, --service-threads, --rmi-port-start, --rmi-port-count, --rmi-registry-port, --shutdown-on-complete, --shutdown-linger, --auto-results-debug, --create-prefix, which SPT v6 has no use for",
            "ignoring --output-dir, as results go below --results-dir",
        ]
    );
    for line in [
        "run mock --spt-image x",
        "run mock --skip-image-pull",
        "run mock --network-mode bridge",
    ] {
        let error = run(line).err().expect(line);
        assert!(error.contains("SPT v6 runs natively"), "{error}");
    }
}

#[test]
fn a_switch_can_have_a_value() {
    let run = |line: &str| resolve(line, Environment::default()).unwrap();
    assert!(run("run mock --minimal --verbose=false").minimal);
    assert!(run("run mock --minimal=true").minimal);
    assert!(!run("run mock --minimal --minimal=false").minimal);
    assert!(resolve("run mock --minimal=maybe", Environment::default()).is_err());
    for (line, scenario) in [
        ("run mock", Generated::Nothing),
        ("run mock --generate-only=false", Generated::Nothing),
        ("run mock --keep-scenario", Generated::Keep),
        ("run mock --keep-scenario --generate-only", Generated::Only),
    ] {
        assert_eq!(run(line).scenario, scenario);
    }
    let run = run("run mock --api-port= --trace-file a --trace-append");
    assert!(run.api_port.is_none() && run.trace.is_some_and(|trace| trace.append));
}
