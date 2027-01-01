use serde_json::{Value, json};
use spt_js::{Event, Load, Output, execute, validate, validate_path};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");
const EXAMPLES: &str = "engine/core/spt-base/src/main/resources/example/scenario/js";

fn source(path: &str) -> String {
    fs::read_to_string(Path::new(ROOT).join(path)).unwrap()
}

#[test]
fn compile_shipped_scenarios_without_running_them() {
    fn compile(path: PathBuf) -> usize {
        if path.is_dir() {
            return fs::read_dir(path)
                .unwrap()
                .map(|entry| compile(entry.unwrap().path()))
                .sum();
        }
        if path.extension().is_some_and(|s| s == "js") {
            validate(&fs::read_to_string(&path).unwrap())
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            return 1;
        }
        0
    }
    let count: usize = [
        EXAMPLES,
        "cli/internal/replay/testdata/backlog",
        "engine/bundle/example-scenario.js",
        "engine/core/spt-base/doc/usage/input/scenarios",
        "engine/core/spt-base/src/test/robot/api/remote/data",
        "engine/extensions/storage-drivers/implementations/s3/src/test/robot/api/storage/data",
        "engine/extensions/storage-drivers/implementations/swift/src/test/robot/api/storage/data",
        "engine/extensions/storage-drivers/protocols/fs/src/test/robot/api/storage/data",
    ]
    .iter()
    .map(|p| compile(Path::new(ROOT).join(p)))
    .sum();
    assert_eq!(count, 51);
    validate("throw Error('must not run'); while(true) {}").unwrap();
    assert!(validate("return 1").unwrap_err().contains("scenario.js"));
    assert!(validate(&" ".repeat(1024 * 1024 + 1)).is_err());
}

/// The settings of a step, as far as they have the same form.
fn one(configs: Vec<Value>) -> Value {
    fn add(to: &mut Value, patch: Value) {
        match (to, patch) {
            (Value::Object(to), Value::Object(patch)) => {
                for (key, value) in patch {
                    add(to.entry(key).or_insert(Value::Null), value);
                }
            }
            (to, patch) => *to = patch,
        }
    }
    configs.into_iter().fold(json!({}), |mut all, patch| {
        add(&mut all, patch);
        all
    })
}

fn collect(script: &str, trusted: bool) -> Result<Vec<(String, Value)>, String> {
    let mut steps = vec![];
    let defaults =
        json!({"storage":{"driver":{"type":"dummy-mock"},"auth":{"secret":"not-visible"}}});
    execute(
        script,
        &defaults,
        Path::new("/scenario"),
        trusted,
        Arc::default(),
        |load| {
            assert!(load.appended.is_empty());
            steps.push((load.class, one(load.config)));
            Ok(())
        },
    )?;
    Ok(steps)
}

#[test]
fn shipped_examples_dispatch_real_overlays() {
    let steps = collect(&source("engine/bundle/example-scenario.js"), false).unwrap();
    assert_eq!(steps.len(), 3);
    for ((name, config), op) in steps.iter().zip(["create", "read", "delete"]) {
        assert_eq!(name, "Load");
        assert_eq!(config["load"]["op"]["type"], op);
        assert_eq!(config["storage"]["driver"]["limit"]["concurrency"], 10);
    }
    assert!(steps[1].1.pointer("/load/op/limit/count").is_none());
    let mock = collect(
        &source("engine/core/spt-base/src/test/robot/api/remote/data/scenario_dummy.js"),
        false,
    )
    .unwrap();
    assert_eq!(mock[0].1["storage"]["driver"]["type"], "dummy-mock");
    let legacy = collect(
        &source(&format!("{EXAMPLES}/backward_compatibility.js")),
        false,
    )
    .unwrap();
    assert_eq!(
        legacy[0].1["storage"]["net"]["node"]["addrs"],
        json!(["127.0.0.1"])
    );
    let seed = collect(
        &source("engine/core/spt-base/doc/usage/input/scenarios/s3_integrity_seed.js"),
        false,
    )
    .unwrap();
    assert_eq!(seed[0].1["load"]["op"]["limit"]["count"], 1000);
    assert_eq!(seed[0].1["storage"]["net"]["ssl"]["enabled"], true);
}

#[test]
fn read_templates_preserve_item_handoff() {
    let go = source("cli/internal/scenario/templates.go");
    for (kind, phases) in [("WithCleanupDuration", 3), ("NoCleanupCount", 2)] {
        let start = format!("const read{kind}Template = `");
        let mut js = go
            .split_once(&start)
            .unwrap()
            .1
            .split('`')
            .next()
            .unwrap()
            .to_string();
        // Render the simple no-range, no-shuffle, single-part branch.
        while let Some(start) = js.find("{{if ") {
            let end = start + js[start..].find("{{end}}").unwrap() + "{{end}}".len();
            js.replace_range(start..end, "");
        }
        for (key, value) in [
            ("Concurrency", "2"),
            ("ItemSize", "'1MB'"),
            ("SeedCount", "4"),
            ("Duration", "'5s'"),
            ("ItemCount", "3"),
            ("OutputPath", "'/bucket'"),
            ("StorageDriverType", "'s3'"),
            ("ReadPhasePauseSeconds", "0"),
            ("StepIDSeed", "seed"),
            ("StepIDRead", "read"),
            ("StepIDDelete", "delete"),
        ] {
            js = js.replace(&format!("{{{{.{key}}}}}"), value);
        }
        let steps = collect(&js, true).unwrap();
        assert_eq!(steps.len(), phases);
        assert_eq!(steps[0].0, "PreconditionLoad");
        assert_eq!(steps[1].0, "ReadLoad");
        let file = &steps[0].1["item"]["output"]["file"];
        assert_eq!(file, "/scenario/log/seed/items.csv");
        for (_, overlay) in &steps[1..] {
            assert_eq!(&overlay["item"]["input"]["file"], file);
            assert_eq!(overlay["storage"]["targetBucket"]["provision"], false);
        }
        if phases == 3 {
            assert_eq!(steps[2].0, "DeleteLoad");
            assert_eq!(steps[1].1["load"]["op"]["recycle"]["mode"], true);
            assert_eq!(steps[1].1["load"]["step"]["limit"]["time"], "5s");
        } else {
            assert_eq!(steps[1].1["load"]["op"]["limit"]["count"], 3);
        }
    }
}

#[test]
fn completed_handles_and_config_snapshots() {
    let steps = collect(
        r#"
        const patch = {a:{list:[1],x:1}};
        const base = Load.config(patch);
        patch.a.list.push(3);
        const l = new java.util.ArrayList(); l.add(2);
        const handle = base.config({a:{list:l}}).start();
        if (!handle.await(1, java.util.concurrent.TimeUnit.SECONDS)) throw Error("timeout");
        handle.stop().close();
        base.run();
        Load.config({driver:config.stringVal("storage-driver-type")}).run();
    "#,
        false,
    )
    .unwrap();
    assert_eq!(steps[0].1, json!({"a":{"list":[2],"x":1}}));
    assert_eq!(steps[1].1, json!({"a":{"list":[1],"x":1}}));
    assert_eq!(steps[2].1, json!({"driver":"dummy-mock"}));
}

#[test]
fn a_listing_is_a_step() {
    let steps = collect(
        "ListLoad.config({item:{type:'path'}}).run(); Load.config({load:{op:{type:'LIST'}}}).run()",
        false,
    )
    .unwrap();
    assert_eq!(steps[0].0, "ListLoad");
    assert_eq!(steps[1].1["load"]["op"]["type"], "LIST");
}

#[test]
fn failure_is_terminal_even_if_caught() {
    let mut calls = 0;
    let error = execute(
        "try { Load.run() } catch (_) {} ReadLoad.run()",
        &json!({}),
        Path::new("."),
        false,
        Arc::default(),
        |_| {
            calls += 1;
            Err("step rejected".into())
        },
    )
    .unwrap_err();
    assert_eq!(error, "step rejected");
    assert_eq!(calls, 1);
}

#[test]
fn appended_settings_stay_apart() {
    for class in ["MixedLoad", "PipelineLoad", "WeightedLoad"] {
        appended(class);
    }
}

fn appended(class: &str) {
    let mut steps = vec![];
    let script = format!(
        "const base = {class}.config({{a:1}}).config({{b:{{c:2}}}});
        const one = base.append({{b:{{d:3}}}});
        one.append({{e:4}}).run(); one.run(); base.run()"
    );
    let run = |script: &str, steps: &mut Vec<Load>| {
        let home = Path::new("/scenario");
        execute(script, &json!({}), home, false, Arc::default(), |load| {
            steps.push(load);
            Ok(())
        })
    };
    run(&script, &mut steps).unwrap();
    let load = |appended: &[Value]| Load {
        class: class.into(),
        config: vec![json!({"a":1}), json!({"b":{"c":2}})],
        appended: appended.to_vec(),
    };
    let first = json!({"b":{"d":3}});
    let expected = [
        load(&[first.clone(), json!({"e":4})]),
        load(&[first]),
        load(&[]),
    ];
    assert_eq!(steps, expected);
    for (script, expected) in [
        ("ReadLoad.append({}).run()", "ReadLoad"),
        ("LOAD.append({}).config({}).run()", "config() has to"),
        ("LOAD.append(7).run()", "configuration object"),
        ("LOAD.config(7).run()", "configuration object"),
    ] {
        let script = script.replace("LOAD", class);
        let error = run(&script, &mut steps).unwrap_err();
        assert!(error.contains(expected), "{script}: {error}");
    }
    assert_eq!(steps.len(), 3);
}

#[test]
fn diagnostics_and_resource_bounds() {
    for (script, expected) in [
        ("Java.type('example.Unknown')", "Java.type"),
        (
            "(async () => { throw Error('lost'); })(); 1",
            "asynchronous",
        ),
        ("throw {}", "uncaught JavaScript value"),
        ("ReadVerifyLoad.run()", "ReadVerifyLoad"),
        (
            "Promise.resolve().then(() => Load.run()); 1",
            "asynchronous",
        ),
        ("Load.config({count: NaN}).run()", "JSON configuration"),
        ("function recurse(){recurse()} recurse()", "stack"),
        ("new ArrayBuffer(64 * 1024 * 1024)", "memory"),
        ("spt.sleep(1e8)", "sleep limit"),
    ] {
        let error = collect(script, false).unwrap_err();
        assert!(error.contains(expected), "{script}: {error}");
    }
    for ext in ["py", "GroOVy"] {
        let error = validate_path(Path::new(&format!("run.{ext}"))).unwrap_err();
        assert!(error.contains("JavaScript") && error.contains("JSR-223"));
    }
    validate_path(Path::new("default.js")).unwrap();
    assert_eq!(collect("Load.run()", false).unwrap().len(), 1);
}

#[test]
fn cancellation_during_javascript_and_host_sleep() {
    for script in [
        "Load.run(); while(true){}",
        "Load.run(); java.lang.Thread.sleep(30000)",
    ] {
        let cancel = Arc::new(AtomicBool::new(false));
        let start = Instant::now();
        thread::scope(|scope| {
            let err = execute(
                script,
                // This is no text to hide.
                &json!({"storage": {"auth": {"secret": "cancel"}}}),
                Path::new("."),
                true,
                cancel.clone(),
                |_| {
                    scope.spawn(|| {
                        thread::sleep(Duration::from_millis(30));
                        cancel.store(true, Ordering::Release);
                    });
                    Ok(())
                },
            )
            .unwrap_err();
            assert_eq!(err, "scenario cancelled");
        });
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}

#[test]
fn local_environment_is_allowlisted_and_never_reaches_node_scripts() {
    // A child test process supplies deterministic environment values without
    // mutating the shared test runner environment.
    if std::env::var_os("SPT_TEST_JS_ENV_CHILD").is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "local_environment_is_allowlisted_and_never_reaches_node_scripts",
            ])
            .env("SPT_TEST_JS_ENV_CHILD", "1")
            .env("S3_BUCKET", "sample")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    let script = r#"
        const v = java.lang.System.getenv("S3_BUCKET");
        Load.config({
            outside: spt.env("SPT_TEST_JS_ENV_CHILD"),
            global: typeof S3_BUCKET,
            bucket: spt.env("S3_BUCKET","fallback"),
            javaValue: v == null ? null : [String(v), v.length()],
            property: java.lang.System.getProperty("user.dir")
        }).run();
    "#;
    let local = collect(script, true).unwrap();
    assert_eq!(
        local[0].1,
        json!({"outside":null,"global":"string","bucket":"sample","javaValue":["sample",6],"property":"/scenario"})
    );
    let node = collect(script, false).unwrap();
    assert_eq!(
        node[0].1,
        json!({"outside":null,"global":"undefined","bucket":"fallback","javaValue":null,"property":"."})
    );
}

#[test]
fn node_context_exposes_no_process_file_or_secret_access() {
    collect(
        r#"
        if (typeof process !== 'undefined' || typeof require !== 'undefined' ||
            typeof std !== 'undefined' || typeof os !== 'undefined' ||
            config.stringVal("storage-auth-secret") !== null) throw Error("access leaked");
    "#,
        false,
    )
    .unwrap();
    for script in [
        "new java.lang.ProcessBuilder('echo','test').start()",
        "new java.io.File('log').mkdirs()",
        "spt.exec(['sleep','0'])",
    ] {
        assert!(
            collect(script, false)
                .unwrap_err()
                .contains("trusted local")
        );
    }
}

#[test]
#[cfg(unix)]
fn local_commands_stream_redirect_and_stay_inside_home() {
    let root = std::env::temp_dir().join(format!("spt-js-test-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let home = root.join("home");
    fs::create_dir(&home).unwrap();
    let run = |source| {
        execute(source, &json!({}), &home, true, Arc::default(), |_| {
            panic!("unexpected load")
        })
    };
    run(r#"
        const PB = java.lang.ProcessBuilder;
        const args = new java.util.ArrayList(["echo", "first"]);
        const file = new java.io.File(spt.homeDir(), "data/items.csv");
        file.getParentFile().mkdirs();
        const pb = new PB(args).directory(file.getParentFile()).redirectError(PB.Redirect.INHERIT);
        pb.redirectOutput(PB.Redirect.to(file)).start().waitFor();
        pb.command("echo", "second").redirectOutput(PB.Redirect.appendTo(file)).start().waitFor();
        const proc = new PB("/bin/sh", "-c", "echo Hello world!").redirectErrorStream(true).start();
        const reader = new java.io.BufferedReader(new java.io.InputStreamReader(proc.getInputStream()));
        if (reader.readLine() !== "Hello world!" || reader.readLine() !== null || proc.waitFor() !== 0) {
            throw Error("process output mismatch");
        }
        reader.close();
        if (spt.exec(["echo","ok"]).stdout !== "ok\n") throw Error("bad stdout");
    "#).unwrap();
    assert_eq!(
        fs::read_to_string(home.join("data/items.csv")).unwrap(),
        "first\nsecond\n"
    );
    fs::write(root.join("other.csv"), "outside").unwrap();
    for script in [
        "spt.exec(['sh','-c','echo ok; rm -f data/items.csv'])",
        "spt.exec(['rm','-f','../other.csv'])",
        "spt.exec(['rm','-f','other.txt'])",
        "spt.exec(['echo','test'],{stdout:{to:'../other.csv'}})",
        "spt.exec(['sh','-c','ps alx | grep java'])",
        "spt.exec(['env'])",
    ] {
        assert!(run(script).is_err(), "{script}");
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&root, home.join("link")).unwrap();
        assert!(run("spt.exec(['echo','test'],{stdout:{to:'link/other.csv'}})").is_err());
        assert!(run("spt.exec(['rm','-f','link/other.csv'])").is_err());
        fs::hard_link(root.join("other.csv"), home.join("hard.csv")).unwrap();
        assert!(run("spt.exec(['echo','test'],{stdout:{to:'hard.csv'}})").is_err());
    }
    assert_eq!(
        fs::read_to_string(root.join("other.csv")).unwrap(),
        "outside"
    );
    assert!(home.join("data/items.csv").is_file());
    run("new java.lang.ProcessBuilder('sh','-c','rm -f data/items.csv').inheritIO().start().waitFor()").unwrap();
    assert!(!home.join("data/items.csv").exists());
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[cfg(unix)]
fn item_files_can_be_prepared_without_a_shell() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("home");
    fs::create_dir_all(home.join("log/a")).unwrap();
    let file = |name: &str| home.join("log/a").join(name);
    let text = |name: &str| fs::read_to_string(file(name)).unwrap();
    let run = |source: &str| {
        let source = format!(
            "const at = {{cwd: 'log/a'}}, to = (path, key = 'to') => ({{...at, stdout: {{[key]: spt.homeDir() + '/log/a/' + path}}}}); {source}"
        );
        execute(&source, &json!({}), &home, true, Arc::default(), |_| Ok(()))
    };
    fs::write(file("items.csv"), "one\ntwo\nthree\nfour\nfive").unwrap();
    run("spt.exec(['cp', 'items.csv', 'a'], at);
         spt.exec(['cat', 'a', 'a'], to('b'));
         spt.exec(['cat', 'a'], to('b', 'appendTo'));
         spt.exec(['rm', 'a'], at);
         spt.exec(['sed', '/^.\\\\{4\\\\}$/d', spt.homeDir() + '/log/a/items.csv'], to('c'));
         spt.exec(['sed', '-r', '/^.{,4}$/d', 'items.csv'], to('d'));
         spt.exec(['shuf', 'items.csv'], to('e'));
         spt.exec(['split', '-l', '2', 'items.csv'], at);
         spt.exec(['mv', 'xaa', 'items.csv'], at)")
    .unwrap();
    assert_eq!(text("b"), "one\ntwo\nthree\nfour\nfive".repeat(3));
    assert_eq!(
        (text("c").as_str(), text("d").as_str()),
        ("one\ntwo\nthree\n", "three\n")
    );
    let mixed = text("e");
    let mut lines: Vec<_> = mixed.lines().collect();
    lines.sort_unstable();
    assert_eq!(lines, ["five", "four", "one", "three", "two"]);
    assert_eq!(
        [text("items.csv"), text("xab"), text("xac")],
        ["one\ntwo\n", "three\nfour\n", "five"]
    );
    assert!(!file("xaa").exists() && !file("xad").exists() && !file("a").exists());
    // As in a shell, files for the output and for errors are emptied before.
    run("const both = {stdout: {to: 'log/a/f'}, stderr: {to: 'log/a/f'}};
         spt.exec(['cat', 'log/a/c'], both);
         spt.exec(['cp', 'log/a/c', 'log/a/g'], {stdout: {to: 'log/a/g'}, stderr: {to: 'log/a/b'}, merge: true});
         spt.exec(['echo', 'x'], {stdout: {to: 'log/a/h'}, stderr: {to: 'log/a/h'}})")
    .unwrap();
    assert_eq!((text("f"), text("g")), (text("c"), text("c")));
    assert_eq!((text("h"), text("b").len()), ("x\n".into(), 69));
    std::os::unix::fs::symlink("/etc/hostname", file("link")).unwrap();
    fs::write(dir.path().join("outside"), "x").unwrap();
    for (command, reason) in [
        ("['rm', 'a']", "there is no such file"),
        ("['cat', 'a'], to('b')", "No such file"),
        (
            "['cat', 'b', 'c'], to('b', 'appendTo')",
            "b is input and output",
        ),
        ("['shuf', 'b'], to('b')", "b is input and output"),
        ("['cp', 'b', 'b'], at", "b is input and output"),
        (
            "['cat', 'b'], {...to('k'), stderr: {to: 'log/a/b'}}",
            "b is input and output",
        ),
        (
            "['cp', 'b', 'k'], {...at, stderr: {to: 'log/a/b'}}",
            "b is input and output",
        ),
        ("['mv', 'b', 'k'], to('b')", "b is input and output"),
        (
            "['split', '-l', '9', 'b'], to('b')",
            "b is input and output",
        ),
        ("['cat', 'b'], at", "needs a file for its output"),
        ("['cat', 'link'], to('c')", "cannot access helper path"),
        ("['mv', 'link', 'c'], at", "is no file"),
        (
            "['cp', 'b', '../../../outside'], at",
            "cannot access helper path",
        ),
        (
            "['cat', '/etc/hostname'], to('c')",
            "cannot access helper path",
        ),
        ("['mv', '-f', 'b', 'c'], at", "unsupported scenario command"),
        ("['split', '-l', '0', 'b'], at", "needs a number of lines"),
        ("['sed', 'w x', 'b'], to('c')", "unsupported sed script"),
    ] {
        let command = match command.contains("], ") {
            true => command.to_owned(),
            false => format!("{command}, at"),
        };
        let error = run(&format!("spt.exec({command})")).unwrap_err();
        assert!(error.contains(reason), "{command}: {error}");
    }
    assert_eq!(text("c"), "one\ntwo\nthree\n");
    assert_eq!(text("b").len(), 69);
}

#[test]
#[cfg(unix)]
fn a_relative_home_is_found_from_every_directory() {
    let here = std::env::current_dir().unwrap();
    let dir = tempfile::tempdir_in(&here).unwrap();
    fs::create_dir_all(dir.path().join("log/a")).unwrap();
    fs::write(dir.path().join("log/a/one"), "1").unwrap();
    let home = dir.path().strip_prefix(&here).unwrap();
    execute(
        "const a = spt.homeDir() + '/log/a';
         spt.exec(['cp', a + '/one', 'two'], {cwd: a, stderr: {to: a + '/log'}})",
        &json!({}),
        home,
        true,
        Arc::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(fs::read(dir.path().join("log/a/two")).unwrap(), b"1");
}

#[test]
fn a_recorded_script_does_nothing() {
    let variables = [("N", "2"), ("RUN_TIME", "90"), ("S3_BUCKET", "old")];
    let variables = variables.map(|(name, value)| (name.to_owned(), value.to_owned()));
    let read = |source: &str| spt_js::record(source, &variables.clone().into(), "${HOME}");
    let events = read(
        r#"
        const parent = {storage: {driver: {type: "s3"}}};
        for (let i = 1; i <= Number(N); i++) {
            Load.config(parent).config({"load-step-id": "s" + i, load: {step: {limit: {time: RUN_TIME}}}}).run();
        }
        print("nothing");
        var cmd_1 = new java.lang.ProcessBuilder().command("/bin/sh", "-c", "sleep 5s").inheritIO().start();
        cmd_1.waitFor();
        java.lang.Thread.sleep(1500);
        const file = new java.io.File(MONGOOSE_HOME = spt.homeDir(), "log/x");
        file.getParentFile().mkdirs();
        new java.lang.ProcessBuilder("cat", "x").directory(file.getParentFile())
            .redirectOutput(java.lang.ProcessBuilder.Redirect.appendTo(file)).start().waitFor();
        ReadVerifyLoad.run();
        if (spt.env("S3_BUCKET") !== "old") throw new Error("no variable");
    "#,
    )
    .unwrap();
    let step = |class: &str, config: Vec<Value>| {
        Event::Load(Load {
            class: class.into(),
            config,
            appended: vec![],
        })
    };
    let load = |id| {
        let own = json!({"load-step-id": id, "load": {"step": {"limit": {"time": "90"}}}});
        step(
            "Load",
            vec![json!({"storage": {"driver": {"type": "s3"}}}), own],
        )
    };
    let argv = |args: &[&str]| args.iter().map(|arg| (*arg).to_owned()).collect();
    assert_eq!(
        events,
        [
            load("s1"),
            load("s2"),
            Event::Command(spt_js::Command {
                argv: argv(&["/bin/sh", "-c", "sleep 5s"]),
                ..Default::default()
            }),
            Event::Sleep(1500.0),
            Event::Command(spt_js::Command {
                argv: argv(&["cat", "x"]),
                cwd: Some("${HOME}/log".into()),
                output: Some(Output {
                    path: "${HOME}/log/x".into(),
                    append: true
                }),
            }),
            step("ReadVerifyLoad", vec![]),
        ]
    );
    for (source, reason) in [
        (
            "Load.start()",
            "parallel scenarios are not implemented for replay",
        ),
        ("Load.config(NOBODY)", "NOBODY is not defined"),
        (
            "config.stringVal('item-data-size')",
            "needs the setting item-data-size of its engine",
        ),
        ("while (true) {}", "time limit"),
        ("while (true) Load.run()", "step limit"),
        ("Promise.resolve()", "asynchronous"),
    ] {
        let error = read(source).unwrap_err();
        assert!(error.contains(reason), "{source}: {error}");
    }
}
