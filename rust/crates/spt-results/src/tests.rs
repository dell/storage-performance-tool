//! Reports of small runs in the layouts of v5 and v6.
use super::*;
use crate::{
    params::Workload,
    rows::{MIXED, RANGE_COUNTS},
};
use serde_json::{Value, json};
use std::fs;
use tempfile::TempDir;

const TOTALS: &str = "OpType,NodeCount,CountSucc,CountFail,Size,StepDuration[s],TPAvg[op/s],BWAvg[MiB/s],LatencyAvg[us],LatencyQ_0.5[us],TtfbQ_0.5[us]";
const WINDOW: &str = ",SteadyTrend[%],SteadyCV,SteadyStatus";
const CREATED: &str = "CREATE,1,100,2,629145600,6,10,100,1500,1000,0";
const READ: &str = "READ,1,100,0,419430400,4,10,100,1500,1000,4200";

struct Run(TempDir, Params, Option<Integrity>);

impl Run {
    fn new(workload: &str, steps: &[&str]) -> Self {
        let params = Params {
            generated_at: "2026-11-15T07:00:00-05:00".into(),
            workload_type: workload.into(),
            results_root: "/old/place/run-1".into(),
            scenario_params: Workload {
                object_size: "1MB".into(),
                ..Workload::default()
            },
            expected_step_ids: steps.iter().map(|id| (*id).to_owned()).collect(),
            ..Params::default()
        };
        Self(tempfile::tempdir().unwrap(), params, None)
    }

    /// Write a file of a step that has the others that it needs.
    fn step(&self, id: &str, files: &[(&str, &str)]) -> &Self {
        let dir = self.0.path().join("log").join(id);
        if !dir.exists() {
            fs::create_dir_all(&dir).unwrap();
            for name in [
                "engine.build.json",
                "config.yaml",
                "errors.log",
                "messages.log",
            ] {
                fs::write(dir.join(name), "").unwrap();
            }
        }
        for (name, text) in files {
            fs::write(dir.join(name), text).unwrap();
        }
        self
    }

    fn totals(&self, id: &str, rows: &str) -> &Self {
        self.step(id, &[("metrics.total.csv", &format!("{TOTALS}\n{rows}\n"))])
    }

    fn load(&self) -> Summary {
        let root = self.0.path();
        let mut index = Index::look(root, None, &[], []).unwrap();
        // Steps of a test can begin within the same moment.
        index.steps.sort_by(|a, b| a.step_id.cmp(&b.step_id));
        let mut index = serde_json::to_value(&index).unwrap();
        index["integrity"] = json!(self.2);
        fs::write(root.join(INDEX), index.to_string()).unwrap();
        fs::write(root.join(PARAMS), json!(self.1).to_string()).unwrap();
        Summary::load(root).unwrap()
    }
}

#[test]
fn a_report_is_that_of_v5() {
    let run = Run::new("mixed", &["mt-1-create", "mt-2-read"]);
    run.totals("mt-1-create", CREATED).totals("mt-2-read", READ);
    let expected = "\
Run run-1 (2026-11-15 12:00:00)
Environment
• CLI unavailable (not recorded)
• Engine unavailable (engine identity was not recorded)

Performance by Phase
┌────────┬────────────┬───────────────┬───────────────┬──────────────────┐
│ Phase  │   IOPS Avg │   IOPS Steady │ Bandwidth Avg │ Bandwidth Steady │
├────────┼────────────┼───────────────┼───────────────┼──────────────────┤
│ Create │ 10.0 ops/s │ n/a (missing) │     100 MiB/s │    n/a (missing) │
│ Read   │ 10.0 ops/s │ n/a (missing) │     100 MiB/s │    n/a (missing) │
└────────┴────────────┴───────────────┴───────────────┴──────────────────┘
┌────────┬─────────────┬─────────┬────────────┬─────────────┬──────────┬────────┐
│ Phase  │ Object Size │ Success │ Data Moved │ Latency P50 │ TTFB P50 │ Failed │
├────────┼─────────────┼─────────┼────────────┼─────────────┼──────────┼────────┤
│ Create │ 1.00 MiB    │     100 │ 600.00 MiB │     1.00 ms │        — │      2 │
│ Read   │ 1.00 MiB    │     100 │ 400.00 MiB │     1.00 ms │  4.20 ms │      0 │
└────────┴─────────────┴─────────┴────────────┴─────────────┴──────────┴────────┘
Totals: duration 10s, data moved 1000.00 MiB
Warnings:
    Create: 2 requests failed
";
    let summary = run.load();
    assert_eq!(summary.compact(), expected);

    let build = Build {
        version: "6.0.0".into(),
        revision: "a".repeat(40),
        build_id: "id".into(),
        ..Build::default()
    };
    let hosts = ["one.example".to_owned(), "two.example".to_owned()];
    let identity = Identity::same(7, String::new(), 1, build, &hosts);
    let mut run = Run::new("read", &["mt-1-seed", "mt-2-read"]);
    let root = run.0.path().to_owned();
    fs::write(root.join(ENGINES), json!(identity).to_string()).unwrap();
    run.1.engine_info_file = ENGINES.into();
    run.1.cli = Launcher {
        version: "6.0.0".into(),
        revision: "b".repeat(40),
        ..Launcher::default()
    };
    run.1.hosts = hosts
        .map(|host| Host {
            original: host,
            ..Host::default()
        })
        .into();
    run.1.scenario_params = Workload {
        run_id: 7,
        threads: 8,
        endpoints: vec!["http://s3.example:9020".into()],
        bucket: "spt-bench".into(),
        duration: "60s".into(),
        ..run.1.scenario_params
    };
    let steady = format!(
        "{TOTALS}{WINDOW}\n{READ},1,0.1,valid\n",
        READ = READ.replace(",10,100,", ",12.5,125,")
    );
    run.totals("mt-1-seed", &CREATED.replace(",2,", ",0,"))
        .totals("mt-2-read", READ)
        .step("mt-2-read", &[("metrics.steady.total.csv", &steady)]);
    let index = Index::look(&root, None, &[], [ENGINES.to_owned(), "other".into()]).unwrap();
    assert_eq!(index.run_files.len(), 1);
    fs::write(root.join(INDEX), json!(index).to_string()).unwrap();
    fs::write(root.join(PARAMS), json!(run.1).to_string()).unwrap();
    let expected = "\
============================================================
 SPT Run Summary  •  run-1  •  2026-11-15 12:00:00 UTC
============================================================

Environment
  • CLI                6.0.0 (bbbbbbbbbbbb)
  • Engine             6.0.0 (aaaaaaaaaaaa), 2 participants, consistency verified
  • Hosts (2)          one.example, two.example

Workload Configuration
  • Workload           Read
  • Object size        1.00 MiB
  • Threads            8
  • Endpoints          http://s3.example:9020
  • Bucket             spt-bench
  • Requested duration 60s

Performance by Phase
┌───────┬────────────┬───────────────┬───────────────┬──────────────────┐
│ Phase │   IOPS Avg │   IOPS Steady │ Bandwidth Avg │ Bandwidth Steady │
├───────┼────────────┼───────────────┼───────────────┼──────────────────┤
│ Seed  │ 10.0 ops/s │ n/a (missing) │     100 MiB/s │    n/a (missing) │
│ Read  │ 10.0 ops/s │    12.5 ops/s │     100 MiB/s │        125 MiB/s │
└───────┴────────────┴───────────────┴───────────────┴──────────────────┘
┌───────┬─────────────┬─────────┬────────────┬─────────────┬──────────┬────────┐
│ Phase │ Object Size │ Success │ Data Moved │ Latency P50 │ TTFB P50 │ Failed │
├───────┼─────────────┼─────────┼────────────┼─────────────┼──────────┼────────┤
│ Seed  │ 1.00 MiB    │     100 │ 600.00 MiB │     1.00 ms │        — │      0 │
│ Read  │ 1.00 MiB    │     100 │ 400.00 MiB │     1.00 ms │  4.20 ms │      0 │
└───────┴─────────────┴─────────┴────────────┴─────────────┴──────────┴────────┘

Run Totals
  • Duration           10s
  • Data moved         1000.00 MiB
";
    let summary = Summary::load(&root).unwrap();
    assert_eq!(summary.full(), expected);
    assert_eq!(summary.console(), expected);
}

#[test]
fn files_of_v5_lie_side_by_side() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(
        Summary::load(root)
            .unwrap_err()
            .ends_with("has no results of a run")
    );
    fs::write(
        root.join("mt-1-read.metrics.total.csv"),
        format!("{TOTALS}\n{READ}\n"),
    )
    .unwrap();
    let file = |name: &str, status: &str| json!({"name": format!("mt-1-read.{name}"), "status": status, "size": 1});
    let files = [
        file("metrics.total.csv", "ok"),
        file("errors.log", "missing"),
        file("messages.log", "error"),
        file("custody.json", "missing"),
    ];
    let index = json!({"steps": [{"stepId": "mt-1-read", "files": files}], "runFiles": null});
    fs::write(root.join(INDEX), index.to_string()).unwrap();
    let text = Summary::load(root).unwrap().full();
    for part in [
        "│ Read  │ 4.00 MiB avg │     100 │ 400.00 MiB │",
        "  • mt-1-read missing required artifacts: errors.log, messages.log\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    // Nothing outside of the directory belongs to a run.
    let index = index
        .to_string()
        .replace("mt-1-read.metrics", "log/mt-1-read/../metrics");
    fs::write(root.join(INDEX), index).unwrap();
    let text = Summary::load(root).unwrap().full();
    assert!(
        text.contains("Read metrics unavailable (no metrics.total.csv)"),
        "{text}"
    );
    fs::write(root.join(INDEX), "{").unwrap();
    assert!(
        Summary::load(root)
            .unwrap_err()
            .starts_with("index.json is not valid")
    );
}

#[test]
fn steps_without_metrics_are_named() {
    let run = Run::new("write", &["mt-1-create", "mt-2-read", "mt-3-cleanup"]);
    run.totals("mt-1-create", CREATED).step("mt-2-read", &[]);
    let summary = run.load();
    let text = summary.full();
    for part in [
        "│ Read   │ — ",
        "Run Totals (1 of 2 phases)\n  • Duration           6s\n  • Data moved         600.00 MiB\n  • Failed requests    2 (counted phases only)\n",
        "  • Not counted        Read (metrics unavailable)\n  • Missing steps      mt-3-cleanup\n",
        "  • Read metrics unavailable (no metrics.total.csv)\n",
        "  • mt-2-read missing required artifacts: metrics.total.csv\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    let part = "Totals (1 of 2 phases): duration 6s, data moved 600.00 MiB\n";
    assert!(summary.compact().contains(part));

    // Nothing is known, and not that it was nothing.
    let run = Run::new("write", &["mt-1-create", "mt-2-create"]);
    let summary = run.load();
    let text = summary.full();
    for part in [
        "│ Create │ —",
        "Run Totals\n  • Duration           unavailable\n",
        "  • Not counted        Create ×2 (not in results)\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    assert!(
        summary
            .compact()
            .contains("Totals: unavailable (no phase has metrics)\n")
    );
}

/// The settings of a step whose totals nobody wants.
const SEED: &str = "load: {op: {type: create, limit: {count: 20, fail: {count: 3}}}}\noutput: {metrics: {summary: {persist: false}}}\n";

#[test]
fn a_seed_says_what_it_has_left() {
    let lifecycle = "worker,selected,accepted,failed,unattempted,unresolved\n0,20,8,3,9,0\n";
    let custody = |stop: &str| json!({ "stop": stop }).to_string();
    let run = Run::new("read", &["mt-1-seed", "mt-2-read"]);
    let files = [
        ("config.yaml", SEED),
        ("operation.lifecycle.csv", lifecycle),
        ("custody.json", &custody("FailureLimit")),
    ];
    run.step("mt-1-seed", &files).totals("mt-2-read", READ);
    let summary = run.load();
    let text = "Seed: wrote 8 of 20 objects (3 failed, 9 not attempted) and stopped at its failure limit (load.op.limit.fail.count 3); later phases used only the objects written (operation.lifecycle.csv)";
    assert_eq!(summary.warnings, [text]);
    let text = summary.full();
    assert!(
        !text.contains("│ Seed") && text.contains("\nRun Totals\n"),
        "{text}"
    );

    run.step("mt-1-seed", &[("custody.json", &custody("Exhausted"))]);
    let text = "Seed: wrote 8 of 20 objects (3 failed, 9 not attempted); later phases used only the objects written (operation.lifecycle.csv)";
    assert_eq!(run.load().warnings, [text]);
    // Without a limit for the count nobody knows how many there should be.
    run.step(
        "mt-1-seed",
        &[("config.yaml", &SEED.replace("count: 20, ", ""))],
    );
    assert!(run.load().warnings.is_empty());

    // v5, which has no custody, counts the requests of uploads in parts.
    let parts = format!("{SEED}item: {{data: {{ranges: {{threshold: 5MB}}}}}}\n");
    run.step("mt-1-seed", &[("config.yaml", &parts)]);
    assert_eq!(run.load().warnings, [text]);
    fs::remove_file(run.0.path().join("log/mt-1-seed/custody.json")).unwrap();
    assert!(run.load().warnings.is_empty());
}

#[test]
fn a_step_says_why_it_ended_early() {
    let limits = "load: {op: {type: read, limit: {fail: {count: 5}}}, step: {limit: {time: 2m}}}\n";
    let lifecycle = "worker,selected,accepted,failed,unattempted,unresolved\n0,108,100,5,0,3\n";
    let run = Run::new("read", &["mt-1-read"]);
    let files = [
        ("config.yaml", limits),
        ("operation.lifecycle.csv", lifecycle),
        ("custody.json", r#"{"stop": "FailureLimit"}"#),
    ];
    let failed = READ.replace(",100,0,", ",100,5,");
    run.step("mt-1-read", &files).totals("mt-1-read", &failed);
    let expected = [
        "Read: 3 operations unresolved at the stop, in neither Success nor Failed; Data Moved can include their bytes (operation.lifecycle.csv)",
        "Read: 5 requests failed",
        "Read: stopped at its failure limit after 5 failed requests (load.op.limit.fail.count 5), 4s into its 2m time limit",
    ];
    assert_eq!(run.load().warnings, expected);
    // Steps with the same label have their ID.
    run.totals("mt-2-read", &failed);
    let warnings = run.load().warnings;
    assert!(
        warnings.contains(&"Read (mt-2-read): 5 requests failed".into()),
        "{warnings:?}"
    );
}

#[test]
fn a_window_that_was_not_steady_has_a_note() {
    let run = Run::new("read", &["mt-1-read"]);
    let load = |rows: &str| {
        let steady = format!("{TOTALS}{WINDOW}\n{rows}\n");
        run.totals("mt-1-read", READ)
            .step("mt-1-read", &[("metrics.steady.total.csv", &steady)]);
        run.load()
    };
    let summary = load(&format!("{READ},-60.5,0.75,valid"));
    let text = "Read: a valid steady window's rate didn't hold (trend -60.5%, CV 0.75), so a steady rate may hide a fall such as an outage (uncalibrated cutoffs: trend <= -50%, CV >= 0.5)";
    assert_eq!(summary.warnings, [text]);
    for (row, reason) in [
        (format!("{READ},,,short"), "short"),
        ("READ,1,,,,,,,,,,,,not-reached".into(), "not reached"),
        ("READ,1,,,,,,,,,,,,incomplete".into(), "incomplete"),
        ("READ,1,,,,,,,,,,1,0,valid".into(), "unreadable"),
        (format!("{READ},1,0,valid\n{READ},1,0,valid"), "unreadable"),
    ] {
        let summary = load(&row);
        let text = summary.compact();
        assert!(text.contains(&format!("│ n/a ({reason}) │")), "{text}");
        assert!(summary.warnings.is_empty(), "{:?}", summary.warnings);
    }
}

#[test]
fn a_mixed_step_has_all_operations() {
    let mut run = Run::new("mixed", &["mt-1-mixed"]);
    let all = &mut run.1.scenario_params;
    (all.get_distrib, all.put_distrib, all.stat_distrib) = (60, 30, 10);
    let rows = [
        CREATED,
        READ,
        "STAT,1,0,7,0,5,0,0,0,0,0",
        "DELETE,1,0,0,0,5,0,0,0,0,0",
    ];
    run.totals("mt-1-mixed", &rows.join("\n"));
    let summary = run.load();
    let text = summary.full();
    for part in [
        "│ Mixed │ 20.0 ops/s │ n/a (missing) │     200 MiB/s │",
        "│ Mixed │ 1.00 MiB    │     200 │ 1000.00 MiB │     see ops │  see ops │      9 │",
        "Configured distribution: READ 60%, STAT 10%, CREATE 30%\n",
        "│ READ      │        60% │ 47.8% (100) │     100 │       0 │",
        "│ DELETE    │         0% │      0% (0) │",
        "  • Duration           6s\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    let places = MIXED.map(|name| text.find(&format!("\n│ {name} ")).unwrap());
    assert!(places.is_sorted());
}

#[test]
fn an_operation_that_only_fails_is_a_failure_of_its_phase() {
    let judge = |counts: &[(&str, u64, u64)]| {
        let counts = counts
            .iter()
            .map(|(name, good, bad)| ((*name).to_owned(), (*good, *bad)));
        failures("mt-2-mixed", &counts.collect())
    };
    let end = "of phase Mixed failed (7 failed, 0 succeeded)";
    for (counts, text) in [
        (
            &[("READ", 1, 2), ("STAT", 0, 7), ("DELETE", 0, 0)][..],
            format!("every STAT request {end}"),
        ),
        (
            &[("READ", 1, 2), ("DELETE", 0, 7)],
            format!("every DELETE request {end}"),
        ),
        (&[("STAT", 0, 7)], format!("every request {end}")),
        (
            &[("LIST", 0, 1)],
            "phase Mixed found no objects and 1 request failed".into(),
        ),
    ] {
        assert_eq!(judge(counts), [text]);
    }
    for counts in [("STAT", 1, 7), ("STAT", 0, 0), ("DELETE", 0, 7)] {
        assert!(judge(&[counts]).is_empty());
    }
}

#[test]
fn numbers_without_a_sum_break_nothing() {
    let most = (1_u64 << 56) - 1;
    let rows = |operation: &str| {
        let row = format!("{operation},1,{most},{most},{most},1,1,1,1,1,0");
        vec![row; 300].join("\n")
    };
    let mut run = Run::new("script", &[]);
    run.totals("one", &rows("READ"));
    run.totals("two", &format!("{}\n{}", rows("READ"), rows("CREATE")));
    let counters = ["rdma_transferred", "rdma_timed_out", "http_fallback"];
    let stats = DriverStats {
        driver: "s3-rdma".into(),
        counters: counters.map(|name| (name.to_owned(), u64::MAX)).into(),
        ..DriverStats::default()
    };
    run.1.driver_stats.insert("one".into(), stats);
    let text = run.load().full();
    assert!(text.contains(&u64::MAX.to_string()), "{text}");
}

#[test]
fn a_verification_without_an_index_has_failed() {
    let mut run = Run::new("write-verify", &["mt-1-create"]);
    run.1.lifecycle.workload.state = "COMPLETED".into();
    run.totals("mt-1-create", "CREATE,1,5,0,5120,2,2.5,0.5,1500,1000,0");
    let text = run.load().full();
    let why = "The verification failed: it has left no index.json with its result";
    assert!(text.contains(why), "{text}");
    fs::write(run.0.path().join(PARAMS), json!(run.1).to_string()).unwrap();
    let text = runs(run.0.path().parent().unwrap()).unwrap().unwrap();
    let name = run.0.path().file_name().unwrap().to_string_lossy();
    let line = text.lines().find(|line| line.contains(&*name)).unwrap();
    assert!(line.contains("│ write-verify │ FAILED "), "{text}");
}

#[test]
fn only_one_known_program_is_consistent() {
    let known = Build {
        version: "6.0.0".into(),
        build_id: "id".into(),
        ..Build::default()
    };
    let unnamed = Build {
        build_id: String::new(),
        ..known.clone()
    };
    let unknown = Build {
        version: String::new(),
        ..known.clone()
    };
    for (builds, good) in [
        (vec![known.clone()], true),
        (vec![known.clone(), known], false),
        (vec![unnamed], false),
        (vec![unknown], false),
        (vec![], false),
    ] {
        let first = builds.first().cloned().unwrap_or_default();
        let mut identity = json!(Identity::same(7, String::new(), 1, first, &[]));
        identity["builds"] = json!(builds);
        let mut run = Run::new("read", &["mt-1-read"]);
        run.1.engine_info_file = ENGINES.into();
        run.totals("mt-1-read", "READ,1,5,0,5120,2,2.5,0.5,1500,1000,0");
        let root = run.0.path();
        fs::write(root.join(ENGINES), identity.to_string()).unwrap();
        run.load();
        fs::remove_file(root.join(INDEX)).unwrap();
        let text = Summary::load(root).unwrap().full();
        assert_eq!(text.contains("consistency verified"), good, "{text}");
    }
}

#[test]
fn loads_that_do_the_same_add_up() {
    let run = Run::new("script", &[]);
    let rows = "CREATE,1,5,1,5120,2,2.5,0.5,1500,1000,0\nCREATE,1,9,0,9216,4,4.5,1.5,1500,2000,0";
    run.totals("one-create", rows).totals("two-create", rows);
    // What they do counts, and not their name.
    let listed = Run::new("script", &[]);
    let text = listed.totals("file-list", rows).load().full();
    assert!(
        text.contains("  • Data moved         14.00 KiB\n"),
        "{text}"
    );
    let text = run.load().full();
    for part in [
        "│ Create (one-create) │ 7.00 ops/s │ n/a (missing) │    2.00 MiB/s │",
        "│ Create (two-create) │ 1.00 MiB    │      14 │  14.00 KiB │     2.00 ms │",
        "  • Duration           8s\n  • Data moved         28.00 KiB\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
}

#[test]
fn what_is_left_of_several_runs_is_not_one() {
    let mut run = Run::new("read", &[]);
    for (id, number) in [("a-1", 7), ("b-1", 8), ("c-1", 9)] {
        run.totals(id, READ)
            .step(id, &[("config.yaml", &format!("run: {{id: {number}}}\n"))]);
    }
    let root = run.0.path().to_owned();
    let ids = |summary: &Summary| {
        let ids = summary.steps.iter().map(|step| step.id.clone());
        ids.collect::<Vec<_>>()
    };
    let nobody = Summary::load(&root).unwrap();
    assert_eq!(ids(&nobody).len(), 3);
    assert_eq!(nobody.warnings, ["these are the steps of 3 runs"]);
    // The third one has an ID of its own, which only the run itself knew.
    run.1.scenario_params.run_id = 7;
    run.1.expected_step_ids = vec!["a-1".into(), "c-1".into()];
    fs::write(root.join(PARAMS), json!(run.1).to_string()).unwrap();
    assert_eq!(ids(&Summary::load(&root).unwrap()), ["a-1", "c-1"]);
    let index = Index::look(&root, Some(8), &[], []).unwrap();
    fs::write(root.join(INDEX), json!(index).to_string()).unwrap();
    let summary = Summary::load(&root).unwrap();
    assert_eq!(ids(&summary), ["a-1", "c-1"]);
    assert_eq!(summary.warnings, ["index.json belongs to another run"]);
}

#[test]
fn a_phase_without_metrics_is_no_empty_one() {
    let run = Run::new("mock", &["mt-1-create"]);
    let quiet = "output: {metrics: {summary: {persist: false}}}\n";
    run.step("mt-1-create", &[("config.yaml", quiet)]);
    let text = run.load().full();
    for part in [
        "  • Data moved         unavailable\n",
        "Create (without metrics on purpose)",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
}

#[cfg(unix)]
#[test]
fn a_pipe_is_no_result() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(INDEX);
    let made = std::process::Command::new("mkfifo").arg(&path).status();
    assert!(made.unwrap().success());
    assert!(Index::read(dir.path()).is_err());
}

#[test]
fn a_delete_counts_requests() {
    let id = "mt-2-delete";
    let mut run = Run::new("delete", &[id]);
    run.1.delete_metrics.insert(
        id.into(),
        json!({"timing": {"latency": {"count": 3, "p50_us": 2500}}}),
    );
    run.totals(id, "DELETE,1,3,0,0,1,3,0,1500,1000,900");
    let text = run.load().full();
    for part in [
        "│ Delete │ 3.00 ops/s │ n/a (missing) │             — │                — │",
        "│ Delete │ —           │ 3 logical API requests │          — │     2.50 ms │        — │      0 │",
        "\nDELETE Results — Delete\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
}

#[test]
fn a_listing_counts_what_it_has_selected() {
    let mut run = Run::new("read-verify", &["mt-1-list", "mt-2-read"]);
    run.1.scenario_params.object_size.clear();
    run.2 = Some(Integrity {
        complete: true,
        selection_counts_valid: true,
        selection_source_count: 9,
        selection_count: 8,
        ..Integrity::default()
    });
    run.totals("mt-1-list", "LIST,1,9,0,900,2,4.5,0.1,1500,1000,900")
        .totals("mt-2-read", READ);
    let text = run.load().full();
    for part in [
        "│ Phase │       Rate Avg │   Rate Steady │",
        "│ List  │ 4.00 objects/s │",
        "│ 8 object identities │",
        "Integrity Verification\n  • Finalization       complete\n",
        "  • Discovery          source 9, unique 0, selected 8, delete markers excluded 0\n",
        "  • Object size        discovered at runtime\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
}

#[test]
fn parts_of_objects_have_their_own_counts() {
    let header = "schema_version,engine_run_id,step_id,worker_id,context_index,terminal,size,fixed_offset,alignment,overflow";
    let header = format!("{header},{}", RANGE_COUNTS.join(","));
    let row = |worker: u32, run: u32| {
        format!("1,{run},mt-1-read,{worker},0,true,10,,1,false,5,3,1,1,0,4,30,0,1,0,0")
    };
    let mut run = Run::new("read", &["mt-1-read"]);
    run.1.scenario_params.run_id = 7;
    run.totals("mt-1-read", &READ.replace("READ,1,", "READ,2,"));
    let load = |rows: [String; 2]| {
        let text = format!("{header}\n{}\n", rows.join("\n"));
        run.step("mt-1-read", &[("range.read.csv", &text)]);
        run.load()
    };
    let summary = load([row(0, 7), row(1, 7)]);
    let text = summary.full();
    for part in [
        "Partial READ — mt-1-read\n  Terminal: true; selected 10, successful 6, failed 2, unattempted 2, unresolved 0\n",
        "  Requests sent: 8; validated successful bytes: 60\n  Worker count: 2, checked against READ metrics\n",
        "  Worker 1 context 0: size 10 bytes, random, alignment 1\n",
    ] {
        assert!(text.contains(part), "{part}\n{text}");
    }
    assert!(summary.warnings.is_empty(), "{:?}", summary.warnings);
    let text = "Read: range.read.csv has 1 worker, but the metrics have 2";
    assert_eq!(load([row(0, 7), row(0, 7)]).warnings, [text]);
    let text = "Read: range.read.csv belongs to another run";
    assert_eq!(load([row(0, 7), row(1, 8)]).warnings, [text]);
}

#[test]
fn only_steps_of_the_run_are_in_its_index() {
    let run = Run::new("read", &[]);
    for (id, number) in [("a-1", 7), ("b-1", 8)] {
        run.step(id, &[("config.yaml", &format!("run: {{id: {number}}}\n"))]);
    }
    let root = run.0.path();
    // Loads of a step have directories beside it.
    fs::create_dir(root.join("log/c-1")).unwrap();
    let ids = |run| {
        let index = Index::look(root, run, &[], []).unwrap();
        let mut ids: Vec<_> = index.steps.into_iter().map(|step| step.step_id).collect();
        ids.sort();
        ids
    };
    assert_eq!(ids(None), ["a-1", "b-1"]);
    assert_eq!(ids(Some(8)), ["b-1"]);
    let index = Index::look(root, Some(7), &[], []).unwrap();
    let index: Value = json!(index);
    let file = &index["steps"][0]["files"][0];
    assert_eq!(
        (&file["name"], &file["status"], &file["content_type"]),
        (
            &json!("log/a-1/config.yaml"),
            &json!("ok"),
            &json!("application/yaml")
        )
    );
    assert!(
        index["steps"][0]["completedAt"]
            .as_str()
            .unwrap()
            .ends_with('Z')
    );
    let nothing = Index::look(&root.join("nowhere"), None, &[], []).unwrap();
    assert!(nothing.steps.is_empty());
}

#[test]
fn runs_are_listed_from_the_newest() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path();
    assert_eq!(runs(root).unwrap(), None);
    for (name, file, text) in [
        (
            "old",
            PARAMS,
            r#"{"generatedAt":"2026-11-15T07:00:00-05:00","workloadType":"read","lifecycle":{"workload":{"state":"FAILED"}}}"#,
        ),
        ("new", INDEX, "{}"),
        (
            "unproved",
            PARAMS,
            r#"{"generatedAt":"2026-11-14T07:00:00-05:00","workloadType":"read-verify","lifecycle":{"workload":{"state":"COMPLETED"}}}"#,
        ),
        (
            "unproved",
            INDEX,
            r#"{"integrity":{"complete":true,"empty_selection":true}}"#,
        ),
        ("none", "other.json", "{}"),
        ("direct/log/step", "engine.build.json", "{}"),
    ] {
        fs::create_dir_all(root.join(name)).unwrap();
        fs::write(root.join(name).join(file), text).unwrap();
    }
    fs::write(root.join("a.txt"), "").unwrap();
    let table = runs(root).unwrap().unwrap();
    let rows: Vec<Vec<&str>> = table
        .lines()
        .filter(|line| line.starts_with('│'))
        .map(|line| line.trim_matches('│').split(" │ ").map(str::trim).collect())
        .collect();
    assert_eq!(rows[0], ["Run", "Ended (UTC)", "Workload", "State"]);
    let mut newest = [rows[1][0], rows[2][0]];
    newest.sort();
    assert_eq!(newest, ["direct", "new"]);
    assert_eq!(rows[3], ["old", "2026-11-15 12:00:00", "read", "FAILED"]);
    assert_eq!(rows[4][2..], ["read-verify", "FAILED"]);
    assert_eq!(rows.len(), 5);
    assert!(!is_run(root) && is_run(&root.join("direct")));
}
