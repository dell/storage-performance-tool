use super::*;
use crate::HIST_MAX_US;
use serde_json::json;
use std::fs;
use std::thread;

fn step(config: Value) -> StepMetrics {
    StepMetrics::new(&config, "a<&\"'>", OpType::Read, 8, 2).unwrap()
}

fn tick(m: &StepMetrics, ms: u64, flight: u64, queued: u64) {
    m.observe(
        &mut m.state.lock().unwrap(),
        Duration::from_millis(ms),
        flight,
        queued,
    );
}

fn close(m: &StepMetrics, ms: u64, flight: u64) -> Value {
    m.close(
        &mut m.state.lock().unwrap(),
        Duration::from_millis(ms),
        "stop",
        flight,
    );
    m.json()["steady"].take()
}

#[test]
fn raised_warmup_floors_dips_but_still_observes_a_rising_gauge() {
    let m = step(json!({"output":{"metrics":{"steady":{"warmup":{"turnovers":2}}}}}));
    tick(&m, 0, 8, 0);
    for _ in 0..8 {
        m.record(0, true, 1, 10, 5);
    }
    tick(&m, 10, 1, 0); // sampled mean still 8
    tick(&m, 100, 2, 0); // sampled mean now 5
    for _ in 0..2 {
        m.record(0, false, 0, 0, 0);
    }
    tick(&m, 110, 6, 0); // instantaneous gauge above mean
    tick(&m, 120, 5, 0);
    m.record(1, false, 0, 0, 0);
    let s = close(&m, 130, 1);
    assert_eq!(s["start_seconds"], 0.12);
    assert_eq!(s["concurrency"]["mean"], 3.); // no new gauge samples
    assert_eq!(s["operations"]["failed_count"], 1);
    assert_eq!(s["status"], "short");
    assert!(s["cv"].is_null());
}

#[test]
fn default_warmup_uses_fresh_gauge_and_window_uses_only_new_samples() {
    let m = step(json!({}));
    tick(&m, 0, 8, 0);
    m.record(0, false, 0, 0, 0);
    tick(&m, 10, 1, 0);
    tick(&m, 100, 2, 0);
    tick(&m, 110, 8, 0);
    tick(&m, 200, 4, 0);
    for _ in 0..60 {
        m.record(0, true, 1024, 40, 30);
    }
    let s = close(&m, 20_010, 0);
    assert_eq!(s["status"], "valid");
    assert_eq!(s["start_seconds"], 0.01);
    assert_eq!(s["duration_seconds"], 20.);
    assert_eq!(s["concurrency"]["mean"], 3.);
    assert_eq!(s["turnovers"], 20.);
    assert_eq!(s["operations"]["success_rate_mean"], 3.);
    assert_eq!(s["bandwidth"]["bytes_rate_mean"], 3072.);
}

#[test]
fn exhaustion_requires_two_confirmed_observations_and_excludes_drain() {
    let m = step(json!({"output":{"metrics":{"steady":{"min":{"duration":0,"turnovers":0}}}}}));
    m.mark_scheduling_ended();
    m.record(0, true, 99, 1, 1);
    tick(&m, 0, 1, 10);
    tick(&m, 10, 1, 0);
    tick(&m, 20, 1, 1);
    tick(&m, 30, 1, 0);
    assert!(m.json().get("steady").is_none());
    m.record_with_ttfb(1, true, 17, 1025, 100, 120);
    m.meters().mark_corrupt(0);
    // A cut between the two calls shows neither.
    assert_eq!(m.json()["operations"]["corrupt_count"], 0);
    m.record(0, false, 0, 1, 0);
    tick(&m, 40, 1, 0);
    let s = &m.json()["steady"];
    assert_eq!(s["cause"], "scheduling exhaustion");
    assert_eq!(s["status"], "valid");
    assert_eq!(s["operations"]["success_count"], 1);
    assert_eq!(s["operations"]["failed_count"], 1);
    assert_eq!(s["operations"]["corrupt_count"], 1);
    assert_eq!(s["bandwidth"]["bytes_total"], 17);
    let t = &s["timing"]["duration"];
    assert_eq!(t["count"], 1);
    assert_eq!(t["min_us"], 1024);
    assert_eq!(t["max_us"], 1031);
    assert_eq!(t["mean_us"], 1028.); // histogram midpoint, not scalar 1025
    assert_eq!(s["timing"]["ttfb"]["mean_us"], 120.);
    assert!(s["start_cut_acquisition_ns"].is_number());
    assert!(s["end_cut_acquisition_ns"].is_number());
    m.record(0, true, 5, 15, 4);
    m.close_window("late stop", 0);
    m.finish();
    assert_eq!(&m.json()["steady"], s);
    assert_eq!(m.totals(), (3, 1, 121));
    assert_eq!(m.json()["timing"]["duration"]["mean_us"], 347.);
}

#[test]
fn stop_before_start_never_reopens_and_empty_window_is_short() {
    let cfg = json!({"output":{"metrics":{"steady":{"warmup":{"turnovers":0},"min":{"duration":0,"turnovers":0}}}}});
    let m = step(cfg.clone());
    m.tick(0, 0);
    m.close_window("cancel", 0);
    m.record(0, true, 1, 1, 1);
    m.tick(0, 0);
    let s = &m.json()["steady"];
    assert_eq!(s["status"], "not-reached");
    assert!(s["start_cut_acquisition_ns"].is_null());
    assert!(s.get("operations").is_none());
    let m = step(cfg);
    m.record(0, true, 1, 1, 1);
    tick(&m, 1, 8, 0);
    assert_eq!(close(&m, 2, 8)["status"], "short");
}

#[test]
fn timing_rules_clamp_overflow_and_omit_missing_samples() {
    let m = step(json!({}));
    m.record_with_ttfb(0, true, 1, 0, 50, 50);
    m.record_with_ttfb(0, true, 2, 20, 0, 21);
    m.record(1, true, 3, HIST_MAX_US + 5, 1025);
    m.record(1, false, 4, 10, 10);
    let t = &m.json()["timing"];
    assert_eq!(m.totals(), (3, 1, 6));
    assert_eq!(t["duration"]["count"], 2);
    assert_eq!(t["duration"]["overflow_count"], 1);
    assert_eq!(t["duration"]["max_us"], HIST_MAX_US);
    assert_eq!(t["latency"]["count"], 1);
    assert_eq!(t["latency"]["p99_us"], 1025);
    assert!(t["ttfb"].is_null());
}

#[test]
fn live_and_terminal_schema_and_limit_precedence() {
    let m = step(json!({
        "load":{"op":{"limit":{"count":3}},"step":{"limit":{"time":"2m"}}},
        "run":{"id":123,"cluster":{"id":"cluster"}}
    }))
    .with_node_id("node");
    m.record(0, true, 99, 20, 10);
    m.record(1, false, 0, 0, 0);
    tick(&m, 1000, 0, 0);
    let row = m.json();
    assert_eq!(row["limit"], json!({"type":"op_count","op_count":3}));
    assert_eq!(row["metrics_schema"], 5);
    assert_eq!(row["run_id"], "123");
    assert_eq!(row["cluster_id"], "cluster");
    assert_eq!(row["test_state"], 1);
    assert_eq!(row["completion_percent"], 67);
    assert_eq!(row["operations"]["success_rate_last"], 1.);
    assert!(row.get("terminal").is_none());
    // Keep the synthetic manager time behind the terminal clock.
    let mut m = m;
    m.started -= Duration::from_secs(1);
    m.finish();
    let terminal = m.fleet_json();
    assert_eq!(terminal["scope"], "fleet");
    assert_eq!(terminal["nodes_present"], json!(["node"]));
    assert_eq!(terminal["terminal"], true);
    assert_eq!(terminal["test_state"], 2);
    assert_eq!(terminal["operations"]["success_rate_last"], 0.);
    assert_eq!(terminal["overall_completion_percent"], 67);
    assert_eq!(terminal["timestamp"], m.json()["timestamp"]);
    assert_eq!(idle_json("node")["test_state"], 0);
}

#[test]
fn concurrent_recorders_and_closers_reconcile_after_join() {
    let m = step(json!({}));
    m.record(0, true, 1, 10, 1);
    m.tick(1, 0);
    thread::scope(|scope| {
        for shard in 0..2 {
            let m = &m;
            scope.spawn(move || {
                for i in 0..10_000 {
                    m.record(shard, i % 2 == 0, 1, 10, 1);
                }
            });
        }
        for cause in ["deadline", "cancel"] {
            let m = &m;
            scope.spawn(move || m.close_window(cause, 1));
        }
    });
    let before = m.json();
    m.finish();
    m.finish();
    let after = m.json();
    assert_eq!(m.totals(), (10_001, 10_000, 10_001));
    assert_eq!(after["timing"]["duration"]["count"], 10_001);
    assert_eq!(before["steady"], after["steady"]);
}

fn read_row(text: &str) -> std::collections::HashMap<&str, &str> {
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 2);
    let header = lines[0].split(',').collect::<Vec<_>>();
    // The first column is the only quoted cell and contains a comma.
    let (date, rest) = lines[1].split_once("\",").unwrap();
    assert!(date.starts_with('"') && date.contains(','));
    let row = std::iter::once(date)
        .chain(rest.split(','))
        .collect::<Vec<_>>();
    assert_eq!(header.len(), row.len());
    header.into_iter().zip(row).collect()
}

#[test]
fn artifact_columns_and_xml_match_one_frozen_step() {
    let dir = std::env::temp_dir().join(format!("spt-native-artifacts-{}", std::process::id()));
    let mut m = step(json!({"item":{"data":{"size":"4KB"}}}));
    m.started -= Duration::from_secs(2);
    m.record(0, true, 4096, 12, 10);
    m.tick(1, 0);
    m.write_periodic(&dir).unwrap();
    m.write_periodic(&dir).unwrap();
    m.record(1, true, 4096, 20, 15);
    m.record(0, false, 1, 1, 1);
    m.close_window("deadline", 1);
    m.record(1, true, 4096, 40, 20);
    m.write_artifacts(&dir).unwrap();
    let read = |name: &str| fs::read_to_string(dir.join(name)).unwrap();
    let periodic = read("metrics.csv");
    let total = read("metrics.total.csv");
    let steady = read("metrics.steady.total.csv");
    let xml = read("result.xml");
    fs::remove_dir_all(dir).unwrap();
    assert_eq!(periodic.lines().next(), Some(crate::METRICS_CSV_HEADER));
    assert_eq!(read_row(&periodic)["CountSucc"], "1");
    let row = read_row(&total);
    assert_eq!(row.len(), 43);
    assert_eq!(row["Size"], "12288");
    assert_eq!(row["DurationQ_0.25[us]"], "12");
    assert_eq!(row["DurationQ_0.5[us]"], "20");
    assert_eq!(row["LatencyQ_0.9[us]"], "20");
    assert_eq!(row["TtfbQ_0.999[us]"], "");
    assert!(steady.starts_with(total.lines().next().unwrap()));
    let row = read_row(&steady);
    let window = m.snapshot(Duration::ZERO).1.unwrap();
    let end = window.start.unwrap() + window.stats.as_ref().unwrap().sample.time;
    assert_eq!(
        row["DateTimeISO8601"].trim_start_matches('"'),
        spt_core::format_spt_iso8601_utc(m.wall_time(end))
    );
    assert_eq!(row.len(), 48);
    assert_eq!(row["CountSucc"], "1");
    assert_eq!(row["CountFail"], "1");
    assert_eq!(row["SteadyStatus"], "short");
    assert_eq!(row["DurationSum[s]"], "0.00002");
    assert_eq!(row["SteadyCV"], "");
    assert!(xml.starts_with("<result>\n<result id=\"a&lt;&amp;&quot;&apos;&gt;\""));
    assert!(xml.contains(
        "operation=\"READ\" threads=\"8\" RequestThreads=\"8\" clients=\"1\" error=\"1\""
    ));
    assert!(xml.contains("filesize=\"4KiB\""));
    assert!(xml.contains("bw_unit=\"MiBps\""));
    assert!(xml.ends_with("duration_max=\"40\" />\n</result>\n"));
}

#[test]
fn not_reached_has_only_identity_and_status_and_custom_quantiles() {
    let dir = std::env::temp_dir().join(format!("spt-native-short-{}", std::process::id()));
    let m =
        step(json!({"output":{"metrics":{"quantiles":["0.95",0.5,0.95],"average":{"period":0}}}}));
    m.write_artifacts(&dir).unwrap();
    assert!(!dir.join("metrics.csv").exists());
    let text = fs::read_to_string(dir.join("metrics.steady.total.csv")).unwrap();
    fs::remove_dir_all(dir).unwrap();
    let row = read_row(&text);
    assert_eq!(row.len(), 45);
    assert_eq!(row["SteadyStatus"], "not-reached");
    assert_eq!(row["DurationQ_0.95[us]"], "");
    assert_eq!(row.values().filter(|v| !v.is_empty()).count(), 5);
}

#[test]
fn precondition_disables_files_and_invalid_settings_fail_early() {
    let dir = std::env::temp_dir().join(format!("spt-native-disabled-{}", std::process::id()));
    let m = step(
        json!({"output":{"metrics":{"average":{"persist":false},"summary":{"persist":false}}}}),
    );
    m.write_artifacts(&dir).unwrap();
    assert!(!dir.exists());
    assert_eq!(m.json()["terminal"], true);
    for bad in [
        json!({"steady":{"min":{"duration":"2ms"}}}),
        json!({"steady":{"min":{"turnovers":-1}}}),
        json!({"steady":{"warmup":{"turnovers":"NaN"}}}),
        json!({"quantiles":[]}),
        json!({"quantiles":[1.0]}),
    ] {
        assert!(Settings::read(&json!({"output":{"metrics":bad}})).is_err());
    }
    let s =
        Settings::read(&json!({"output":{"metrics":{"steady":{"min":{"duration":"2.MINUTES"}}}}}))
            .unwrap();
    assert_eq!(s.min_duration, Duration::from_secs(120));
}

#[test]
fn reaching_a_count_is_not_a_terminal_publication() {
    let m = step(json!({"load":{"op":{"limit":{"count":1}}}}));
    m.record(0, true, 1, 1, 1);
    m.tick(0, 0);
    assert_eq!(m.json()["test_state"], 1);
    m.finish();
    assert_eq!(m.json()["test_state"], 2);
}

#[test]
fn a_page_counts_its_entries_with_one_timing() {
    let m = step(json!({}));
    for (shard, entries) in [(0, 1000), (1, 1), (0, 0)] {
        m.meters().mark_listed(shard, entries);
        m.meters().record_page(shard, 300, 200, 200);
    }
    // Nothing carries over to a page that states no entries.
    m.meters().record_page(0, 300, 200, 200);
    m.record(1, false, 0, 9, 0);
    m.finish();
    assert_eq!(m.totals(), (1001, 1, 0));
    assert_eq!(m.json()["timing"]["duration"]["count"], 2);
}

/// Loads of one step with their configurations and finished operations.
fn loads(all: &[(Value, u64)]) -> Vec<StepMetrics> {
    let ops = [OpType::Create, OpType::Read];
    let configs = all.iter().zip(ops).enumerate();
    let metrics = MetricsConfig::start_loads(configs.map(|(i, ((config, _), op))| {
        let config = MetricsConfig::parse(config).unwrap();
        (config, ["one", "two"][i], op, i + 1, 1)
    }));
    for (metrics, (_, done)) in metrics.iter().zip(all) {
        for _ in 0..*done {
            metrics.record(0, true, 10, 5, 5);
        }
    }
    metrics
}

#[test]
fn loads_of_a_step_show_their_own_limits_and_one_progress() {
    let count = |n: u64| json!({"load":{"op":{"limit":{"count":n}}}});
    let time = |n: u64| json!({"load":{"step":{"limit":{"time":n}}}});
    let none = || json!({});
    for (first, second, each, step) in [
        // Only together do counts show how far the step is.
        ((count(10), 10), (count(30), 2), [100, 7], 30),
        ((count(10), 10), (none(), 2), [100, 0], 0),
        ((none(), 1), (none(), 2), [0, 0], 0),
        ((time(1000), 1), (time(1000), 2), [50, 50], 50),
        ((time(500), 1), (time(1000), 2), [100, 50], 100),
    ] {
        let unbounded = [&first, &second].map(|(config, _)| *config == json!({}));
        let mut metrics = loads(&[first, second]);
        for metrics in &mut metrics {
            metrics.started -= Duration::from_secs(500);
        }
        let rows = Rows::of(&metrics).json();
        for i in 0..2 {
            let row = &rows[i];
            assert_eq!(row["completion_percent"], each[i], "{row}");
            assert_eq!(row["overall_completion_percent"], step, "{row}");
            assert_eq!(row["unbounded"], unbounded[i]);
            assert_eq!(row["overall_unbounded"], unbounded == [true; 2]);
            assert_eq!(row["step_id"], ["one", "two"][i]);
        }
    }
    // Without repeating them, a load can do no more than it has objects for.
    for (objects, own, once, next) in [
        (Some(50), 0, 50, Some(50)),
        (Some(50), 80, 50, Some(50)),
        (Some(50), 20, 20, Some(20)),
        (None, 20, 20, Some(20)),
        (None, 0, 0, None),
    ] {
        for (repeats, limit) in [(false, once), (true, own)] {
            let mut load = MetricsConfig::parse(&count(own)).unwrap();
            assert_eq!(load.bound(objects, repeats), next);
            assert_eq!(load.0.count_limit, limit);
        }
    }
    // Each participant has its own share of the operations and the objects.
    for (shares, limit) in [
        ([(4, 4), (4, 3), (2, 3)], 9),
        ([(0, 4), (0, 3), (0, 3)], 10),
        ([(4, 4), (4, 0), (2, 9)], 6),
    ] {
        let nodes = shares.map(|(own, objects)| {
            let mut node = MetricsConfig::parse(&count(own)).unwrap();
            node.bound(Some(objects), false);
            node
        });
        let mut fleet = MetricsConfig::parse(&count(10)).unwrap();
        fleet.bound_by(&nodes.each_ref());
        assert_eq!(fleet.0.count_limit, limit);
    }
    // One that never does anything does not hold up the others.
    for (idle, other, step) in [(count(40), count(40), 100), (none(), count(40), 100)] {
        let mut metrics = loads(&[(idle, 0), (other, 40)]);
        metrics[0].settings.left_out = true;
        let rows = Rows::of(&metrics).json();
        assert_eq!(rows[0]["completion_percent"], 0);
        assert_eq!(rows[1]["overall_completion_percent"], step);
        assert_eq!(rows[1]["overall_unbounded"], false);
    }
    // Without any that takes part, nothing is left to do.
    let mut metrics = loads(&[(none(), 0), (none(), 0)]);
    for load in &mut metrics {
        load.settings.left_out = true;
    }
    assert_eq!(Rows::of(&metrics).json()[0]["overall_unbounded"], false);
    // A single load of such a step is still one of several.
    assert!(Rows::of(&loads(&[(none(), 1)])).json().is_array());
}

#[test]
fn loads_of_a_step_share_its_files() {
    let metrics = |mut output: Value, quantile: f64| {
        output["quantiles"] = json!([quantile]);
        json!({"output":{"metrics":output}})
    };
    let write = |name: &str, first: Value, second: Value| {
        let dir = std::env::temp_dir().join(format!("spt-native-{name}-{}", std::process::id()));
        Rows::of(&loads(&[(first, 3), (second, 4)]))
            .write_artifacts(&dir)
            .unwrap();
        let texts = [
            "metrics.csv",
            "metrics.total.csv",
            "metrics.steady.total.csv",
            "result.xml",
        ]
        .map(|name| fs::read_to_string(dir.join(name)).unwrap());
        fs::remove_dir_all(dir).unwrap();
        texts
    };
    let ops = |text: &str| -> Vec<String> {
        let cells = text.lines().skip(1).map(|line| line.split("\",").nth(1));
        cells.map(|cells| cells.unwrap()[..8].to_owned()).collect()
    };
    // Both have a header with the quantiles of the first one.
    let all = write("loads", metrics(json!({}), 0.95), metrics(json!({}), 0.75));
    for text in &all[..3] {
        assert_eq!(ops(text), ["CREATE,1", "READ,2,1"]);
        assert!(!text.contains("Q_0.75["));
    }
    // The time of a row has a comma of its own.
    let cells = all[1].lines().map(|line| line.split(',').count());
    let cells: Vec<_> = cells.collect();
    assert_eq!(cells[1..], [cells[0] + 1; 2]);
    assert!(all[3].contains("id=\"one\"") && all[3].contains("id=\"two\""));
    // Every load decides for itself whether it has rows.
    let off = json!({"summary":{"persist":false},"average":{"persist":false}});
    let all = write("quiet", metrics(off, 0.95), metrics(json!({}), 0.95));
    for text in &all[..3] {
        assert_eq!(ops(text), ["READ,2,1"]);
    }
    assert!(!all[3].contains("id=\"one\""));
}
