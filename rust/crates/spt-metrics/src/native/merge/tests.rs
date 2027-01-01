use super::*;
use crate::native::MetricsConfig;

fn measurement(samples: usize, value: u64) -> Vec<u8> {
    let mut metrics = StepMetrics::new(&json!({}), "read", OpType::Read, 2, 1).unwrap();
    metrics.started -= Duration::from_secs(2);
    metrics.record(0, true, 1024, value, value);
    metrics.tick(1, 0);
    for _ in 0..samples {
        metrics.record_with_ttfb(0, true, 1024, value, value, value);
    }
    metrics.close_window("deadline", 1);
    metrics.record(0, true, 1024, 1, 1);
    metrics.finish();
    let mut bytes = Vec::new();
    metrics.export(&mut bytes).unwrap();
    bytes
}

fn participant(samples: usize, value: u64) -> Contribution {
    let bytes = measurement(samples, value);
    Contribution::Measured(Measurement::read(bytes.as_slice(), samples as u64 + 2, 0).unwrap())
}

fn aggregate(inputs: Vec<(&str, Contribution)>) -> Result<FleetMetrics> {
    let config = MetricsConfig::parse(&json!({})).unwrap();
    FleetRows::of_step(&config, "read", &[OpType::Read], 2).aggregate(
        SystemTime::now(),
        inputs
            .into_iter()
            .map(|(n, m)| (n.to_string(), m))
            .collect(),
    )
}

#[test]
fn merge_unequal_populations_and_exclude_drain_from_the_window() {
    let result = aggregate(vec![
        ("alpha", participant(500, 10)),
        ("beta", participant(1, 1000)),
    ])
    .unwrap();
    let row = result.json();
    assert_eq!(row["nodes_count"], 2);
    assert_eq!(row["contributors_present"], json!(["alpha", "beta"]));
    assert_eq!(row["partial"], false);
    assert_eq!(row["terminal"], true);
    assert_eq!(row["operations"]["success_count"], 505);
    assert_eq!(row["timing"]["duration"]["p99_us"], 10);
    assert_eq!(row["timing"]["duration"]["max_us"], 1000);
    let mean = row["timing"]["duration_mean_us"].as_f64().unwrap();
    assert!((mean - 7012. / 505.).abs() < 1e-8);
    let window = &row["steady"];
    assert_eq!(window["operations"]["success_count"], 501);
    assert_eq!(window["timing"]["ttfb"]["count"], 501);
    assert_eq!(window["status"], "short");
    assert_eq!(window["cause"], "deadline");
    let dir = std::env::temp_dir().join(format!("spt-fleet-summary-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    result.write_rows(&dir, "read").unwrap();
    for name in ["metrics.total.csv", "metrics.steady.total.csv"] {
        let text = std::fs::read_to_string(dir.join(name)).unwrap();
        assert!(text.lines().nth(1).unwrap().contains(",READ,2,2,"));
    }
    assert!(
        std::fs::read_to_string(dir.join("result.xml"))
            .unwrap()
            .contains("clients=\"2\"")
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn parts_of_objects_have_times_but_do_not_count_as_objects() {
    let mut metrics = StepMetrics::new(&json!({}), "create", OpType::Create, 2, 1).unwrap();
    metrics.started -= Duration::from_secs(2);
    metrics.record(0, true, 0, 50, 40);
    metrics.tick(1, 0);
    for _ in 0..3 {
        metrics.meters.record_part(0, 512, 20, 10, 0);
    }
    metrics.record(0, true, 0, 50, 40);
    metrics.close_window("deadline", 1);
    metrics.meters.record_part(0, 512, 20, 10, 0);
    metrics.record(0, false, 0, 0, 0);
    metrics.finish();
    let row = metrics.json();
    for (row, objects, parts) in [(&row, 2, 4), (&row["steady"], 1, 3)] {
        assert_eq!(row["operations"]["success_count"], objects);
        assert_eq!(row["bandwidth"]["bytes_total"], parts * 512);
        assert_eq!(row["timing"]["duration"]["count"], parts + objects);
    }
    let mut bytes = Vec::new();
    metrics.export(&mut bytes).unwrap();
    Measurement::read(&bytes[..], 2, 1).unwrap();
    // Without them there are too many times.
    let mut wire: Value = serde_json::from_slice(&bytes).unwrap();
    let counts = &mut wire["total"]["sample"]["counts"];
    assert_eq!(counts["parts"].take(), 4);
    counts["parts"] = json!(3);
    assert!(Measurement::read(serde_json::to_vec(&wire).unwrap().as_slice(), 2, 1).is_err());
}

#[test]
fn verified_idle_and_missing_have_different_coverage() {
    let result = aggregate(vec![
        ("first", participant(2, 10)),
        ("idle", Contribution::Idle),
    ])
    .unwrap();
    assert_eq!(result.json()["partial"], false);
    assert_eq!(result.json()["steady"]["status"], "not-reached");
    let partial = aggregate(vec![
        ("first", participant(2, 10)),
        ("lost", Contribution::Missing),
    ])
    .unwrap();
    assert!(partial.periodic_fallback().is_none());
    assert!(result.periodic_fallback().unwrap().contains(",READ,2,2,"));
    let row = partial.json();
    assert!(row.get("terminal").is_none());
    assert_eq!(row["partial"], true);
    assert_eq!(row["nodes_present"], json!(["first", "lost"]));
    assert_eq!(row["contributors_present"], json!(["first"]));
    let missing_entry = aggregate(vec![
        ("entry", Contribution::Missing),
        ("second", participant(1, 2345)),
    ])
    .unwrap();
    let row = missing_entry.json();
    assert_eq!(row["node_id"], "entry");
    assert_eq!(row["contributors_present"], json!(["second"]));
    assert_eq!(row["steady"]["status"], "incomplete");
    assert!(row["steady"].get("operations").is_none());
    assert!(aggregate(vec![("lost", Contribution::Missing)]).is_err());
    assert!(
        aggregate(vec![
            ("first", Contribution::Idle),
            ("first", Contribution::Missing)
        ])
        .is_err()
    );
    let idle = aggregate(vec![("first", Contribution::Idle)]).unwrap();
    assert_eq!(idle.json()["operations"]["success_count"], 0);
}

#[test]
fn hostile_or_mismatched_measurements_never_become_fleet_results() {
    let bytes = measurement(2, HIST_MAX_US + 1);
    assert!(Measurement::read(&bytes[..], 4, 1).is_err());
    assert!(Measurement::read(&bytes[..], 4, 0).is_ok());
    assert!(Measurement::read(std::io::repeat(b' '), 0, 0).is_err());
    let mut wire: Value = serde_json::from_slice(&bytes).unwrap();
    wire["step"] = json!("different");
    let wrong = Measurement::read(serde_json::to_vec(&wire).unwrap().as_slice(), 4, 0).unwrap();
    assert!(aggregate(vec![("first", Contribution::Measured(wrong))]).is_err());
    for buckets in [
        json!([[2, 1], [2, 3]]),
        json!([[1, u64::MAX], [2, 1]]),
        json!([[u64::MAX, 1]]),
        json!([]),
    ] {
        wire["total"]["timings"]["duration"]["hist"] = buckets;
        assert!(Measurement::read(serde_json::to_vec(&wire).unwrap().as_slice(), 4, 0).is_err());
    }
}

#[test]
fn rates_and_steady_indicators_follow_java_contributor_rules() {
    let mut a = participant(5, 10);
    let mut b = participant(2, 11);
    for (input, start, millis, trend, cv, status, cause, rate) in [
        (&mut a, 3, 1000, -11., Some(0.2), Status::Valid, "time", 20.),
        (&mut b, 7, 500, 10., None, Status::Short, "cancelled", 30.),
    ] {
        let Contribution::Measured(m) = input else {
            unreachable!()
        };
        m.0[0].total.mean.success = rate;
        let win = &mut m.0[0].steady;
        win.start = Some(Duration::from_millis(start));
        win.status = status;
        win.cause = cause.to_string();
        win.trend = Some(trend);
        win.cv = cv;
        win.stats.as_mut().unwrap().sample.time = Duration::from_millis(millis);
    }
    let result = aggregate(vec![("alpha", a), ("beta", b)]).unwrap();
    let (total, steady, _) = result.metrics.snapshot(Duration::ZERO);
    assert_eq!(total.mean.success, 50.);
    let steady = steady.unwrap();
    assert_eq!(steady.status, Status::Short);
    assert_eq!(steady.cause, "time, cancelled");
    assert_eq!(steady.start, Some(Duration::from_millis(7)));
    assert_eq!(
        steady.stats.as_ref().unwrap().sample.time,
        Duration::from_millis(500)
    );
    assert_eq!(steady.trend, Some(-11.));
    assert_eq!(steady.cv, None);
    assert_eq!(steady.turnovers, Some(2.));
}

#[test]
fn overflow_cannot_wrap_to_a_plausible_smaller_total() {
    let mut a = participant(5, 10);
    let Contribution::Measured(m) = &mut a else {
        unreachable!()
    };
    m.0[0].total.sample.counts.bytes = u64::MAX;
    assert_eq!(
        aggregate(vec![("alpha", a), ("beta", participant(2, 11))]).err(),
        Some(OVERFLOW)
    );
}

#[test]
fn recompute_rates_and_window_quality_before_combining_workers() {
    let mut wire: Value = serde_json::from_slice(&measurement(2, 11)).unwrap();
    wire["total"]["sample"]["time"] = json!(Duration::from_micros(2_500_999));
    wire["total"]["mean"]["success"] = json!(1e300);
    let window = &mut wire["steady"];
    window["status"] = json!(Status::Valid);
    window["turnovers"] = json!(1e300);
    window["stats"]["sample"]["time"] = json!(Duration::from_micros(500));
    window["start"] = json!(Duration::from_millis(1));
    window["stats"]["mean"]["success"] = json!(1e300);
    let bytes = serde_json::to_vec(&wire).unwrap();
    let worker = Measurement::read(bytes.as_slice(), 4, 0).unwrap();
    let fleet = aggregate(vec![("first", Contribution::Measured(worker))]).unwrap();
    let (total, steady, _) = fleet.metrics.snapshot(Duration::ZERO);
    assert_eq!(total.mean.success, 4. / 2.5);
    let steady = steady.unwrap();
    assert_eq!(steady.status, Status::Short);
    assert_eq!(steady.turnovers, Some(2.));
    assert_eq!(steady.stats.as_ref().unwrap().mean.success, 4000.);
}

#[test]
fn a_cut_may_split_a_corrupt_failure_but_the_total_must_reconcile() {
    let mut wire: Value = serde_json::from_slice(&measurement(2, 10)).unwrap();
    let read = |wire: &Value| Measurement::read(serde_json::to_vec(wire).unwrap().as_slice(), 4, 1);
    wire["total"]["sample"]["counts"]["failed"] = json!(1);
    wire["total"]["sample"]["counts"]["corrupt"] = json!(1);
    wire["steady"]["stats"]["sample"]["counts"]["corrupt"] = json!(1);
    assert!(read(&wire).is_ok());
    wire["steady"]["stats"]["sample"]["counts"]["corrupt"] = json!(2);
    assert!(read(&wire).is_err());
    wire["total"]["sample"]["counts"]["corrupt"] = json!(2);
    assert!(read(&wire).is_err());
}

#[test]
fn progress_merges_histograms_without_claiming_terminal_coverage() {
    let engine = |name| StepMetrics::new(&json!({}), name, OpType::Read, 1, 1).unwrap();
    let first = engine("read");
    let mut second = engine("read");
    second.started -= Duration::from_secs(1);
    let monitor = engine("read");
    for _ in 0..500 {
        first.record(0, true, 100, 10, 10);
    }
    second.record(0, true, 1, 1000, 1000);
    second.tick(1, 0);
    assert!(
        second.json()["operations"]["success_rate_last"]
            .as_f64()
            .unwrap()
            > 0.
    );
    second.finish();
    let nodes = ["entry".to_owned(), "second".to_owned()];
    let cuts = [
        first.progress().map(Arc::from),
        second.progress().map(Arc::from),
    ];
    let row = monitor.live_fleet(&nodes, &cuts).unwrap();
    assert_eq!(row["operations"]["success_count"], 501);
    assert_eq!(row["operations"]["success_rate_last"], 0.);
    assert_eq!(row["bandwidth"]["bytes_rate_last"], 0.);
    let retained = monitor.live_node(cuts[1].as_deref().unwrap()).unwrap();
    assert_eq!(retained["operations"]["success_rate_last"], 0.);
    assert_eq!(retained["operations"]["success_count"], 1);
    let mut invalid: Value = serde_json::from_slice(cuts[1].as_deref().unwrap()).unwrap();
    invalid["total"]["timings"]["ttfb"]["sum"] = json!(500);
    assert!(
        monitor
            .live_node(&serde_json::to_vec(&invalid).unwrap())
            .is_none()
    );
    assert_eq!(row["timing"]["duration"]["p99_us"], 10);
    assert_eq!(row["bandwidth"]["bytes_total"], 50001);
    assert_eq!(row["partial"], false);
    assert_eq!(row["test_state"], 1);
    assert!(row.get("terminal").is_none());
    assert!(row.get("steady").is_none());
    for bad in [
        None,
        Some(Arc::from([0u8])),
        engine("old").progress().map(Arc::from),
    ] {
        let partial = monitor.live_fleet(&nodes, &[bad, cuts[1].clone()]).unwrap();
        assert_eq!(partial["partial"], true);
        assert_eq!(partial["contributors_present"], json!(["second"]));
        assert_eq!(partial["operations"]["success_count"], 1);
    }
    assert!(monitor.live_fleet(&nodes, &[None, None]).is_none());
}

#[test]
fn periodic_rows_use_dispatch_time_and_only_complete_new_cuts() {
    let monitor = |period, persist| {
        StepMetrics::new(
            &json!({"output":{"metrics":{"average":{"period":period,"persist":persist}}}}),
            "read",
            OpType::Read,
            2,
            1,
        )
        .unwrap()
    };
    let mut live = monitor(2, true);
    let worker = monitor(0, false);
    worker.record(0, true, 100, 10, 10);
    let mut wire: Value = serde_json::from_slice(&worker.progress().unwrap()).unwrap();
    let nodes = ["entry".into(), "second".into()];
    let mut observe = |monitor: &mut StepMetrics, seconds, complete: bool| {
        wire["total"]["sample"]["time"] = json!({"secs":seconds,"nanos":0});
        let cut: Arc<[u8]> = serde_json::to_vec(&wire).unwrap().into();
        let cuts = [Some(cut.clone()), complete.then_some(cut)];
        monitor
            .observe_fleet(&nodes, &cuts, SystemTime::UNIX_EPOCH)
            .unwrap()
            .1
    };
    assert!(observe(&mut live, 1, false).is_none());
    let first = observe(&mut live, 1, true).unwrap();
    assert!(first.starts_with("\"1970-01-01T00:00:01,000\",READ,2,2,"));
    assert!(observe(&mut live, 1, true).is_none());
    assert!(observe(&mut live, 2, true).is_none());
    assert!(observe(&mut live, 3, false).is_none());
    assert!(observe(&mut live, 3, true).is_some());
    assert!(observe(&mut live, 2, true).is_none());
    assert!(observe(&mut monitor(0, true), 3, true).is_none());
    assert!(observe(&mut monitor(1, false), 3, true).is_none());
}

const MIX: [OpType; 2] = [OpType::Create, OpType::Read];

/// What one worker measured in a mixed step, for each of its operations.
fn mixed(ops: &[OpType], done: &[(u64, u64)]) -> StepMetrics {
    let mut metrics = MetricsConfig::parse(&json!({}))
        .unwrap()
        .start_mixed("mix", ops, 2, 1);
    metrics.started -= Duration::from_secs(1);
    for other in &mut metrics.rest {
        other.started = metrics.started;
    }
    for (i, (metrics, &(good, bad))) in metrics.operations().zip(done).enumerate() {
        let slow = 10 * (i as u64 + 1);
        for n in 0..good + bad {
            metrics.record(0, n < good, 100 * slow * u64::from(n < good), slow, slow);
        }
    }
    metrics
}

fn exported(metrics: &StepMetrics) -> Vec<u8> {
    let mut bytes = Vec::new();
    metrics.export(&mut bytes).unwrap();
    bytes
}

#[test]
fn each_operation_of_a_mixed_step_is_combined_on_its_own() {
    let done = |ops: &[OpType], done: &[(u64, u64)]| {
        let metrics = mixed(ops, done);
        for metrics in metrics.operations() {
            metrics.close_window("exhausted", 0);
        }
        metrics.finish();
        metrics
    };
    let combine = |inputs: Vec<(&str, Contribution)>| {
        let config = json!({"load":{"op":{"limit":{"count":40}}}});
        let config = MetricsConfig::parse(&config).unwrap();
        FleetRows::of_step(&config, "mix", &MIX, 2).aggregate(
            SystemTime::now(),
            inputs.into_iter().map(|(n, m)| (n.into(), m)).collect(),
        )
    };
    let measured = |metrics: &StepMetrics, good, bad| {
        let bytes = exported(metrics);
        assert!(Measurement::read(&bytes[..], good + 1, bad).is_err());
        Contribution::Measured(Measurement::read(&bytes[..], good, bad).unwrap())
    };
    let first = done(&MIX, &[(3, 1), (10, 0)]);
    let second = || measured(&done(&MIX, &[(5, 0), (0, 2)]), 5, 2);
    let fleet = combine(vec![("a", measured(&first, 13, 1)), ("b", second())]).unwrap();
    let numbers = |rows: &Value| -> Vec<_> {
        let rows = rows.as_array().unwrap();
        rows.iter()
            .map(|row| {
                let count = &row["operations"];
                (
                    row["op_type"].as_str().unwrap().to_owned(),
                    count["success_count"].as_u64().unwrap(),
                    count["failed_count"].as_u64().unwrap(),
                    row["bandwidth"]["bytes_total"].as_u64().unwrap(),
                    row["timing"]["duration"]["max_us"].as_u64(),
                )
            })
            .collect()
    };
    let rows = fleet.json();
    let expected = [
        ("CREATE".to_owned(), 8, 1, 8000, Some(10)),
        ("READ".to_owned(), 10, 2, 20000, Some(20)),
    ];
    assert_eq!(numbers(&rows), expected);
    for row in rows.as_array().unwrap() {
        assert_eq!(row["nodes_present"], json!(["a", "b"]));
        assert_eq!(
            (&row["scope"], &row["terminal"]),
            (&json!("fleet"), &json!(true))
        );
        // The limit is that of the step, which has done 21 of 40.
        assert_eq!(row["overall_completion_percent"], json!(53), "{row}");
    }
    // A worker that is lost is missing from every row, an idle one from none.
    let partial = combine(vec![
        ("a", measured(&first, 13, 1)),
        ("b", Contribution::Missing),
    ]);
    let partial = partial.unwrap();
    for row in partial.json().as_array().unwrap() {
        assert_eq!((&row["partial"], row.get("terminal")), (&json!(true), None));
    }
    assert!(partial.write_rows("none".as_ref(), "mix").is_err());
    let idle = combine(vec![("a", Contribution::Idle), ("b", second())]).unwrap();
    assert_eq!(numbers(&idle.json())[0].1, 5);
    assert_eq!(idle.json()[1]["partial"], false);
    // Its own operations have to be those of the step, in the same order.
    for (ops, count) in [(vec![MIX[1], MIX[0]], 2), (vec![MIX[0]], 1)] {
        let other = measured(&done(&ops, &vec![(1, 0); count]), count as u64, 0);
        assert!(combine(vec![("a", other)]).is_err(), "{ops:?}");
    }
    let dir = std::env::temp_dir().join(format!("spt-mixed-summary-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    fleet.write_rows(&dir, "mix").unwrap();
    let read = |name: &str| std::fs::read_to_string(dir.join(name)).unwrap();
    for name in ["metrics.total.csv", "metrics.steady.total.csv"] {
        let text = read(name);
        let ops: Vec<_> = text
            .lines()
            .skip(1)
            .map(|row| {
                row.split(',')
                    .find(|field| ["CREATE", "READ"].contains(field))
            })
            .collect();
        assert_eq!(ops, [Some("CREATE"), Some("READ")], "{name}");
    }
    assert_eq!(read("result.xml").matches("clients=\"2\"").count(), 2);
    std::fs::remove_dir_all(dir).unwrap();
    // A node on its own is a fleet of one.
    assert_eq!(numbers(&first.fleet_json()), numbers(&first.json()));
    assert_eq!(first.fleet_json()[1]["nodes_count"], 1);
}

#[test]
fn loads_keep_their_own_ids_limits_and_progress() {
    let config = |count: u64| {
        let config = json!({"load":{"op":{"limit":{"count":count}}}});
        MetricsConfig::parse(&config).unwrap()
    };
    let row = |step: &str, op, count, concurrency| FleetRow {
        config: config(count),
        step: step.into(),
        op,
        concurrency,
    };
    // Two loads may do the same.
    let plan = FleetRows::of_loads(vec![
        row("a", OpType::Read, 30, 3),
        row("b", OpType::Read, 10, 5),
    ]);
    let worker = |done: [u64; 2]| {
        let loads = [("a", 15, 3), ("b", 5, 5)];
        let loads = loads.map(|(id, count, n)| (config(count), id, OpType::Read, n, 1));
        let all = MetricsConfig::start_loads(loads);
        for (metrics, done) in all.iter().zip(done) {
            (0..done).for_each(|_| metrics.record(0, true, 1, 1, 1));
        }
        let live = Rows::of(&all).progress().unwrap();
        for metrics in &all {
            metrics.close_window("exhausted", 0);
        }
        Rows::of(&all).finish();
        let mut bytes = Vec::new();
        Rows::of(&all).export(&mut bytes).unwrap();
        (
            live,
            Measurement::read(&bytes[..], done[0] + done[1], 0).unwrap(),
        )
    };
    let ((live_a, a), (live_b, b)) = (worker([12, 2]), worker([9, 5]));
    let check = |rows: &Value| {
        let of = |key: &str| [0, 1].map(|i| rows[i].pointer(key).unwrap().clone());
        assert_eq!(of("/step_id"), ["a", "b"]);
        assert_eq!(of("/operations/success_count"), [21, 7]);
        // 28 of 40 operations, of which the first load has 30.
        assert_eq!(of("/overall_completion_percent"), [70., 70.]);
        assert_eq!(of("/completion_percent"), [70., 70.]);
    };
    let nodes = ["x".to_owned(), "y".to_owned()];
    let cuts = [live_a, live_b].map(|cut| Some(Arc::from(cut)));
    let mut entry = plan.start();
    let (rows, series) = entry
        .observe_fleet(&nodes, &cuts, SystemTime::now())
        .unwrap();
    check(&rows);
    let inputs = nodes
        .iter()
        .cloned()
        .zip([a, b].map(Contribution::Measured));
    let fleet = plan.aggregate(SystemTime::now(), inputs.collect()).unwrap();
    check(&fleet.json());
    let dir = std::env::temp_dir().join(format!("spt-fleet-loads-{}", std::process::id()));
    let series = format!("{0}\n{0}\n", series.unwrap());
    let total = |id: &str| {
        let dir = dir.join(id);
        fleet.write_rows(&dir, id).unwrap();
        fleet.write_series(&dir, id, series.as_bytes()).unwrap();
        let over_time = std::fs::read_to_string(dir.join("metrics.csv")).unwrap();
        let (own, other) = if id == "a" { (3, 5) } else { (5, 3) };
        let count = |n| over_time.matches(&format!(",READ,{n},2,")).count();
        assert_eq!((count(own), count(other)), (2, 0), "{over_time}");
        let text = std::fs::read_to_string(dir.join("metrics.total.csv")).unwrap();
        let cells: Vec<_> = text.lines().nth(1).unwrap().split(',').collect();
        assert_eq!(text.lines().count(), 2, "{text}");
        // The time itself has a comma.
        cells[2..8].join(" ")
    };
    let rows = ["a", "b"].map(total);
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(
        rows[0].starts_with("READ 3 2 ") && rows[0].ends_with(" 21"),
        "{rows:?}"
    );
    assert!(
        rows[1].starts_with("READ 5 2 ") && rows[1].ends_with(" 7"),
        "{rows:?}"
    );
}

#[test]
fn a_mixed_step_has_lasted_as_long_for_every_operation() {
    let metrics = MetricsConfig::parse(&json!({})).unwrap();
    // The cut of an operation reads every shard, which takes a while.
    let metrics = metrics.start_mixed("mix", &MIX, 2, 64);
    let times = || {
        let rows = metrics.together();
        let cuts = rows.snapshots().map(|(_, (stats, _, _))| stats.sample.time);
        cuts.collect::<HashSet<_>>().len()
    };
    assert_eq!(times(), 1);
    metrics.finish();
    assert_eq!(times(), 1);
}

#[test]
fn live_rows_of_a_mixed_step_belong_to_one_moment() {
    let config = json!({"output":{"metrics":{"average":{"period":2,"persist":true}}}});
    let config = MetricsConfig::parse(&config).unwrap();
    let mut entry = config.start_mixed("mix", &MIX, 2, 1);
    let cut = |done| -> Option<Arc<[u8]>> { Some(mixed(&MIX, done).progress().unwrap().into()) };
    let nodes = ["a".to_owned(), "b".to_owned()];
    let cuts = [cut(&[(3, 0), (1, 0)]), cut(&[(4, 0), (2, 1)])];
    let (rows, line) = entry
        .observe_fleet(&nodes, &cuts, SystemTime::UNIX_EPOCH)
        .unwrap();
    let count = |rows: &Value, i: usize| rows[i]["operations"]["success_count"].as_u64();
    assert_eq!((count(&rows, 0), count(&rows, 1)), (Some(7), Some(3)));
    assert_eq!(rows[1]["test_state"], 1);
    let line = line.unwrap();
    let lines: Vec<_> = line.lines().collect();
    assert!(lines[0].contains(",CREATE,2,2,") && lines[1].contains(",READ,2,2,"));
    let time = |line: &str| line.split("\",").next().unwrap().to_owned();
    assert_eq!((lines.len(), time(lines[0])), (2, time(lines[1])));
    // The entry's own rows come from its cut alone.
    let own = entry.live_node(cuts[0].as_deref().unwrap()).unwrap();
    assert_eq!((count(&own, 0), count(&own, 1)), (Some(3), Some(1)));
    // A cut of another step says nothing.
    let other = mixed(&MIX[..1], &[(9, 0)]).progress().unwrap();
    assert!(entry.live_node(&other).is_none());
}
