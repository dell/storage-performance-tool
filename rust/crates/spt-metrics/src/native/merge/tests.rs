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
    MetricsConfig::parse(&json!({})).unwrap().aggregate(
        "read",
        OpType::Read,
        2,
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
    result.write_artifacts(&dir).unwrap();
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
        m.0.total.mean.success = rate;
        let win = &mut m.0.steady;
        win.start = Some(Duration::from_millis(start));
        win.status = status;
        win.cause = cause.to_string();
        win.trend = Some(trend);
        win.cv = cv;
        win.stats.as_mut().unwrap().sample.time = Duration::from_millis(millis);
    }
    let result = aggregate(vec![("alpha", a), ("beta", b)]).unwrap();
    let (total, steady, _) = result.metrics.snapshot();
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
    m.0.total.sample.counts.bytes = u64::MAX;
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
    let (total, steady, _) = fleet.metrics.snapshot();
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
