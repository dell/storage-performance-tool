use serde_json::{Value, json};
use spt_nic::pool::{Capacity, Reason, Request, Summary};
use std::{fs::File, path::Path};

const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../test-fixtures/pool-demand"
);
const MIB: u64 = 1 << 20;
fn fixture(name: &str) -> Value {
    serde_json::from_reader(File::open(Path::new(FIXTURES).join(name)).unwrap()).unwrap()
}

#[test]
fn java_workloads_match_each_operation_driver_and_nic() {
    let names = ["nic-a", "nic-b", "nic-c", "nic-d"].map(str::to_owned);
    let request: Request = serde_json::from_value(fixture("multipart-seed-request.json")).unwrap();
    let mut expected = fixture("multipart-seed-response.json");
    let report = request.estimate(&names, 4096).unwrap();
    for step in expected["steps"].as_array_mut().unwrap() {
        // ADR 0012 replaces the three direct-memory limits on native engines.
        for key in ["limitBytes", "limitForPoolsBytes", "limitForProcessBytes"] {
            step.as_object_mut().unwrap().remove(key).unwrap();
        }
    }
    assert_eq!(json!(report.steps), expected["steps"]);
    assert_eq!(report.peak_bytes, 6 << 30);
    assert_eq!(report.required_budget_bytes, 6 << 30);
}

#[test]
fn every_shared_item_file_including_quoted_keys() {
    let expected = fixture("expected-summaries.json");
    let root = Path::new(FIXTURES).join("item-files");
    let files = expected["files"].as_object().unwrap();
    assert_eq!(root.read_dir().unwrap().count(), files.len());
    for (name, want) in files {
        let got = Summary::scan(File::open(root.join(name)).unwrap(), name.clone(), || false);
        let row = json!(got);
        for (key, v) in want.as_object().unwrap() {
            assert_eq!(&row[key], v, "{name} {key}");
        }
        if !got.complete {
            assert!(got.bounds.is_empty());
        }
    }
    let mut calls = 0;
    let got = Summary::scan(
        File::open(root.join("one-class.csv")).unwrap(),
        "items".into(),
        || {
            calls += 1;
            calls == 5
        },
    );
    assert_eq!(got.items, 3);
    assert_eq!(got.reason, Some(Reason::BudgetExpired));
    assert!(!got.complete && got.bounds.is_empty());
}

fn demand(input: Value) -> Request {
    serde_json::from_value(json!({"steps":input})).unwrap()
}
fn driver(n: u32) -> Value {
    json!({"concurrency":n,"operations":[{"kind":"read","sizes":{"range":[1,1024]}}]})
}

#[test]
fn page_rounded_shortfalls_for_uneven_and_concurrent_drivers() {
    let names = ["a", "b"].map(str::to_owned);
    let request = demand(json!([
        {"id":"uneven","drivers":[driver(3)]},
        {"id":"parallel","drivers":[driver(2),driver(2)]}
    ]));
    let report = request.estimate(&names, 2 * MIB).unwrap();
    assert_eq!(report.peak_bytes, 8 * MIB);
    let cap = Capacity {
        mem_total_bytes: 32 * MIB,
        cgroup_limit_bytes: None,
    };
    let issues = report.shortfalls(cap.budget(Some(6 * MIB)).unwrap());
    assert_eq!(issues.len(), 3);
    assert_eq!(issues[0].nic, Some("a"));
    assert_eq!(issues[0].need_bytes, 4 * MIB);
    assert_eq!(issues[0].budget_bytes, 3 * MIB);
    assert_eq!(issues[1].step, "uneven");
    assert_eq!(issues[2].step, "parallel");
    assert_eq!(issues[1].driver, None);
    assert_eq!(issues[1].need_bytes, 8 * MIB);
    assert!(
        report
            .shortfalls(cap.budget(Some(8 * MIB)).unwrap())
            .is_empty()
    );
    let report = demand(json!([{"id":"one","drivers":[driver(3)]}]))
        .estimate(&names, 4096)
        .unwrap();
    assert_eq!(report.peak_bytes, 3 * MIB);
    assert_eq!(report.required_budget_bytes, 4 * MIB);
    assert_eq!(report.steps[0].pools_need_bytes, 4 * MIB);
    let report = demand(json!([{"id":"two","drivers":[driver(3),driver(3)]}]))
        .estimate(&names, 4096)
        .unwrap();
    assert_eq!(report.peak_bytes, 6 * MIB);
    assert_eq!(report.required_budget_bytes, 8 * MIB);
    assert_eq!(report.steps[0].prewarm_resident_bytes, 6 * MIB);
    let issues = report.shortfalls(cap.budget(Some(6 * MIB)).unwrap());
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].nic, None);
    assert_eq!(issues[0].need_bytes, 8 * MIB);
    assert!(
        report
            .shortfalls(cap.budget(Some(8 * MIB)).unwrap())
            .is_empty()
    );
}

#[test]
fn multipart_limits_shared_permits_and_unknowns() {
    let names = ["a", "b"].map(str::to_owned);
    let workload = json!({"concurrency":32,"multipartObjects":2,"multipartParts":3,
         "operations":[{"kind":"create","partBytes":MIB,"sizes":{"range":[8*MIB,9*MIB]}}]});
    let mut all = workload.clone();
    all["multipartParts"] = json!(0);
    let req = demand(
        json!([{"id":"step","drivers":[workload,all,driver(1),driver(0),
            {"concurrency":8,"operations":[{"kind":"read","sizes":{"range":[1,2*MIB]}}]},
            {"concurrency":8,"operations":[{"kind":"read","ranged":true}]}
        ]}]),
    );
    let report = req.estimate(&names, 4096).unwrap();
    let d = &report.steps[0].drivers;
    assert_eq!(d[0].nics[0].count, 6);
    assert_eq!(d[1].nics[1].count, 16);
    assert_eq!(d[2].nics[1].minimum, 1);
    assert_eq!(d[2].prewarm_skip, Some("the shared mode"));
    assert_eq!(d[3].nics[0].cap, 256);
    assert!(report.steps[0].partial);
    assert!(!d[4].prewarm);
    assert_eq!(d[5].nics[0].need_bytes, 0);
    assert_eq!(report.steps[0].prewarm_resident_bytes, 44 * MIB);
}

#[test]
fn reject_inconsistent_summary_and_arithmetic_overflow() {
    let bad = json!({"concurrency":3,"operations":[{"kind":"read","sizes":{"listed":{
        "complete":true,"items":2,"bounds":[[1,8]]
    }}}]});
    let names = ["a".to_owned()];
    assert!(
        demand(json!([{"id":"bad","drivers":[bad]}]))
            .estimate(&names, 4096)
            .is_err()
    );
    for op in [
        json!({"kind":"read","ranged":true,"sizes":{"range":[10,5]}}),
        json!({"kind":"other","sizes":{"range":[10,5]}}),
        json!({"kind":"read","sizes":{"listed":{"complete":false,"bounds":[],"items":0}}}),
        json!({"kind":"read","sizes":{"listed":{"complete":false,"reason":"READ_FAILED","bounds":[[10,5]],"items":1}}}),
    ] {
        let req = demand(json!([{"id":"invalid","drivers":[{"concurrency":1,"operations":[op]}]}]));
        assert!(req.estimate(&names, 4096).is_err());
    }
    let ignored = json!({"kind":"other","sizes":{"listed":{"complete":false,"reason":"READ_FAILED","source":"items.csv","bounds":[],"items":0}}});
    let req =
        demand(json!([{"id":"skipped","drivers":[{"concurrency":1,"operations":[ignored]}]}]));
    let mut report = req.estimate(&names, 4096).unwrap();
    assert!(report.steps[0].drivers[0].operations[0].source.is_empty());
    report.steps[0].drivers[0].nics.clear();
    let host = Capacity {
        mem_total_bytes: 1 << 30,
        cgroup_limit_bytes: None,
    };
    assert!(report.shortfalls(host.budget(None).unwrap()).is_empty());
    let req = demand(json!([{"id":"overflow","drivers":[driver(2)]}]));
    assert!(req.estimate(&names, 1 << 63).is_err());
    assert!(req.estimate(&[], 4096).is_err());
}

#[test]
fn canonical_records_accept_quoted_newlines_and_reject_damaged_rows() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use std::io::Write;
    for file in ["cases.json", "writer-cases.json"] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../testdata/integrity/canonical-v1")
            .join(file);
        let rows: Vec<Value> = serde_json::from_reader(File::open(path).unwrap()).unwrap();
        for case in rows {
            let name = case["name"].as_str().unwrap();
            let data = STANDARD.decode(case["base64"].as_str().unwrap()).unwrap();
            let mut input = tempfile::tempfile().unwrap();
            input.write_all(&data).unwrap();
            let got = Summary::scan(input, name.into(), || false);
            let expected = case["fields"].is_array()
                || case["accept"] == true
                || matches!(name, "duplicate_identity" | "out_of_order");
            assert_eq!(got.complete, expected, "{name}");
        }
    }
}
