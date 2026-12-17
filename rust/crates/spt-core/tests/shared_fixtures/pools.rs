use super::{integrity, read, root};
use serde_json::json;
use spt_core::OpType;
use spt_data::Items;
use std::{collections::BTreeMap, fs, path::Path};

fn sizes(path: &Path) -> Option<Vec<u64>> {
    let csv = fs::read_to_string(path).unwrap();
    if csv.starts_with("bucket,key,size,version_id") {
        // Pool fixtures may be checked out with Windows line endings.
        return integrity::records(csv.replace("\r\n", "\n").as_bytes())?
            .iter()
            .map(|r| r[2].parse().ok())
            .collect();
    }
    let config = json!({"item":{"input":{"file":path}}});
    let items = Items::from_config(&config, OpType::Read.as_str()).ok()?;
    let mut key = String::new();
    (0..items.len()?)
        .map(|i| items.path(i, &mut key).ok().map(|n| n as u64))
        .collect()
}

#[test]
fn item_size_bounds_include_every_row_or_reject_the_file() {
    let dir = root().join("test-fixtures/pool-demand/item-files");
    let summaries = read("pool-demand/expected-summaries.json");
    let files = summaries["files"].as_object().unwrap();
    assert!(files.len() >= 11);
    assert_eq!(fs::read_dir(&dir).unwrap().count(), files.len());
    for (name, want) in files {
        let sizes = sizes(&dir.join(name));
        assert_eq!(
            sizes.is_some(),
            want["complete"].as_bool().unwrap(),
            "{name}"
        );
        let Some(sizes) = sizes else {
            if let Some(reason) = want.get("reason") {
                assert_eq!(reason, "MALFORMED_ITEM");
            }
            continue;
        };
        assert_eq!(want["items"], sizes.len(), "{name}");
        let mut bounds = BTreeMap::new();
        for n in sizes {
            let range = bounds.entry(n.next_power_of_two()).or_insert([n, n]);
            range[0] = range[0].min(n);
            range[1] = range[1].max(n);
        }
        assert_eq!(
            want["bounds"],
            json!(bounds.into_values().collect::<Vec<_>>()),
            "{name}"
        );
    }
}

#[test]
fn multipart_pool_response_matches_request_and_per_nic_totals() {
    let request = read("pool-demand/multipart-seed-request.json");
    let response = read("pool-demand/multipart-seed-response.json");
    let headroom = response["headroomBytes"].as_u64().unwrap();
    assert_eq!(headroom, 8u64 << 30);
    let seed_size = 8u64 << 30;
    let cases = [
        ("seed", 64u64 << 20, true),
        ("read", 0, false),
        ("delete", 0, false),
        ("mixed-partial", 4 << 20, false),
    ];
    assert_eq!(request["steps"].as_array().unwrap().len(), cases.len());
    assert_eq!(response["steps"].as_array().unwrap().len(), cases.len());
    for (i, (id, class, prewarm)) in cases.into_iter().enumerate() {
        let step = &response["steps"][i];
        let input = &request["steps"][i];
        assert_eq!(step["id"], id);
        assert_eq!(input["id"], id);
        let driver = &step["drivers"][0];
        let source = &input["drivers"][0];
        let concurrency = source["concurrency"].as_u64().unwrap();
        assert_eq!(concurrency, 96);
        let ops = source["operations"].as_array().unwrap();
        let results = driver["operations"].as_array().unwrap();
        assert_eq!(ops.len(), results.len());
        for (op, result) in ops.iter().zip(results) {
            let verb = match op["kind"].as_str().unwrap() {
                "create" => "PUT",
                "read" => "GET",
                "other" => "other",
                kind => panic!("unexpected operation {kind}"),
            };
            assert_eq!(result["op"], verb);
        }
        if id == "seed" {
            let op = &source["operations"][0];
            assert_eq!(op["partBytes"], class);
            assert_eq!(op["sizes"]["range"], json!([seed_size, seed_size]));
            assert_eq!(driver["operations"][0]["size_class_bytes"], class);
        }
        if id == "read" {
            let listed = &ops[0]["sizes"]["listed"];
            assert_eq!(listed["bounds"], json!([[seed_size, seed_size]]));
            assert_eq!(listed["source"], "seed");
            assert_eq!(results[0]["demand"], "zero");
        }
        if id == "mixed-partial" {
            assert_eq!(
                source["operations"][0]["sizes"]["listed"]["complete"],
                false
            );
            assert_eq!(driver["operations"][0]["demand"], "unknown");
            assert_eq!(driver["operations"][1]["size_class_bytes"], class);
            assert_eq!(step["unknown"].as_array().unwrap().len(), 1);
        }
        assert_eq!(step["known"], class != 0);
        assert_eq!(step["partial"], id == "mixed-partial");
        assert_eq!(driver["prewarm"], prewarm);
        assert_eq!(driver["demand"], if class == 0 { "zero" } else { "known" });
        let nics = driver["nics"].as_array().unwrap();
        assert_eq!(nics.len(), 4);
        let per_nic = concurrency / nics.len() as u64;
        for (nic, name) in nics.iter().zip(["nic-a", "nic-b", "nic-c", "nic-d"]) {
            assert_eq!(nic["nic"], name);
            assert_eq!(nic["minimum"], per_nic);
            assert_eq!(nic["count"], if class == 0 { 0 } else { per_nic });
            assert_eq!(nic["sizeClassBytes"], class);
            assert_eq!(nic["needBytes"], per_nic * class);
        }
        let need = concurrency * class;
        let limit = if need > 0 { need + headroom } else { 0 };
        assert_eq!(step["poolsNeedBytes"], need);
        assert_eq!(step["limitForPoolsBytes"], 2 * need);
        assert_eq!(step["limitForProcessBytes"], limit);
        assert_eq!(step["limitBytes"], limit);
        assert_eq!(step["prewarmResidentBytes"], if prewarm { need } else { 0 });
    }
}
