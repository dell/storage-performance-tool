//! Run directly against the Go and Java fixtures in a full checkout.
//! Build records and item lists exercise native readers. NIC plans, pool sizing
//! and integrity use test-only contract checks until those drivers ship.
mod integrity;
mod pools;

use serde_json::{Value, json};
use spt_build_info::{EngineBuildInfo, RecordStatus};
use std::{fs, path::PathBuf};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

fn read(path: &str) -> Value {
    let bytes = fs::read(root().join("test-fixtures").join(path)).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
fn shared_versions_in_legacy_and_native_wire_records() {
    let cases =
        fs::read_to_string(root().join("test-fixtures/engine-build-info/semantic-versions.txt"))
            .unwrap();
    let mut count = 0;
    for line in cases
        .lines()
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
    {
        let [class, case, version]: [&str; 3] =
            line.split('|').collect::<Vec<_>>().try_into().unwrap();
        let status = match class {
            "valid" => RecordStatus::Complete,
            "invalid" => RecordStatus::Invalid,
            _ => panic!("invalid classification in {case}"),
        };
        let mut wire = json!({"schema_version":1, "product":"spt-engine", "version":version,
            "revision":"a".repeat(40), "build_time":"2026-12-17T00:00:00Z",
            "development": false, "source_dirty":false});
        for schema in [1, 2] {
            if schema == 2 {
                wire["schema_version"] = json!(2);
                wire["target"] = json!("x86_64-unknown-linux-gnu");
                wire["features"] = json!([]);
            }
            let record: EngineBuildInfo = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(record.status(), status, "schema {schema}, {case}");
        }
        count += 1;
    }
    assert!(count >= 27);
}

fn check_required(schema: &Value, record: &Value) {
    for field in schema["required"].as_array().unwrap() {
        let name = field.as_str().unwrap();
        assert!(record.get(name).is_some(), "missing {name}");
    }
}

#[test]
fn nic_inventory_and_selected_rdma_paths() {
    let schema = read("nic-plan/nic-plan-v1.schema.json");
    let inventory = read("nic-plan/sc26-inventory.json");
    let planned = read("nic-plan/sc26-auto-rdma.json");
    let defs = &schema["$defs"];
    assert_eq!(schema["properties"]["format"]["const"], "spt.nic-plan");
    assert_eq!(schema["properties"]["version"]["const"], 1);
    for doc in [&inventory, &planned] {
        check_required(&schema, doc);
        assert_eq!(doc["format"], "spt.nic-plan");
        assert_eq!(doc["version"], 1);
        assert_eq!(doc["engine"]["version"], "5.17.0");
        assert_eq!(doc["host"], "client-a");
        let inv = &doc["inventory"];
        check_required(&defs["inventory"], inv);
        for (list, kind, count) in [("nics", "nic", 11), ("rdmaDevices", "rdmaDevice", 8)] {
            let rows = inv[list].as_array().unwrap();
            assert_eq!(rows.len(), count);
            for row in rows {
                check_required(&defs[kind], row);
            }
        }
    }
    assert!(inventory.get("plan").is_none());
    for device in inventory["inventory"]["rdmaDevices"].as_array().unwrap() {
        assert!(device["activeMtu"].is_null() && device["dcSupported"].is_null());
    }

    let plan = &planned["plan"];
    check_required(&defs["plan"], plan);
    assert_eq!(plan["mode"], "auto");
    assert_eq!(plan["ok"], true);
    assert_eq!(plan["rdma"], true);
    assert_eq!(plan["failures"], json!([]));
    let nics = json!(["ens2np0", "ens10np0", "ens33np0", "ens101np0"]);
    assert_eq!(plan["nicSet"], nics);
    assert_eq!(plan["groups"].as_array().unwrap().len(), 1);
    let group = &plan["groups"][0];
    assert_eq!(group["nics"], nics);
    assert_eq!(group["paths"].as_array().unwrap().len(), 4);
    assert_eq!(plan["endpoints"].as_array().unwrap().len(), 4);
    for (i, path) in group["paths"].as_array().unwrap().iter().enumerate() {
        let endpoint = &plan["endpoints"][i];
        assert_eq!(endpoint["kept"], nics);
        assert_eq!(path["endpoint"], endpoint["endpoint"]);
        assert_eq!(path["endpoint"], group["endpoints"][i]);
        assert_eq!(path["nic"], nics[i]);
        let selected = plan["nics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["name"] == path["nic"])
            .unwrap();
        assert_eq!(selected["used"], true);
        assert_eq!(selected["paths"], 1);
        assert_eq!(selected["serves"], group["endpoints"]);
        let nic = planned["inventory"]["nics"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["name"] == path["nic"])
            .unwrap();
        assert!(
            nic["gids"]
                .as_array()
                .unwrap()
                .iter()
                .any(|gid| gid["roceV2"] == true
                    && gid["address"] == selected["address"]
                    && gid["index"] == selected["gidIndex"]
                    && gid["device"] == nic["rdmaDevice"])
        );
    }
}
