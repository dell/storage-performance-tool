//! An independent, in-memory oracle for the small canonical-v1 corpus.
use super::root;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;

const HEADER: &str = "bucket,key,size,version_id\n";
type Row = [String; 4];

fn encode(fields: &Row) -> String {
    let mut record = String::new();
    for (i, s) in fields.iter().enumerate() {
        if i > 0 {
            record.push(',');
        }
        let b = s.as_bytes();
        if !b.is_empty()
            && (b[0] <= b'#' || b[b.len() - 1] <= b' ' || s.contains([',', '"', '\r', '\n']))
        {
            record.push('"');
            record.push_str(&s.replace('"', "\"\""));
            record.push('"');
        } else {
            record.push_str(s);
        }
    }
    record.push('\n');
    record
}

// Reading a physical line at a time would lose CR/LF inside quoted keys.
// Round-trip each record to reject overquoting and noncanonical separators.
pub(super) fn records(bytes: &[u8]) -> Option<Vec<Row>> {
    let mut rest = std::str::from_utf8(bytes).ok()?.strip_prefix(HEADER)?;
    let mut rows = Vec::new();
    while !rest.is_empty() {
        let start = rest;
        let mut row = Row::default();
        for (i, field) in row.iter_mut().enumerate() {
            let end = if i == 3 { '\n' } else { ',' };
            if let Some(mut quoted) = rest.strip_prefix('"') {
                loop {
                    let (chunk, tail) = quoted.split_once('"')?;
                    field.push_str(chunk);
                    if let Some(next) = tail.strip_prefix('"') {
                        field.push('"');
                        quoted = next;
                    } else {
                        rest = tail.strip_prefix(end)?;
                        break;
                    }
                }
            } else {
                let (chunk, tail) = rest.split_once(end)?;
                field.push_str(chunk);
                rest = tail;
            }
        }
        let size = row[2].parse::<i64>().ok()?;
        if row[0].is_empty()
            || row[1].is_empty()
            || size < 0
            || row[2] != size.to_string()
            || encode(&row) != start[..start.len() - rest.len()]
        {
            return None;
        }
        rows.push(row);
    }
    Some(rows)
}

// Only a committed canonical manifest requires strict identity order.
// Pool sizing also accepts an unsorted list of manifest records.
fn parse(bytes: &[u8]) -> Option<Vec<Row>> {
    let rows = records(bytes)?;
    if rows.windows(2).any(|w| identity(&w[0]) >= identity(&w[1])) {
        return None;
    }
    Some(rows)
}

fn identity(row: &Row) -> (&str, &str, &str) {
    (&row[0], &row[1], &row[3])
}

#[test]
fn canonical_manifest_reader_and_writer() {
    let dir = root().join("testdata/integrity/canonical-v1");
    for (file, minimum) in [("cases.json", 15), ("writer-cases.json", 14)] {
        let cases: Vec<Value> = serde_json::from_slice(&fs::read(dir.join(file)).unwrap()).unwrap();
        assert!(cases.len() >= minimum);
        for case in cases {
            let bytes = STANDARD.decode(case["base64"].as_str().unwrap()).unwrap();
            let rows = parse(&bytes);
            if let Some(fields) = case.get("fields") {
                let row: Row = serde_json::from_value(fields.clone()).unwrap();
                assert_eq!(
                    [HEADER, &encode(&row)].concat().as_bytes(),
                    bytes,
                    "{}",
                    case["name"]
                );
                assert_eq!(rows, Some(vec![row]), "{}", case["name"]);
            } else {
                assert_eq!(
                    rows.is_some(),
                    case["accept"].as_bool().unwrap(),
                    "{}",
                    case["name"]
                );
            }
        }
    }
}

fn completion(bytes: &[u8], marker: &[u8]) -> bool {
    let Some(rows) = parse(bytes) else {
        return false;
    };
    let count = rows.len();
    let expected = json!({
        "version":1, "status":"complete","run_id":1722369600000_u64,
        "producer_kind":"engine_step","producer_id":"mt-001-20260730.120000.000-list",
        "artifact":"verify-input.csv","source_record_count":count,"unique_record_count":count,
        "selected_record_count":count,"manifest_bytes":bytes.len(),
        "manifest_sha256":hex::encode(Sha256::digest(bytes))
    });
    serde_json::from_slice::<Value>(marker).is_ok_and(|m| m == expected)
}

#[test]
fn completion_markers_bind_exact_bytes_and_identity() {
    let dir = root().join("testdata/integrity/completion-v1");
    for (name, count) in [("empty", 0), ("nonempty", 1)] {
        let bytes = fs::read(dir.join(name).join("verify-input.csv")).unwrap();
        let marker = fs::read(dir.join(name).join("verify-input.complete.json")).unwrap();
        assert_eq!(parse(&bytes).unwrap().len(), count);
        assert!(completion(&bytes, &marker));
    }
    let mut bytes = fs::read(dir.join("nonempty/verify-input.csv")).unwrap();
    let markers = dir.join("markers");
    for name in [
        "concatenated-object",
        "trailing-garbage",
        "truncated",
        "unknown-field",
        "valid-whitespace",
    ] {
        let marker = fs::read(markers.join(format!("{name}.json"))).unwrap();
        assert_eq!(
            completion(&bytes, &marker),
            name == "valid-whitespace",
            "{name}"
        );
    }
    let marker = fs::read(dir.join("nonempty/verify-input.complete.json")).unwrap();
    // Same length, same record count, still canonical. Only the digest changes.
    bytes[HEADER.len()] = b'c';
    assert_eq!(parse(&bytes).unwrap().len(), 1);
    assert!(!completion(&bytes, &marker));
}
