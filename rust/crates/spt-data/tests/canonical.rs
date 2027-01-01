use serde_json::{Value, json};
use spt_data::{ItemPlan, Items, Origin};
use spt_integrity::{Completion, Counts, Producer, Record, Writer};
use std::{fs, io::Write, path::PathBuf};

struct Input {
    _dir: tempfile::TempDir,
    path: PathBuf,
}

impl Input {
    fn new(records: &[Record]) -> Self {
        let mut writer = Writer::new(Vec::new()).unwrap();
        for record in records {
            writer.write(record).unwrap();
        }
        Self::raw(&writer.finish().unwrap())
    }

    fn raw(bytes: &[u8]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("written.csv");
        fs::write(&path, bytes).unwrap();
        Self { _dir: dir, path }
    }

    fn config(&self) -> Value {
        json!({"item":{"input":{"file":self.path.to_str().unwrap()}}})
    }

    fn commit(&self, rows: u64) {
        let counts = Counts::all(rows);
        let found = spt_integrity::validate(fs::File::open(&self.path).unwrap()).unwrap();
        let kind = Producer::EngineStep;
        Completion::new(&self.path, &found, 7, kind, "create", counts)
            .unwrap()
            .publish(&self.path)
            .unwrap();
    }

    fn open(&self, origin: Option<Origin>) -> Result<Items, String> {
        ItemPlan::canonical(&self.config(), "READ", origin)
            .and_then(ItemPlan::open)
            .map_err(|e| e.to_string())
    }
}

fn origin(run_id: i64, producer: &str) -> Option<Origin> {
    Some(Origin {
        run_id,
        kind: Producer::EngineStep,
        producer: producer.into(),
    })
}

fn record(key: String, size: u64) -> Record {
    Record {
        bucket: "bucket".into(),
        key,
        size,
        version: String::new(),
    }
}

/// Keys with quotes, commas and line breaks, which one line cannot hold.
fn unusual(n: u64, pad: usize) -> Vec<Record> {
    (0..n)
        .map(|i| {
            let tail = ["", ",x", "\"y\"", "\nz", "\u{e9}"][i as usize % 5];
            let mut record = record(format!("{i:08}{}{tail}", "p".repeat(pad)), i % 9);
            if i % 3 == 0 {
                record.version = format!("v{i}");
            }
            record
        })
        .collect()
}

#[test]
fn every_record_is_found_in_memory_and_on_disk() {
    // The second file does not fit the cache of 4 MiB, and the third needs
    // more offsets than are kept.
    for (n, pad) in [(0, 0), (1, 0), (500, 3000), (3000, 2000), (300_000, 0)] {
        let records = unusual(n, pad);
        let input = Input::new(&records);
        let items = input.open(None).unwrap();
        assert_eq!(items.len(), Some(n));
        assert_eq!(items.is_empty(), n == 0);
        assert!(items.record(n).is_err());
        let mut path = String::new();
        let step = (n as usize / 700).max(1);
        for i in (0..records.len()).rev().step_by(step) {
            assert_eq!(items.record(i as u64).unwrap(), records[i], "{n} {i}");
            let size = items.path(i as u64, &mut path).unwrap();
            assert_eq!(size as u64, records[i].size);
            assert_eq!(path, format!("/bucket/{}", records[i].key));
        }
        if n > 9 {
            assert_eq!(items.sizes().items, n);
            assert_eq!(items.sizes().ranges.last().unwrap()[1], 8);
        }
    }
}

#[test]
fn rows_are_visited_in_order() {
    for (n, pad) in [(40, 0), (3000, 2000)] {
        let records = unusual(n, pad);
        let items = Input::new(&records).open(None).unwrap();
        for rows in [0..n, 0..0, 7..8, 11..37, n - 9..n, n..n] {
            let mut found = Vec::new();
            let visit = |record| {
                found.push(record);
                Ok(())
            };
            items.visit(rows.clone(), visit).unwrap();
            assert_eq!(found, records[rows.start as usize..rows.end as usize]);
        }
        assert!(items.visit(0..n + 1, |_| Ok(())).is_err());
        let mut left = 3;
        let stop = items.visit(0..n, |_| {
            left -= 1;
            if left == 0 {
                Err("enough".into())
            } else {
                Ok(())
            }
        });
        assert_eq!((stop, left), (Err("enough".into()), 0));
    }
}

#[test]
fn a_kept_copy_has_the_commitment_of_its_producer() {
    for (n, pad) in [(0, 0), (40, 0), (3000, 2000)] {
        let input = Input::new(&unusual(n, pad));
        let copy = input.path.with_file_name("verify-input.csv");
        assert!(input.open(None).unwrap().retain(&copy).is_err());
        input.commit(n);
        let items = input.open(origin(7, "create")).unwrap();
        let kept = items.retain(&copy).unwrap();
        assert!(fs::read(&copy).unwrap() == fs::read(&input.path).unwrap());
        let found = Completion::verify(&copy, 7, Producer::EngineStep, "create").unwrap();
        assert!(
            found == kept
                && found.sha256()
                    == items
                        .retain(&copy.with_extension("2.csv"))
                        .unwrap()
                        .sha256()
        );
        assert_eq!(found.counts(), Counts::all(n));
        assert!(items.retain(&copy).is_err());
    }
}

#[test]
fn only_the_expected_producer_can_supply_the_input() {
    let input = Input::new(&unusual(3, 0));
    assert!(input.open(origin(7, "create")).is_err());
    input.commit(3);
    assert_eq!(input.open(origin(7, "create")).unwrap().len(), Some(3));
    for other in [origin(8, "create"), origin(7, "read"), origin(7, "")] {
        assert!(input.open(other).is_err());
    }
    // An unchanged length is not enough.
    let bytes = fs::read(&input.path).unwrap();
    let last = bytes.len() - 3;
    let mut changed = bytes.clone();
    changed[last] ^= 1;
    for bad in [&changed[..], &bytes[..bytes.len() - 1], &[]] {
        fs::write(&input.path, bad).unwrap();
        assert!(input.open(origin(7, "create")).is_err());
    }
}

#[test]
fn a_manifest_must_be_canonical_and_bounded() {
    let head = "bucket,key,size,version_id\n";
    for body in [
        "",
        "bucket,key,size\n",
        "bucket,key,size,version_id\r\n",
        &format!("{head}b,k,1"),
        &format!("{head}b,k,1,\nb,k,1,\n"),
        &format!("{head}b,k,2,\nb,j,1,\n"),
        &format!("{head}b,k,-1,\n"),
        &format!("{head}b,\"k\",1,\n"),
        "/b/k,0,1,0/0\n",
        &format!("{head}b,{},1,\n", "k".repeat(9000)),
    ] {
        let input = Input::raw(body.as_bytes());
        assert!(input.open(None).is_err(), "{body:.60}");
    }
}

#[test]
fn a_private_copy_needs_the_announced_rows() {
    let records = unusual(5, 0);
    let copy = || {
        let mut writer = Writer::new(tempfile::tempfile().unwrap()).unwrap();
        for record in records.iter().step_by(2) {
            writer.write(record).unwrap();
        }
        writer.finish().unwrap()
    };
    let open = |config: Value, op: &str, rows| {
        ItemPlan::from_manifest(&config, op, copy(), rows, &|| false).and_then(ItemPlan::open)
    };
    let items = open(json!({}), "DELETE", 3).unwrap();
    assert_eq!(items.record(2).unwrap(), records[4]);
    assert!(open(json!({}), "READ", 2).is_err());
    assert!(open(json!({"item":{"input":{"file":"/x"}}}), "READ", 3).is_err());
    // The records are complete, so a path for other lists changes nothing.
    let items = open(json!({"item":{"input":{"path":"/x"}}}), "READ", 3).unwrap();
    assert_eq!(items.record(2).unwrap(), records[4]);
}

#[test]
fn a_plain_step_takes_a_manifest_as_its_item_file() {
    let mut records = [record("a/b".into(), 9), record("bucket/c".into(), 40)];
    records[1].version = "v/+=".into();
    let input = Input::new(&records);
    let row = |items: &Items, index| {
        let (mut path, mut out) = (String::new(), Vec::new());
        let size = items.path(index, &mut path).unwrap();
        items.write_row(&mut out, index, &path, size).unwrap();
        String::from_utf8(out).unwrap()
    };
    for op in ["READ", "DELETE"] {
        // A manifest has the whole path.
        let mut config = input.config();
        config["item"]["input"]["path"] = json!("/other");
        let items = Items::from_config(&config, op).unwrap();
        assert_eq!(items.len(), Some(2));
        assert_eq!(row(&items, 0), "/bucket/a/b,0,9,0/0\n");
        assert_eq!(row(&items, 1), "/bucket/bucket/c,0,40,0/0\n");
        let version = |index| {
            let (mut path, mut version) = (String::new(), String::from("replaced"));
            let size = items.versioned_path(index, &mut path, &mut version);
            assert_eq!(size.unwrap() as u64, records[index as usize].size);
            version
        };
        assert_eq!([version(0), version(1)], ["", "v/+="]);
        assert!(!items.has_unlisted(false) && items.has_unlisted(true));
    }
    // New objects only get the keys.
    let mut config = input.config();
    config["item"]["output"] = json!({"path":"new"});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(row(&items, 0), "new/a/b,0,9,0/0\n");
    let same = tempfile::NamedTempFile::new().unwrap();
    fs::write(same.path(), "a/b,0,9,0/0\nbucket/c,0,40,0/0\n").unwrap();
    config["item"]["input"]["file"] = json!(same.path().to_str().unwrap());
    let same = Items::from_config(&config, "CREATE").unwrap();
    for index in 0..2 {
        let mut scratch = [vec![], vec![]];
        let [own, other] = &mut scratch;
        let payload = items.payload(index, "", own).unwrap();
        assert_eq!(payload, same.payload(index, "", other).unwrap());
        assert_eq!(payload.len() as u64, records[index as usize].size);
    }
    let input = Input::new(&unusual(5, 0));
    assert!(
        Items::from_config(&input.config(), "READ")
            .unwrap()
            .has_unlisted(false)
    );
}

#[test]
fn a_long_check_can_be_stopped_and_input_errors_are_settings_errors() {
    let input = Input::new(&unusual(5000, 0));
    let plan = ItemPlan::canonical(&input.config(), "READ", None).unwrap();
    let error = plan.open_until(&|| true).err().unwrap();
    assert_eq!(error.to_string(), "cancelled");
    assert!(ItemPlan::canonical(&json!({}), "READ", None).is_err());
    assert!(ItemPlan::canonical(&input.config(), "CREATE", None).is_err());
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"/b/k,0,1,0/0\n").unwrap();
    let config = json!({"item":{"input":{"file":file.path().to_str().unwrap()}}});
    let items = Items::from_config(&config, "READ").unwrap();
    assert!(items.record(0).is_err());
}
