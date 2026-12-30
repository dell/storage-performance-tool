use serde_json::json;
use spt_cluster::{
    LinearPlan,
    inventory::{CHUNK_BYTES, Inventory, Receiver},
};
use spt_config::Config;
use spt_core::OpType;
use std::{
    fs::File,
    io::{Read, Write},
    sync::atomic::AtomicBool,
};

fn source(data: &[u8]) -> File {
    let mut f = tempfile::tempfile().unwrap();
    f.write_all(data).unwrap();
    f
}

fn plan_config() -> Config {
    let mut config = Config::load().unwrap();
    config
        .merge(&json!({
            "load-step-node-addrs":["one","two"], "load-step-id":"inventory",
            "load-op-type":"read", "load-op-limit-count":9, "load-op-recycle-mode":false,
            "load-step-limit-time":0,
        }))
        .unwrap();
    config
}

fn split(config: &Config, data: &[u8]) -> Result<Vec<Inventory>, String> {
    LinearPlan::new(config)
        .unwrap()
        .scatter(source(data), &AtomicBool::new(false))
}

#[test]
fn round_robin_keeps_order_across_buffers_and_chunk_boundaries() {
    let config = plan_config();
    let mut data = String::new();
    let mut expected = [String::new(), String::new(), String::new()];
    for i in 0..6001 {
        let ending = if i == 6000 {
            ""
        } else if i % 2 == 0 {
            "\n"
        } else {
            "\r\n"
        };
        let row = format!("/bucket/x{i},a,{},0/0{ending}", i + 1);
        expected[i % 3].push_str(&row);
        data.push_str(&row);
    }
    for (i, mut shard) in split(&config, data.as_bytes())
        .unwrap()
        .into_iter()
        .enumerate()
    {
        let meta = shard.description();
        assert_eq!(meta.rows, if i == 0 { 2001 } else { 2000 });
        let mut bytes = Vec::new();
        shard.reader().unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, expected[i].as_bytes());
        let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
        for (n, chunk) in bytes.chunks(CHUNK_BYTES).enumerate() {
            receiver.append((n * CHUNK_BYTES) as u64, chunk).unwrap();
        }
        let slice = LinearPlan::new(&config).unwrap().slice(i).unwrap();
        let bytes = slice.encode_participant().unwrap();
        let participant = Config::decode_participant(&bytes).unwrap();
        assert_eq!(participant.values(), slice.values());
        let items = receiver
            .finish()
            .unwrap()
            .prepare(&participant, OpType::Read)
            .unwrap()
            .open()
            .unwrap();
        assert_eq!(items.len(), Some(meta.rows));
        for j in [0, 1, meta.rows - 1] {
            let row = i as u64 + j * 3;
            let mut path = String::new();
            assert_eq!(items.path(j, &mut path).unwrap(), row as usize + 1);
            assert_eq!(path, format!("/bucket/x{row}"));
        }
    }
}

#[test]
fn empty_cleanup_and_idle_slices_follow_java_rules() {
    let mut config = plan_config();
    assert!(split(&config, b"").is_err());
    let one = b"a,1,10,0/0";
    let counts = |config: &Config| {
        split(config, one)
            .unwrap()
            .iter()
            .map(|s| s.description().rows)
            .collect::<Vec<_>>()
    };
    assert_eq!(counts(&config), [1, 0, 0]);
    config.merge(&json!({"load-op-recycle-mode":true})).unwrap();
    assert!(split(&config, one).is_err());
    // An idle worker cannot move its share of a byte limit either.
    let mut sized = config.for_participant(&[]);
    sized
        .merge(
            &json!({"load-op-limit-count":0,"load-step-limit-size":"9KiB",
            "load-step-node-addrs":["b","c"]}),
        )
        .unwrap();
    assert!(split(&sized, one).is_err());
    config.merge(&json!({"load-step-limit-time":"5s"})).unwrap();
    assert_eq!(counts(&config), [1, 0, 0]);
    config
        .merge(&json!({"load-op-type":"delete","load-op-recycle-mode":false}))
        .unwrap();
    for shard in split(&config, b"").unwrap() {
        let received = Receiver::new(shard.description(), 0)
            .unwrap()
            .finish()
            .unwrap();
        let items = received
            .prepare(&config, OpType::Delete)
            .unwrap()
            .open()
            .unwrap();
        assert!(items.is_empty());
    }
}

#[test]
fn malformed_or_cancelled_sources_never_produce_a_slice() {
    let config = plan_config();
    let plan = LinearPlan::new(&config).unwrap();
    assert!(
        plan.scatter(source(b"a,0,1,0/0\n"), &AtomicBool::new(true))
            .is_err()
    );
    let bad = split(&config, b"a,0,1,0/0\nprivate-marker\n")
        .err()
        .unwrap();
    assert!(bad.contains("line 2") && !bad.contains("private-marker"));
    assert!(split(&config, &vec![b'x'; 8193]).is_err());
}

#[test]
fn transfer_fails_closed_on_gaps_replays_corruption_and_conflicting_paths() {
    let mut config = plan_config();
    let data = b"/bucket/a,0,1,0/0\n";
    let meta = split(&config, data).unwrap()[0].description();
    assert!(Receiver::new(meta, meta.bytes - 1).is_err());
    for (offset, chunk) in [
        (1, &data[..]),
        (0, &[][..]),
        (0, &vec![0; CHUNK_BYTES + 1][..]),
    ] {
        let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
        assert!(receiver.append(offset, chunk).is_err());
        assert!(receiver.append(0, data).is_err());
        assert!(receiver.finish().is_err());
    }
    let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
    receiver.append(0, data).unwrap();
    assert!(receiver.append(0, data).is_err());
    assert!(receiver.finish().is_err());
    let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
    receiver.append(0, &data[..4]).unwrap();
    assert!(receiver.finish().is_err());
    let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
    receiver
        .append(0, &[b'x'; b"/bucket/a,0,1,0/0\n".len()])
        .unwrap();
    assert!(receiver.finish().is_err());
    let mut wrong = meta;
    wrong.rows += 1;
    let mut receiver = Receiver::new(wrong, wrong.bytes).unwrap();
    receiver.append(0, data).unwrap();
    assert!(
        receiver
            .finish()
            .unwrap()
            .prepare(&config, OpType::Read)
            .is_err()
    );
    let shard = split(&config, data).unwrap().remove(0);
    config
        .merge(&json!({"item-input-file":"/untrusted"}))
        .unwrap();
    assert!(shard.prepare(&config, OpType::Read).is_err());
}

#[test]
fn stop_while_indexing_precedes_the_next_row() {
    let file = source(b"/bucket/first,a,1,0/0\ninvalid\n");
    let mut calls = 0;
    let result =
        spt_data::ItemPlan::from_inventory(plan_config().values(), "READ", file, 2, || {
            calls += 1;
            calls == 2
        });
    assert_eq!(
        result.err().unwrap().to_string(),
        "inventory preparation cancelled"
    );
}

#[test]
fn shares_of_a_canonical_manifest_are_canonical_too() {
    use spt_integrity::{Completion, Counts, Producer, Record, Writer};
    let mut config = plan_config();
    config
        .merge(&json!({"load-op-limit-count":0, "storage-driver-type":"s3"}))
        .unwrap();
    let records: Vec<_> = (0..8)
        .map(|i| Record {
            bucket: "bucket".into(),
            key: format!("{i}{}", ["", ",x", "\"y\"", "\nz"][i % 4]),
            size: i as u64,
            version: "v".repeat(i % 3),
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("written.csv");
    let write = |records: &[Record]| {
        let mut writer = Writer::new(File::create(&path).unwrap()).unwrap();
        records.iter().for_each(|r| writer.write(r).unwrap());
        writer.finish().unwrap();
    };
    write(&records);
    let found = spt_integrity::validate(File::open(&path).unwrap()).unwrap();
    let kind = Producer::EngineStep;
    Completion::new(&path, &found, 7, kind, "create", Counts::all(8))
        .unwrap()
        .publish(&path)
        .unwrap();
    let origin = |producer: &str| spt_data::Origin {
        run_id: 7,
        kind: Producer::EngineStep,
        producer: producer.into(),
    };
    let plan = LinearPlan::new(&config).unwrap();
    let mut seen = 0;
    let (shares, _) = plan
        .scatter_manifest(&path, Some(&origin("create")), |record| {
            seen += record.size;
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, 28);
    for (i, mut share) in shares.into_iter().enumerate() {
        let meta = share.description();
        assert_eq!(meta.rows, [3, 3, 2][i]);
        let mut bytes = Vec::new();
        share.reader().unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(spt_integrity::validate(&*bytes).unwrap().rows, meta.rows);
        let mut receiver = Receiver::new(meta, meta.bytes).unwrap();
        receiver.append(0, &bytes).unwrap();
        let slice = plan.slice(i).unwrap();
        let items = receiver
            .finish()
            .unwrap()
            .prepare_manifest(&slice, OpType::Read, &AtomicBool::new(false))
            .unwrap()
            .open()
            .unwrap();
        for j in 0..meta.rows {
            assert_eq!(items.record(j).unwrap(), records[i + 3 * j as usize]);
        }
    }
    // Nothing is handed out unless the whole file is the committed one.
    let all = |producer: Option<&str>| {
        let origin = producer.map(origin);
        plan.scatter_manifest(&path, origin.as_ref(), |_| Ok(()))
    };
    assert!(all(Some("other")).is_err());
    let refused = plan.scatter_manifest(&path, None, |r| {
        if r.size == 7 {
            return Err("last".into());
        }
        Ok(())
    });
    assert!(refused.err().unwrap().contains("last"));
    write(&records[..7]);
    assert!(all(Some("create")).is_err());
    assert_eq!(all(None).unwrap().0[2].description().rows, 2);
    // Without a row there is no header either. That share is idle.
    write(&records[..1]);
    let (shares, _) = all(None).unwrap();
    let sizes = shares.iter().map(|s| s.description()).collect::<Vec<_>>();
    assert_eq!((sizes[0].rows, sizes[1].rows, sizes[1].bytes), (1, 0, 0));
    write(&[]);
    assert_eq!(all(None).unwrap().0[0].description().rows, 0);
}
