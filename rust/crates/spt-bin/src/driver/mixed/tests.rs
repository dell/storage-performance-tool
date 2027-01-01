use super::*;
use serde_json::json;
use spt_config::Config;
use spt_data::Told;
use std::{collections::HashSet, io::Write};

const ALL: [(OpType, u32); 4] = [
    (OpType::Read, 45),
    (OpType::Create, 15),
    (OpType::Delete, 10),
    (OpType::Stat, 30),
];

fn settings(changes: Value) -> Value {
    let mut config = Config::load().unwrap();
    config
        .merge(&json!({"item-output-path":"/bucket","item-data-size":"1KiB","item-naming-prefix":"new-"}))
        .unwrap();
    config.merge(&changes).unwrap();
    config.values().clone()
}

/// The objects of a file with this content.
fn listed(content: &str) -> ItemPlan {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(content.as_bytes()).unwrap();
    let rows = content.lines().filter(|line| !line.starts_with("bucket"));
    let rows = rows.count() as u64;
    ItemPlan::from_either(&settings(json!({})), "READ", file, rows, &|| false).unwrap()
}

fn mix(weights: &[(OpType, u32)], pool: Option<&str>, deletes: Option<&str>) -> (Items, Mix) {
    let open = |content: &str| listed(content).open().unwrap();
    let mix = Mix::new(weights, pool.map(open), deletes.map(open));
    let items = ItemPlan::generated(&settings(json!({})), false)
        .unwrap()
        .open();
    let items = items.unwrap().share(0, Some(Told::Versions)).remove(0);
    (items, mix.with_shards(2))
}

fn path(items: &Items, mix: &Mix, choice: &Choice) -> (String, String) {
    let (mut path, mut version) = ("old".to_owned(), "old".to_owned());
    mix.locate(items, choice, true, &mut path, &mut version)
        .unwrap();
    (path, version)
}

#[test]
fn a_thousand_operations_have_the_configured_shares() {
    let shares = |weights: &[(OpType, u32)]| {
        let schedule = schedule(weights, &mut fastrand::Rng::with_seed(7));
        assert_eq!(schedule.len(), SCHEDULE);
        (0..weights.len())
            .map(|slot| schedule.iter().filter(|&&s| usize::from(s) == slot).count())
            .collect::<Vec<_>>()
    };
    assert_eq!(shares(&ALL), [450, 150, 100, 300]);
    // What is left after rounding goes to the last one, as in v5.
    let thirds = [(OpType::Read, 1), (OpType::Create, 1), (OpType::Delete, 1)];
    assert_eq!(shares(&thirds), [333, 333, 334]);
    // Rounding up can leave less for it, or nothing at all.
    let small = [(OpType::Read, 1999), (OpType::Stat, 1)];
    assert_eq!(shares(&small), [1000, 0]);
    let huge = [(OpType::Read, u32::MAX), (OpType::Stat, u32::MAX)];
    assert_eq!(shares(&huge), [500, 500]);
    // It is not the same sequence every time, nor sorted.
    let one = schedule(&ALL, &mut fastrand::Rng::with_seed(1));
    assert_ne!(one, schedule(&ALL, &mut fastrand::Rng::with_seed(2)));
    assert!(one.windows(2).filter(|pair| pair[0] != pair[1]).count() > 500);
}

#[test]
fn deletes_take_the_list_first_and_then_the_oldest_created_objects() {
    let header = "bucket,key,size,version_id\n";
    let deletes = format!("{header}far,a,1,v1\nfar,b,2,\n");
    let (items, mix) = mix(&ALL, Some("/bucket/seed,0,9,0/0\n"), Some(&deletes));
    let rng = &mut fastrand::Rng::with_seed(3);
    let slot = |op| mix.ops.iter().position(|other| *other == op).unwrap() as u8;
    let mut delete = || {
        let choice = mix.take(slot(OpType::Delete), &items, rng)?;
        Some(path(&items, &mix, &choice))
    };
    let pair = |path: &str, version: &str| Some((path.to_owned(), version.to_owned()));
    assert_eq!(delete(), pair("/far/a", "v1"));
    assert_eq!(delete(), pair("/far/b", ""));
    assert_eq!(delete(), None);
    let rng = &mut fastrand::Rng::with_seed(3);
    let mut put = || mix.take(slot(OpType::Create), &items, rng).unwrap();
    let made = [put(), put(), put()];
    let names: HashSet<_> = made.iter().map(|c| path(&items, &mix, c).0).collect();
    assert_eq!(names.len(), 3);
    assert!(names.iter().all(|name| name.starts_with("/bucket/new-")));
    // They count from the moment when the storage has them.
    assert_eq!(delete(), None);
    for (i, version) in [(2, "v7"), (0, "")] {
        // The answer can name the version of the new object.
        let name = path(&items, &mix, &made[i]).0;
        items.set_version(made[i].row, made[i].row, version);
        mix.created(&made[i]);
        assert_eq!(delete(), pair(&name, version));
    }
    assert_eq!(delete(), None);
}

#[test]
fn an_operation_without_an_object_becomes_another_one() {
    let pool = "/bucket/a,0,1,0/0\n/bucket/b,0,1,0/0\n/bucket/c,0,1,0/0\n";
    let (items, mix) = mix(&ALL, Some(pool), None);
    let rng = &mut fastrand::Rng::with_seed(5);
    let mut count = [0u64; 4];
    let mut read = HashSet::new();
    for index in 0..30_000 {
        // Nothing is ever created, so there is nothing to delete.
        let choice = mix.choose(&items, index, rng);
        count[usize::from(choice.slot)] += 1;
        if choice.op == OpType::Read {
            read.insert(path(&items, &mix, &choice).0);
        }
    }
    assert_eq!(count.iter().sum::<u64>(), 30_000);
    assert_eq!(count[2], 0);
    // 3000 more, divided by 45, 15 and 30 of 90.
    for (n, share) in [(count[0], 15_000), (count[1], 5000), (count[3], 10_000)] {
        assert!(n.abs_diff(share) < 300, "{count:?}");
    }
    assert_eq!(read.len(), 3);
}

#[test]
fn a_step_without_new_objects_reads_its_own_items() {
    let weights = [(OpType::Read, 1), (OpType::Delete, 1)];
    let v = settings(json!({"load-op-weights-get":1,"load-op-weights-delete":1,
        "load-op-weights-put":0,"load-op-weights-stat":-3}));
    let pool = listed("/bucket/a,0,7,0/0\n");
    let (settings, items) = Settings::parse(&v, Some(pool), None).unwrap();
    assert_eq!(settings.operations(), weights.map(|(op, _)| op));
    let (items, mix) = settings.open(items, true, 4, &|| false).unwrap();
    let mix = mix.with_shards(1);
    let rng = &mut fastrand::Rng::with_seed(1);
    for index in 0..2000 {
        let choice = mix.choose(&items, index, rng);
        assert_eq!(choice.op, OpType::Read);
        assert_eq!(path(&items, &mix, &choice).0, "/bucket/a");
    }
    assert_eq!(mix.notes.len(), 2);
    assert_eq!(
        mix.notes[0],
        "MixedLoad: 2 active ops, concurrency 4, schedule {READ=1, DELETE=1}"
    );
    assert!(mix.notes[1].starts_with("MixedLoad: loaded 1 seed items from "));
}

#[test]
fn new_objects_do_not_replace_those_of_an_earlier_step() {
    for (naming, seed) in [
        ("random", 5i64),
        ("serial", 5),
        // Names of positive and negative numbers can be the same.
        ("serial", -2500),
        // Random numbers that start with zero stay there.
        ("random", 0),
    ] {
        let v = settings(json!({"item-naming-seed":seed,"item-naming-type":naming,
            "load-op-weights-get":0,"load-op-weights-stat":0}));
        let names = |items: ItemPlan| -> HashSet<_> {
            let items = items.open().unwrap();
            let mut path = String::new();
            (0..5000)
                .map(|row| items.path(row, &mut path).map(|_| path.clone()).unwrap())
                .collect()
        };
        let before = names(ItemPlan::parse(&v, "CREATE").unwrap());
        // Without existing objects they have the names that v5 gives.
        let alone = Settings::parse(&v, None, None).unwrap().1;
        assert_eq!(names(alone), before);
        let pool = || Some(listed("/bucket/a,0,7,0/0\n"));
        for lists in [(pool(), None), (None, pool())] {
            let (_, items) = Settings::parse(&v, lists.0, lists.1).unwrap();
            let after = names(items);
            let different = if seed == 0 { 1 } else { 5000 };
            assert_eq!((after.len(), before.len()), (5000, different));
            assert!(after.is_disjoint(&before), "{naming} {seed}");
            // Two mixed steps can have the same settings too.
            let (_, items) = Settings::parse(&v, pool(), None).unwrap();
            assert!(after.is_disjoint(&names(items)), "{naming} {seed}");
            assert!(after.iter().all(|name| name.starts_with("/bucket/new-")));
        }
    }
}

#[test]
fn settings_say_what_is_missing() {
    let refused = |changes: Value| match Settings::parse(&settings(changes), None, None) {
        Err(error) => error.message(),
        Ok((settings, items)) => match settings.open(items, false, 1, &|| false) {
            Err(error) => error.message(),
            Ok(_) => panic!("accepted"),
        },
    };
    assert_eq!(refused(json!({})), NO_POOL);
    assert_eq!(
        refused(json!({"load-op-weights-get":0,"load-op-weights-put":0,"load-op-weights-stat":0})),
        "MixedLoad requires at least 2 non-zero op weights"
    );
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str, content: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, content).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let (full, empty) = (file("full.csv", "/b/a,0,1,0/0\n"), file("empty.csv", ""));
    let absent = dir.path().join("absent.csv");
    for (pool, deletes, reason) in [
        (
            absent.to_str().unwrap(),
            "",
            "MixedLoad: seed items file was not found",
        ),
        (
            &full,
            absent.to_str().unwrap(),
            "MixedLoad: delete items file was not found",
        ),
        (
            dir.path().to_str().unwrap(),
            "",
            "MixedLoad: seed items file could not be read: ",
        ),
        (&empty, "", NO_POOL),
        (&full, &empty, NO_DELETES),
    ] {
        let error = refused(json!({"item-input-file":pool,"load-op-delete-input-file":deletes}));
        assert!(error.starts_with(reason), "{error}");
    }
    // Nothing reads the pool, so it may be empty.
    let v = settings(json!({"load-op-weights-get":0,"load-op-weights-stat":0,
        "item-input-file":empty,"load-op-limit-rate":700}));
    let (settings, items) = Settings::parse(&v, None, None).unwrap();
    let (_, mix) = settings.open(items, false, 1, &|| false).unwrap();
    assert!(
        mix.warning
            .unwrap()
            .contains("the rate limit of 700.0 operations per second")
    );
}

#[test]
fn every_operation_has_its_own_number_in_flight() {
    let (items, mix) = mix(&ALL, Some("/bucket/a,0,1,0/0\n"), None);
    let rng = &mut fastrand::Rng::with_seed(1);
    let [read, stat] = [0, 3].map(|slot| mix.take(slot, &items, rng).unwrap());
    mix.begin(0, &read);
    mix.begin(1, &read);
    mix.begin(1, &stat);
    let flight = || [0, 1, 2, 3].map(|slot| mix.in_flight(slot));
    assert_eq!(flight(), [2, 0, 0, 1]);
    mix.end(1, &stat);
    assert_eq!((flight(), mix.settled(1)), ([2, 0, 0, 0], 3));
    mix.end(1, &read);
    mix.end(0, &read);
    assert_eq!((flight(), mix.settled(1)), ([0; 4], 0));
}
