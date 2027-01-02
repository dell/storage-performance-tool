use serde_json::{Value, json};
use spt_core::OpType;
use spt_data::{DEFAULT_SEED, ItemError, ItemPlan, Items, Told, fnv1a_64, xor_shift};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Input(PathBuf);

impl Input {
    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }

    fn new(data: &[u8]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "spt-items-{}-{}.csv",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        File::create_new(&path).unwrap().write_all(data).unwrap();
        Self(path)
    }

    fn config(&self) -> Value {
        json!({"item":{"input":{"file":self.0,"path":null},"output":{"path":"/ignored"}}})
    }
}

impl Drop for Input {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn item(items: &Items, index: u64) -> (String, usize) {
    let mut path = String::from("replaced");
    let size = items.path(index, &mut path).unwrap();
    (path, size)
}

fn row(items: &Items, index: u64) -> String {
    let (path, size) = item(items, index);
    let mut out = vec![];
    items.write_row(&mut out, index, &path, size).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn java_random_names_offsets_and_stamps() {
    // From ItemNameInputBuilder, SeedDataInput and DataItemImpl.read(ByteBuffer).
    // The stamp hashes the UTF-8 name including the shard and excluding /bucket/.
    let config = json!({"item":{
        "type":"data","naming":{"seed":"-14739","step":5,"type":"random","prefix":"pré/","shards":73,"length":12,"radix":36},
        "data":{"size":4109,"dedupable":false,"input":{"layer":{"size":53,"cache":1},"seed":"7a42d9c483244167","compressibility":0.0}},
        "output":{"path":"/bucket"}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(items.len(), None);
    assert_eq!(
        row(&items, 4096),
        "/bucket/pré/s000000h/fo2y87dnpikt,1c9f055a8c8f654d,4109,0/0\n"
    );
    assert_eq!(
        row(&items, 1),
        "/bucket/pré/s000001g/dv1s9jzz00lv,19524bffe313e213,4109,0/0\n"
    );
    assert_eq!(
        row(&items, 0),
        "/bucket/pré/s0000011/6d256v99,7417a3a0bd,4109,0/0\n"
    );
    let mut buf = vec![];
    let path = item(&items, 0).0;
    let body = items.payload(0, &path, &mut buf).unwrap();
    assert_eq!(body.len(), 4109);
    assert_eq!(
        &body[..40],
        &[
            0xc7, 0xc1, 0x47, 0x60, 0x4c, 0x83, 0xeb, 0x97, 0, 0, 0, 0x74, 0x17, 0xa3, 0xa0, 0xbd,
            0x95, 0xe9, 0xc0, 0xd3, 0x82, 0xbd, 0xa1, 0x41, 7, 0x42, 0x79, 0xca, 3, 0x49, 0xd9,
            0xec, 0x9e, 0x4c, 0xde, 0x5b, 0xd3, 0x7b, 0x17, 2
        ]
    );
    assert_eq!(&body[4096..], &body[..13]);
    let ptr = buf.as_ptr();
    items.payload(1, &item(&items, 1).0, &mut buf).unwrap();
    assert_eq!(buf.as_ptr(), ptr);
}

#[test]
fn serial_wrap_shards_and_target_buckets() {
    let mut config = json!({"item":{"data":{"size":"1.5KiB","input":{"layer":{"size":"4KB"}}},
        "output":{"path":"/images/prefix/"}, "naming":{"type":"SERIAL","seed":13,"length":1,"radix":16,"shards":2,"step":1}},
        "storage":{"targetBucket":{"count":2}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(row(&items, 0), "/images-1/prefix/s0000000/e,e,1536,0/0\n");
    assert_eq!(row(&items, 1), "/images-1/prefix/s0000001/f,f,1536,0/0\n");
    assert_eq!(row(&items, 2), "/images-0/prefix/s0000000/0,0,1536,0/0\n");
    config["storage"]["targetBucket"] = json!({"count":1,"names":["first","second"]});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(item(&items, 3).0, "/first/prefix/s0000001/1");
    assert_eq!(item(&items, 4).0, "/second/prefix/s0000000/2");
    assert_eq!(item(&items, u64::MAX).0, "/first/prefix/s0000001/d");
}

#[test]
fn items_know_their_buckets() {
    let mut config = json!({"item":{"output":{"path":"/b/p"},"naming":{"shards":2}},
        "storage":{"targetBucket":{"count":3}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(items.buckets().names(), ["b-0", "b-1", "b-2"]);
    config = json!({"item":{"naming":{"prefix":"/own/prefix-"}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(items.buckets().names(), ["own"]);

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("items.csv");
    let list = |names: &[&str]| {
        let rows = names.iter().map(|name| format!("{name},0,1,0/0\n"));
        std::fs::write(&file, rows.collect::<String>()).unwrap();
        json!({"item":{"input":{"file":file,"path":"/given/x"}}})
    };
    let config = list(&["/c/1", "a/2/3", "4", "/c/5", "/6"]);
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(items.buckets().names(), ["c", "a", "given"]);
    let copies = items.share(1, Told::NOTHING);
    assert_eq!(copies[1].buckets().names(), ["c", "a", "given"]);
    // The names of an item list go into the output path, whatever they are.
    let mut config = list(&["/c/1", "a/2"]);
    config["item"]["input"]["path"] = json!(null);
    config["item"]["output"] = json!({"path":"/new"});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(items.buckets().names(), ["new"]);
    std::fs::write(
        &file,
        "bucket,key,size,version_id\ny,k,1,\ny,l,1,\nz,k,1,\n",
    )
    .unwrap();
    let config = json!({"item":{"input":{"file":file}}});
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(items.buckets().names(), ["y", "z"]);
}

/// The path and the version that an operation on an existing object names.
fn version(items: &Items, index: u64) -> (String, String) {
    let (mut path, mut version) = (String::from("replaced"), String::from("replaced"));
    items
        .locate(OpType::Read, index, &mut path, &mut version)
        .unwrap();
    (path, version)
}

fn pair(path: &str, version: &str) -> (String, String) {
    (path.into(), version.into())
}

#[test]
fn loads_share_the_versions_that_objects_get() {
    let config = json!({"item":{"output":{"path":"/b"},"naming":{"type":"serial"}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    let mut views = items.share(2, Told::VERSIONS);
    views[2].end(false);
    let [creator, reader, last] = views.as_slice() else {
        unreachable!()
    };
    creator.set_version(0, 1, "one");
    // An object is created at its path, also for the second time.
    let (mut path, mut found) = (String::new(), String::from("replaced"));
    creator
        .locate(OpType::Create, 1, &mut path, &mut found)
        .unwrap();
    assert_eq!((path, found), pair("/b/2", ""));
    assert_eq!(item(reader, 1).0, "/b/2");
    assert_eq!(version(reader, 1), pair("/b/2", "one"));
    assert_eq!(version(reader, 2), pair("/b/3", ""));
    reader.set_version(1, 1, "two");
    assert_eq!(version(last, 1), pair("/b/2", "two"));
    // Nobody needs it any more.
    last.set_version(2, 1, "three");
    assert_eq!(version(reader, 1), pair("/b/2", ""));
    // The order of the operations counts, and not that of their ends.
    creator.set_version(7, 2, "late");
    creator.set_version(5, 2, "early");
    assert_eq!(version(reader, 2), pair("/b/3", "late"));
    creator.set_version(7, 2, "same");
    let (mut path, mut found) = (String::new(), String::new());
    creator.last_path(2, &mut path, &mut found).unwrap();
    assert_eq!((path, found), pair("/b/3", "same"));
    assert_eq!(version(reader, 2), pair("/b/3", ""));
    // That of the loads comes first. A load can shuffle its objects.
    creator.set_version(9, 3, "first");
    reader.set_version(3, 3, "second");
    creator.set_version(9, 3, "first");
    assert_eq!(version(reader, 3), pair("/b/4", "second"));
    reader.forget(3);
    assert_eq!(version(last, 3), pair("/b/4", ""));

    // Without versions nobody keeps any.
    let items = Items::from_config(&config, "CREATE").unwrap();
    let views = items.share(1, Told::NOTHING);
    views[0].set_version(0, 1, "one");
    assert_eq!(version(&views[1], 1), pair("/b/2", ""));
}

#[test]
fn loads_share_the_sizes_that_files_have() {
    let config = json!({"item":{"output":{"path":"/b"},"naming":{"type":"serial"}}});
    let items = || Items::from_config(&config, "CREATE").unwrap();
    let mut views = items().share(3, Told::SIZES);
    views[3].end(false);
    let [creator, reader, again, last] = views.as_slice() else {
        unreachable!()
    };
    assert_eq!(reader.found_size(1, 10), 10);
    reader.set_size(4, 1, 7);
    reader.set_size(3, 1, 8);
    assert_eq!(again.found_size(1, 10), 7);
    // The list can be right again.
    again.set_size(1, 1, 10);
    reader.set_size(9, 1, 7);
    assert_eq!(creator.found_size(1, 10), 10);
    again.set_size(2, 1, 6);
    assert_eq!(last.found_size(1, 10), 6);
    // Nobody needs it any more.
    assert_eq!(reader.found_size(1, 10), 10);
    last.set_size(5, 1, 5);
    again.set_size(3, 2, 4);
    again.forget(2);
    assert_eq!((reader.found_size(1, 10), last.found_size(2, 10)), (10, 10));

    // Nobody asks for them here.
    for items in [items(), items().share(0, Told::NOTHING).remove(0)] {
        items.set_size(0, 1, 7);
        assert_eq!(items.found_size(1, 10), 10);
    }
}

#[test]
fn a_path_of_the_step_makes_no_version() {
    let file = Input::new(b"/b/~a,0,1,0/0\n~c,0,1,0/0\nd~v,0,1,0/0\n/e~v,0,1,0/0\n/~f,0,1,0/0\n");
    let mut config = file.config();
    config["storage"] = json!({"driver":{"type":"s3"},"object":{"versioning":true}});
    config["item"]["input"]["path"] = json!("/b/in");
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(version(&items, 0), pair("/b/~a", ""));
    assert_eq!(version(&items, 1), pair("/b/in/~c", ""));
    assert_eq!(version(&items, 2), pair("/b/in/d", "v"));
    assert_eq!(version(&items, 3), pair("/b/in/e", "v"));
    assert_eq!(version(&items, 4), pair("/b/in/~f", ""));
    config["item"]["input"]["path"] = json!("");
    config["item"]["output"]["path"] = json!("/out");
    let items = Items::from_config(&config, "CREATE").unwrap();
    let paths = ["/out/b/~a", "/out/~c", "/out/d", "/out/e", "/out/~f"];
    for (row, path) in paths.into_iter().enumerate() {
        assert_eq!(version(&items, row as u64), pair(path, ""));
    }
}

#[test]
fn listed_objects_have_their_versions() {
    let file = Input::new(b"/b/a~1,0,1,0/0\nb/c~v,0,1,0/0\nb/d,0,1,0/0\n");
    let mut config = file.config();
    // Without versions in the step, it is a part of the name.
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(version(&items, 0), pair("/b/a~1", ""));
    config["storage"] = json!({"driver":{"type":"s3"},"object":{"versioning":true}});
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(item(&items, 1).0, "/b/c");
    assert_eq!(version(&items, 0), pair("/b/a", "1"));
    assert_eq!(version(&items, 1), pair("/b/c", "v"));
    assert_eq!(version(&items, 2), pair("/b/d", ""));
    // An item list has the form of the input.
    let mut out = vec![];
    items.write_row(&mut out, 1, "/b/c~w", 1).unwrap();
    assert_eq!(out, b"b/c~w,0,1,0/0\n");
    let mut view = items.share(0, Told::VERSIONS).remove(0);
    view.set_version(0, 1, "w");
    assert_eq!(version(&view, 1), pair("/b/c", "w"));
    // An operation that is tried again still needs it.
    let again = Items::from_config(&config, "READ").unwrap();
    let mut again = again.share(0, Told::VERSIONS).remove(0);
    again.set_version(0, 1, "w");
    again.end(true);
    for _ in 0..2 {
        assert_eq!(version(&again, 1), pair("/b/c", "w"));
    }
    again.forget(1);
    assert_eq!(version(&again, 1), pair("/b/c", "v"));
    view.end(false);
    assert_eq!(version(&view, 1), pair("/b/c", "w"));
    // Nobody needs the new one any more.
    assert_eq!(version(&view, 1), pair("/b/c", "v"));
    // New objects get the names without them.
    config["item"]["output"] = json!({"path":"/new"});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(item(&items, 0).0, "/new/b/a");
    let views = items.share(1, Told::VERSIONS);
    assert_eq!(version(&views[1], 0), pair("/new/b/a", ""));
    views[0].set_version(0, 0, "new");
    assert_eq!(version(&views[1], 0), pair("/new/b/a", "new"));

    let file = Input::new(b"bucket,key,size,version_id\nb,a,1,\nb,c~1,1,own\n");
    let items = Items::from_config(&file.config(), "DELETE").unwrap();
    let view = items.share(0, Told::VERSIONS).remove(0);
    assert_eq!(version(&view, 0), pair("/b/a", ""));
    assert_eq!(version(&view, 1), pair("/b/c~1", "own"));
    view.set_version(0, 0, "v");
    view.set_version(0, 1, "");
    assert_eq!(version(&view, 0), pair("/b/a", "v"));
    assert_eq!(version(&view, 1), pair("/b/c~1", ""));
    assert!(view.has_versions(true) && !view.has_unlisted(true));

    // New objects with the names of a manifest have none of its versions.
    let file = Input::new(b"bucket,key,size,version_id\nb,a,1,own~1\n");
    let mut config = file.config();
    let existing = Items::from_config(&config, "READ").unwrap();
    assert!(existing.has_versions(false) && existing.has_unlisted(true));
    config["item"]["output"] = json!({"path":"/new"});
    let items = Items::from_config(&config, "CREATE").unwrap();
    let views = items.share(1, Told::NOTHING);
    assert_eq!(version(&views[1], 0), pair("/new/a", ""));
    assert!(!views[1].has_versions(true) && !views[1].has_unlisted(true));
}

#[test]
fn default_ring_borrow_wrap_and_stamp_boundaries() {
    let mut config =
        json!({"item":{"output":{"path":"/bucket/"},"naming":{"type":"serial","seed":-1}}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(items.size(), 1024 * 1024);
    let mut scratch = vec![];
    let data = items.payload(0, "/bucket/0", &mut scratch).unwrap();
    assert_eq!(&data[..8], &DEFAULT_SEED.to_be_bytes());
    assert_eq!(scratch.capacity(), 0);
    config["item"]["data"] =
        json!({"size":"19B","input":{"layer":{"size":"8B"},"seed":"102030405060708"}});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(
        items.payload(6, "/bucket/6", &mut scratch).unwrap(),
        &[7, 8, 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 3, 4, 5, 6, 7, 8, 1]
    );
    config["item"]["data"] = json!({"size":"8200B","dedupable":false,"input":{"compressibility":100,"layer":{"size":4096}}});
    config["item"]["naming"]["prefix"] = json!("/bucket/sub/");
    let items = Items::from_config(&config, "CREATE").unwrap();
    let path = item(&items, 16).0;
    assert_eq!(path, "/bucket/sub/g");
    let body = items.payload(16, &path, &mut scratch).unwrap();
    assert_eq!(&body[..8], &fnv1a_64(path.as_bytes()).to_be_bytes());
    assert!(body[16..4096].iter().all(|&b| b == 0));
    assert_eq!(&body[4104..4112], &4112u64.to_be_bytes());
    assert_eq!(&body[8192..], &body[..8]);
}

/// The whole of an object, and what its parts of this size have together.
fn assembled(items: &Items, index: u64, part: usize) -> (Vec<u8>, Vec<u8>) {
    let (path, size) = item(items, index);
    let mut scratch = vec![];
    let whole = items.payload(index, &path, &mut scratch).unwrap().to_vec();
    assert_eq!(whole.len(), size);
    let mut parts = vec![];
    for from in (0..size).step_by(part) {
        let size = part.min(size - from);
        let bytes = items.part(index, &path, from as u64, size, &mut scratch);
        parts.extend_from_slice(bytes.unwrap());
    }
    (whole, parts)
}

#[test]
fn pieces_make_up_the_object_with_its_stamps() {
    let config = json!({"item":{
        "output":{"path":"bucket"},
        "naming":{"type":"serial","seed":-1},
        "data":{"size":10_000,"input":{"layer":{"size":4099},"compressibility":40}},
    }});
    let check = |items: &Items, index| {
        let mut path = String::new();
        let size = items.local_path(index, &mut path).unwrap();
        let (mut scratch, mut pieces) = (vec![], vec![]);
        let whole = items.payload(index, &path, &mut scratch).unwrap().to_vec();
        loop {
            let from = pieces.len() as u64;
            let piece = items.piece(index, &path, from, &mut scratch).unwrap();
            if piece.is_empty() {
                break;
            }
            pieces.extend_from_slice(piece);
        }
        assert!(pieces.len() == size && pieces == whole, "{index}");
    };
    for (layer, dedupable) in [(4099, true), (4099, false), (100, false), (10_000, false)] {
        let mut config = config.clone();
        config["item"]["data"]["input"]["layer"]["size"] = json!(layer);
        config["item"]["data"]["dedupable"] = json!(dedupable);
        let items = Items::from_config(&config, "CREATE").unwrap();
        [0, 7, 4098].iter().for_each(|index| check(&items, *index));
        let file = Input::new(b"bucket/a,fff,9000,3/0\nb,1,0,0/0\n");
        let mut listed = file.config();
        listed["item"]["data"] = config["item"]["data"].clone();
        let items = Items::from_config(&listed, "CREATE").unwrap();
        [0, 1].iter().for_each(|index| check(&items, *index));
    }
}

#[test]
fn files_have_the_paths_of_v5() {
    let path = |items: &Items, index| {
        let mut path = String::from("replaced");
        items.local_path(index, &mut path).unwrap();
        path
    };
    for (base, prefix, expected) in [
        ("/data", "", "/data/1"),
        ("/data/", "a/", "/data/a/1"),
        ("data", "/a", "data/a1"),
        ("./data", "", "./data/1"),
        ("/data", "/data/a", "/data/a1"),
        // Another directory, and one that only begins with the same text.
        ("/data", "data/a", "/data/data/a1"),
        ("/data", "/database/", "/data/database/1"),
        ("/", "a", "/a1"),
        ("", "a/", "a/1"),
        // Without the rest of the name, this prefix would not have all of the path.
        ("data", "data/", "data/1"),
    ] {
        let config =
            json!({"item":{"output":{"path":base},"naming":{"type":"serial","prefix":prefix}}});
        let items = Items::from_config(&config, "CREATE").unwrap();
        assert_eq!(path(&items, 0), expected, "{base} {prefix}");
        let plan = ItemPlan::parse(&config, "CREATE").unwrap();
        let (directory, _) = expected.rsplit_once('/').unwrap();
        assert_eq!(plan.base_directory().unwrap(), format!("{directory}/"));
        let views = items.share(1, Told::NOTHING);
        assert_eq!(path(&views[1], 0), expected);
    }
    let file = Input::new(b"/data/a,0,1,0/0\nsub/b,0,2,0/0\nc,0,3,0/0\n/d,0,4,0/0\n");
    let mut config = file.config();
    let of = |config: &Value, op| {
        let items = Items::from_config(config, op).unwrap();
        [0, 1, 2, 3].map(|index| path(&items, index))
    };
    assert_eq!(of(&config, "READ"), ["/data/a", "sub/b", "c", "/d"]);
    config["item"]["input"]["path"] = json!("data");
    assert_eq!(
        of(&config, "READ"),
        ["/data/a", "sub/b", "/data/c", "/data/d"]
    );
    config["item"]["input"]["path"] = Value::Null;
    config["item"]["output"]["path"] = json!("/data");
    let expected = ["/data/a", "/data/sub/b", "/data/c", "/data/d"];
    assert_eq!(of(&config, "CREATE"), expected);
}

#[test]
fn parts_make_up_the_object_except_for_stamps() {
    let mut config = json!({"item":{
        "output":{"path":"/bucket"},
        "naming":{"type":"serial","seed":-1},
        "data":{"size":10_000,"input":{"layer":{"size":4099},"compressibility":40}},
    }});
    let items = Items::from_config(&config, "CREATE").unwrap();
    for (index, part) in [(0, 5000), (7, 4096), (4098, 333), (5, 10_000)] {
        let (whole, parts) = assembled(&items, index, part);
        assert!(whole == parts, "{index} {part}");
    }
    // Layers other than the first one are not in the ring.
    let file = Input::new(b"/bucket/a,fff,10000,3/0\n");
    let mut listed = file.config();
    listed["item"]["data"] = config["item"]["data"].clone();
    let items = Items::from_config(&listed, "CREATE").unwrap();
    let (whole, parts) = assembled(&items, 0, 4000);
    assert!(whole == parts);

    config["item"]["data"]["dedupable"] = json!(false);
    let items = Items::from_config(&config, "CREATE").unwrap();
    let (whole, parts) = assembled(&items, 3, 5000);
    let path = item(&items, 3).0;
    let name = fnv1a_64(path.strip_prefix("/bucket/").unwrap().as_bytes()).to_be_bytes();
    let stamps = |body: &[u8]| -> Vec<(usize, u64)> {
        let starts = body.windows(8).enumerate().filter(|(_, at)| *at == name);
        starts
            .map(|(i, _)| {
                (
                    i,
                    u64::from_be_bytes(body[i + 8..i + 16].try_into().unwrap()),
                )
            })
            .collect()
    };
    assert_eq!(stamps(&whole), [(0, 3), (4096, 4099), (8192, 8195)]);
    assert_eq!(
        stamps(&parts),
        [(0, 3), (4096, 4099), (5000, 5003), (9096, 9099)]
    );
}

#[test]
fn create_read_delete_handoff_and_csv_normalization() {
    let seed = Items::from_config(&json!({"item":{"output":{"path":"/images"},"naming":{"prefix":"images//","type":"serial","seed":9,"radix":10},"data":{"size":"4KiB","input":{"layer":{"size":64}}}}}),"CREATE").unwrap();
    let mut rows = row(&seed, 0);
    assert_eq!(rows, "/images/images//10,a,4096,0/0\n");
    rows.push_str("/bucket/path,-1,77,0F/A00\r\n/a/d,+A,1,0/\nb/1,0,0,1/000200");
    let file = Input::new(rows.as_bytes());
    let mut config = file.config();
    config["load"] = json!({"op":{"limit":{"count":1},"recycle":{"mode":true}}});
    for op in ["READ", "DELETE", "NOOP"] {
        let items = Items::from_config(&config, op).unwrap();
        assert_eq!(items.len(), Some(4));
        assert_eq!(row(&items, 3), "b/1,0,0,1/0002\n");
        assert_eq!(row(&items, 1), "/bucket/path,7fffffffffffffff,77,f/0a\n");
        assert_eq!(row(&items, 2), "/a/d,a,1,0/0\n");
        assert_eq!(row(&items, 0), row(&seed, 0));
        assert_eq!(item(&items, 1), ("/bucket/path".to_string(), 77));
        assert!(items.path(4, &mut String::new()).is_err());
        assert!(items.payload(0, "", &mut vec![]).is_err());
    }
    let empty = Input::new(b"");
    assert!(
        Items::from_config(&empty.config(), "READ")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn shared_random_source_replays_across_shards() {
    fn assert_sync<T: Send + Sync>() {}
    assert_sync::<Items>();
    let items = Items::from_config(
        &json!({"item":{"naming":{"seed":-98123,"length":10,"radix":10}}}),
        "NOOP",
    )
    .unwrap();
    std::thread::scope(|scope| {
        for shard in 0..4 {
            let items = &items;
            scope.spawn(move || {
                let mut id = -98123i64;
                let mut path = String::new();
                for i in 0..9000 {
                    id = (xor_shift(id as u64) as i64 % 10_000_000_000).abs();
                    if i % 4 == shard {
                        items.path(i, &mut path).unwrap();
                        assert_eq!(path, format!("/{id}"));
                    }
                }
            });
        }
    });
}

#[test]
fn disk_backed_items_cover_sparse_index_and_long_rows() {
    let file = Input::new(b"");
    let mut out = BufWriter::new(File::create(&file.0).unwrap());
    for i in 0..270000 {
        writeln!(out, "/images/row-{i},{i:x},{i},0/0").unwrap();
    }
    let long = "x".repeat(8180);
    writeln!(out, "/{long},0,2,0/0").unwrap();
    write!(out, "/end,ff,3,0/0").unwrap();
    out.flush().unwrap();
    let items = Items::from_config(&file.config(), "READ").unwrap();
    assert_eq!(items.len(), Some(270002));
    std::thread::scope(|scope| {
        for i in [0, 1, 262143, 262144, 269999] {
            let items = &items;
            scope.spawn(move || {
                for _ in 0..3 {
                    assert_eq!(item(items, i), (format!("/images/row-{i}"), i as usize));
                    assert_eq!(item(items, 270001).0, "/end");
                }
            });
        }
    });
    assert_eq!(item(&items, 270000).0, format!("/{long}"));
    out.get_ref().set_len(0).unwrap();
    assert!(items.path(0, &mut String::new()).is_err());
}

#[test]
fn rejects_malformed_inputs_without_disclosing_file_data() {
    for invalid in [
        " ",
        "secret",
        "secret,xyz,1,0/0",
        "secret,1,-1,0/0",
        "secret,1,1,0",
        "secret,1,1,0/1g",
        "secret,1,1,0/1,extra",
        &"x".repeat(8193),
    ] {
        let file = Input::new(format!("/b/key,0,1,0/0\n{invalid}\n").as_bytes());
        let err = Items::from_config(&file.config(), "READ").err().unwrap();
        assert!(
            err.contains("line 2") && !err.contains("secret") && !err.contains("spt-items-"),
            "{err}"
        );
    }
    for invalid in [
        json!({"data":{"size":"-1"}}),
        json!({"data":{"size":"1KB-2KB"}}),
        json!({"data":{"input":{"compressibility":101}}}),
        json!({"data":{"input":{"seed":"not hex"}}}),
        json!({"data":{"input":{"layer":{"size":0}}}}),
        json!({"naming":{"shards":-1}}),
        json!({"naming":{"radix":37}}),
        json!({"naming":{"type":"broken"}}),
        json!({"input":{"path":"/bucket"}}),
    ] {
        assert!(Items::from_config(&json!({"item":invalid}), "CREATE").is_err());
    }
}

#[test]
fn java_csv_create_derives_layer() {
    let input = Input::new(b"obj,1c,41,5/a\n");
    let mut config = input.config();
    config["item"]["data"] = json!({"size":"1MB","input":{"layer":{"size":33}}});
    config["item"]["output"] = json!({"path":"dest/"});
    let items = Items::from_config(&config, "CREATE").unwrap();
    assert_eq!(item(&items, 0), ("/dest/obj".to_owned(), 41));
    // Java keeps the cells, although all of the new object has the same layer.
    assert_eq!(row(&items, 0), "dest/obj,1c,41,5/0\n");
    let mut scratch = vec![];
    // Captured from CachedDataInput.getLayer(5) via DataItemImpl.read.
    assert_eq!(
        items.payload(0, "/dest/obj", &mut scratch).unwrap(),
        &[
            0x86, 0x23, 0x3a, 0xd7, 0x81, 0xc5, 0x45, 0xef, 0xcf, 0xdb, 0x30, 0x2d, 0xff, 0xf7,
            0x56, 0x15, 0x6c, 0x57, 0x38, 0x30, 0xa6, 0xf7, 0x13, 0xd4, 0xce, 0xc2, 0x99, 0x40,
            0x5b, 0x82, 0x73, 0xf9, 0x8a, 0x86, 0x23, 0x3a, 0xd7, 0x81, 0xc5, 0x45, 0xef
        ]
    );
}

#[test]
fn longest_path_follows_the_number_of_names() {
    for (naming, count) in [
        (json!({"seed":0}), 35),
        (json!({"seed":0}), 36),
        (json!({"seed":30,"step":7}), 200),
        (json!({"seed":0,"length":2}), 2000),
        (json!({"seed":5,"step":0}), 9),
        (json!({"seed":0,"shards":3}), 40),
    ] {
        let mut config = json!({"item":{"output":{"path":"/bucket"},"naming":{"type":"serial"}}});
        let all = config["item"]["naming"].as_object_mut().unwrap();
        all.extend(naming.as_object().unwrap().clone());
        let items = Items::from_config(&config, "CREATE").unwrap();
        let longest = (0..count).map(|n| item(&items, n).0.len()).max();
        let items = ItemPlan::parse(&config, "CREATE").unwrap();
        let path = items.longest_path(Some(count)).unwrap();
        assert_eq!(Some(path.len()), longest, "{naming} {path}");
        assert!(items.longest_path(None).unwrap().len() >= path.len());
    }
}

#[test]
fn fails_closed_on_output_and_unsupported_sources() {
    let items = Items::from_config(&json!({"item":{"naming":{"type":"serial"}}}), "NOOP").unwrap();
    assert!(items.write_row(&mut vec![], 0, "/bucket/a,b", 1).is_err());
    let mut short = [0u8; 3];
    assert_eq!(
        items
            .write_row(&mut &mut short[..], 0, "/test", 1)
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::WriteZero
    );
    assert!(Items::from_config(&json!({}), "LIST").is_err());
    assert!(Items::from_config(&json!({"item":{"input":"file.csv"}}), "DELETE").is_err());
    assert!(Items::from_config(&json!({"item":{"input":{"file":false}}}), "DELETE").is_err());
    let input = Input::new(b"/bucket/sub/key,0,0,0/0\n/key,1,4,0/0\n");
    let mut config = input.config();
    config["item"]["input"]["path"] = json!("source");
    let items = Items::from_config(&config, "READ").unwrap();
    assert_eq!(item(&items, 0).0, "/bucket/sub/key");
    assert_eq!(item(&items, 1).0, "/source/key");
}

#[test]
fn a_copy_has_a_source_and_all_that_it_has() {
    let source = |items: &Items, index, local| {
        let (mut path, mut version) = ("replaced".to_owned(), "too".to_owned());
        items.source(index, local, &mut path, &mut version).unwrap();
        pair(&path, &version)
    };
    let input = Input::new(b"/from/a/b,2a,7,1/3\nc~v,1,4,0/0\n");
    let mut config = input.config();
    config["item"]["input"]["path"] = json!("/from");
    config["item"]["output"]["path"] = json!("to/d");
    let plan = ItemPlan::parse(&config, "CREATE").unwrap();
    assert!(plan.copies_to() == Some("to/d") && plan.search().is_none());
    let items = plan.open().unwrap();
    assert_eq!(item(&items, 0), ("/to/d/from/a/b".into(), 7));
    assert_eq!(row(&items, 0), "to/d/from/a/b,2a,7,1/03\n");
    assert_eq!(source(&items, 0, false), pair("/from/a/b", ""));
    assert_eq!(source(&items, 1, false), pair("/from/c~v", ""));
    let buckets = |items: &Items| items.source_buckets().map(|all| all.names().to_vec());
    assert_eq!(buckets(&items), Some(vec!["from".into()]));
    let (state, _) = items.state(0, "/to/d/from/a/b", false).unwrap();
    assert_eq!((state.offset, state.size), (42, 7));
    // The place of a new object is no part of its name.
    config["storage"] = json!({"driver":{"type":"s3"},"object":{"versioning":true}});
    let items = ItemPlan::parse(&config, "CREATE").unwrap().open().unwrap();
    assert_eq!(source(&items, 1, false), pair("/from/c", "v"));
    assert_eq!(item(&items, 1).0, "/to/d/c");
    // Without the path, the load gives its own data to objects with these names.
    config["item"]["input"]["path"] = json!("");
    let plan = ItemPlan::parse(&config, "CREATE").unwrap();
    assert!(plan.copies_to().is_none());
    let items = plan.open().unwrap();
    assert!(items.source_buckets().is_none() && row(&items, 0).ends_with(",2a,7,1/0\n"));
    config["item"]["input"]["path"] = json!("/from");
    let plan = ItemPlan::parse(&config, "READ").unwrap();
    assert!(plan.copies_to().is_none());

    let input = Input::new(b"/d/x,0,7,0/0\ny,0,4,0/0\n");
    let mut config = input.config();
    config["item"]["input"]["path"] = json!("/d");
    config["item"]["output"]["path"] = json!("new/");
    let items = Items::from_config(&config, "CREATE").unwrap();
    let mut path = String::new();
    let places = [0, 1].map(|index| {
        items.local_path(index, &mut path).unwrap();
        (path.clone(), source(&items, index, true).0)
    });
    let expected = [("new/d/x", "/d/x"), ("new/y", "/d/y")];
    assert_eq!(places, expected.map(|(a, b)| (a.to_owned(), b.to_owned())));
    // However many slashes a directory has, a name below it has all of it.
    for (input, output, place) in [("//d/", "/d//", "/d/x"), ("/d", "/d/x", "/d/x/d/x")] {
        config["item"]["input"]["path"] = json!(input);
        config["item"]["output"]["path"] = json!(output);
        let items = Items::from_config(&config, "CREATE").unwrap();
        items.local_path(0, &mut path).unwrap();
        assert_eq!((&*path, &*source(&items, 0, true).0), (place, "/d/x"));
    }

    let input = Input::new(b"bucket,key,size,version_id\nb,k/l,9,w\n");
    let mut config = input.config();
    config["item"]["input"]["path"] = json!("/other");
    config["item"]["output"]["path"] = json!("/to");
    let items = Items::from_config(&config, "CREATE").unwrap();
    // The size of the record is that of its version.
    assert_eq!(source(&items, 0, false), pair("/b/k/l", "w"));
    assert_eq!(item(&items, 0), ("/to/k/l".into(), 9));
    assert_eq!(buckets(&items), Some(vec!["b".into()]));
}

#[test]
fn somebody_finds_the_objects_of_a_path_first() {
    let config = json!({"item":{"input":{"path":"/b"},"naming":{"prefix":"x"}}});
    let mut plan = ItemPlan::parse(&config, "READ").unwrap();
    let search = plan.search().unwrap();
    assert_eq!((search.path(), search.prefix()), ("/b", "x"));
    assert!(plan.has_inventory());
    let mut list = tempfile::tempfile().unwrap();
    list.write_all(b"/b/x1,1,7,0/0\n/b/x2,2,8,0/0\n").unwrap();
    plan.found(list, &|| false).unwrap();
    assert!(plan.search().is_none());
    let items = plan.open().unwrap();
    assert_eq!(
        (items.len(), item(&items, 1)),
        (Some(2), ("/b/x2".into(), 8))
    );
    let plan = ItemPlan::parse(&config, "READ").unwrap();
    assert!(matches!(plan.open(), Err(ItemError::Configuration(_))));
}

#[test]
fn fixed_sizes_reject_truncation_to_zero_and_overflow() {
    for bad in ["0.1B", "8EiB", "1.2.3B", "-1k", "1 KiB"] {
        let config = json!({"item":{"data":{"size":bad}}});
        assert!(Items::from_config(&config, "READ").is_err(), "{bad}");
    }
    let config = json!({"item":{"data":{"size":"1.1KiB"}}});
    assert_eq!(Items::from_config(&config, "READ").unwrap().size(), 1126);
    let config = json!({"item":{"data":{"size":"0"}}});
    assert_eq!(Items::from_config(&config, "READ").unwrap().size(), 0);
    let config = json!({"item":{"data":{"input":{"layer":{"size":"0.1B"}}}}});
    assert!(Items::from_config(&config, "CREATE").is_err());
}

#[test]
fn a_listing_has_a_bucket_and_no_items_yet() {
    let plan = |item: Value| ItemPlan::listing(&json!({ "item": item }));
    for (bucket, prefix, expected) in [
        ("/bucket", json!("a/b"), "a/b"),
        ("bucket/", json!("/a"), "a"),
        ("/bucket", json!("//a"), "/a"),
        ("/bucket", json!("/"), ""),
        ("/bucket", Value::Null, ""),
        // Only after a slash does it name the bucket.
        ("bucket", json!("/bucket/a/"), "a/"),
        ("/bucket", json!("/bucket//a"), "/a"),
        ("/bucket/", json!("/bucket"), ""),
        ("/bucket", json!("bucket/a"), "bucket/a"),
        ("/bucket", json!("/buckets/a"), "buckets/a"),
    ] {
        let item = json!({"type":"path","input":{"path":bucket},"naming":{"prefix":prefix}});
        let items = plan(item).unwrap().open().unwrap();
        assert_eq!(items.listed(), Some(("/bucket", expected)));
        assert_eq!((items.len(), items.sizes().items), (None, 0));
        let mut path = String::new();
        items.path(3, &mut path).unwrap();
        assert_eq!(path, format!("/bucket/{expected}"));
    }
    for item in [
        json!({"type":"data","input":{"path":"/bucket"}}),
        json!({"type":"path","input":{"path":"/bucket","file":"items.csv"}}),
        json!({"type":"path","input":{"path":"/bucket/a"}}),
        json!({"type":"path","input":{"path":"/"}}),
        json!({"type":"path"}),
    ] {
        assert!(plan(item.clone()).is_err(), "{item}");
    }
}

#[test]
fn an_update_is_known_to_all_loads_that_share_the_object() {
    let input = Input::new(b"bucket/a,10,100,0/0\nbucket/b,20,7,2/03\nbucket/c,30,7,0/ff\n");
    let items = Items::from_config(&input.config(), "UPDATE").unwrap();
    let [first, second] = items.share(1, Told::STATES).try_into().ok().unwrap();
    assert!(first.state(2, "", false).is_err());
    let (old, stamp) = second.state(1, "", true).unwrap();
    assert_eq!(old.to_string(), "20,7,2/03");
    assert_eq!(stamp, Some(spt_data::fnv1a_64(b"bucket/b")));
    // The object has a third cell of four bytes, and the next one is appended.
    let change = old.draw(1, |_| 0).unwrap();
    let new = first.change(1, old, |state| state.after(&change));
    let new = first.change(1, old, |state| state.after(&new.overwrite(9)));
    assert_eq!(new.to_string(), "20,9,2/07");
    assert_eq!(second.state(1, "", false).unwrap().0, new);
    assert_eq!(item(&second, 1), ("/bucket/b".to_owned(), 9));
    assert_eq!(row(&second, 1), "bucket/b,20,9,2/07\n");
    assert_eq!(row(&second, 0), "bucket/a,10,100,0/0\n");
    // What a file really has comes from a read.
    first.set_size(0, 0, 50);
    assert_eq!(row(&second, 0), "bucket/a,10,50,0/0\n");
    second.forget(1);
    assert_eq!(row(&first, 1), "bucket/b,20,7,2/03\n");
}

/// Each use of a text has the next number in the place of `#{n}`.
fn counted(text: &str) -> Result<spt_data::Text, String> {
    let (before, after) = text.split_once("#{n}").ok_or("no number")?;
    let (before, after) = (before.to_owned(), after.to_owned());
    let n = std::sync::atomic::AtomicU64::new(0);
    Ok(Box::new(move || {
        let n = n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if n == 5 {
            return Err("nothing".into());
        }
        Ok(format!("{before}{n}{after}"))
    }))
}

#[test]
fn new_objects_have_texts_of_their_own() {
    let config = |path: &str, prefix: &str| {
        json!({"item":{"output":{"path":path},"naming":{"type":"serial","prefix":prefix},"data":{"size":"7"}},
            "storage":{"driver":{"type":"s3"}}})
    };
    let open = |path, prefix, listed| {
        let mut plan = ItemPlan::parse(&config(path, prefix), "CREATE").unwrap();
        assert!(plan.is_evaluated() && plan.longest_path(None).is_none());
        let mut bucket = String::new();
        plan.preview_path(None, &mut bucket).unwrap();
        assert_eq!(bucket, "/b/");
        assert_eq!(plan.buckets().names(), ["b"]);
        plan.evaluate(counted).unwrap();
        if listed {
            plan.will_be_listed();
        }
        plan.open().unwrap()
    };
    // Nobody keeps what nobody asks for again.
    let items = open("/b/#{n}/x", "p", false);
    assert_eq!(item(&items, 0), ("/b/0/x/p1".into(), 7));
    assert_eq!(item(&items, 0).0, "/b/1/x/p1");
    let mut out = vec![];
    items.write_row(&mut out, 0, "/b/1/x/p1", 7).unwrap();
    assert_eq!(out, b"/b/1/x/p1,1,7,0/0\n");
    assert_eq!(items.len(), None);
    assert!(items.is_generated() && !items.keep_places());
    // The loads of a step share the names, until nobody uses them any more.
    let mut views = open("/b/", "#{n}/", false).share(1, Told::VERSIONS);
    for (view, row, path) in [
        (0, 0, "/b/0/1"),
        (0, 1, "/b/1/2"),
        (1, 0, "/b/0/1"),
        (1, 1, "/b/1/2"),
    ] {
        assert_eq!(item(&views[view], row).0, path);
    }
    // So do the attempts of one operation.
    let mut items = open("/b/", "#{n}/", false);
    items.hold();
    assert_eq!(item(&items, 0).0, "/b/0/1");
    assert_eq!(item(&items, 1).0, "/b/1/2");
    assert_eq!(item(&items, 0).0, "/b/0/1");
    items.release(0);
    assert_eq!(item(&items, 0).0, "/b/2/1");
    views[1].end(false);
    views[1].forget_name(0);
    assert_eq!(item(&views[1], 1).0, "/b/1/2");
    assert_eq!(item(&views[1], 0).0, "/b/2/1");
    // A prefix can also have the bucket.
    assert_eq!(item(&open("", "b/#{n},", false), 0).0, "/b/0,1");
    let items = open("/", "/b/#{n},", true);
    let mut path = String::new();
    let refused = items.path(0, &mut path).unwrap_err();
    assert!(refused.contains("gave a name with a comma"), "{refused}");
    let items = open("/b/#{n}", "", false);
    (0..5).for_each(|i| drop(item(&items, i)));
    assert_eq!(
        items.path(5, &mut path),
        Err("nothing in item.output.path".into())
    );
    // A file goes where the text says.
    let mut local = config("#{n}", "x");
    local["storage"]["driver"]["type"] = json!("fs");
    let mut plan = ItemPlan::parse(&local, "CREATE").unwrap();
    plan.evaluate(counted).unwrap();
    // A later load with another driver finds the same object in its own way.
    let views = plan.open().unwrap().share(1, Told::SIZES);
    for _ in 0..2 {
        views[0].local_path(3, &mut path).unwrap();
        assert_eq!(path, "0/x4");
        views[1].path(3, &mut path).unwrap();
        assert_eq!(path, "/0/x4");
    }

    let refused = |path, prefix, op, more: serde_json::Value| {
        let mut config = config(path, prefix);
        for (place, value) in more.as_object().unwrap() {
            let parts = place
                .split('.')
                .fold(&mut config, |value, part| &mut value[part]);
            *parts = value.clone();
        }
        let plan = ItemPlan::parse(&config, op).and_then(ItemPlan::open);
        plan.err()
            .map(|error| error.to_string())
            .unwrap_or_default()
    };
    let none = || json!({});
    for (error, text) in [
        (
            refused("/b#{n}/x", "", "CREATE", none()),
            "the bucket in item.output.path cannot be",
        ),
        (
            refused("/", "b#{n}/x", "CREATE", none()),
            "the bucket in item.naming.prefix cannot be",
        ),
        (
            refused("/b/${n}", "", "CREATE", none()),
            "nobody can evaluate",
        ),
        (
            refused("/b/${n}", "", "CREATE", json!({"item.input.file":"x"})),
            "only have expressions such as ${...} or #{...} for objects with new names",
        ),
        (
            refused("/b/${n}", "", "CREATE", json!({"item.input.path":"/a"})),
            "for objects with new names",
        ),
        (
            refused(
                "/b/${n}",
                "",
                "CREATE",
                json!({"storage.targetBucket":{"count":2}}),
            ),
            "need a single target bucket",
        ),
        (
            refused("/b/${n}", "#{n}", "READ", json!({"item.input.path":"/a"})),
            "if it chooses the objects",
        ),
    ] {
        assert!(error.contains(text), "{text}: {error}");
    }
    let plan = ItemPlan::parse(&config("/b/${n}", ""), "READ").unwrap();
    assert!(!plan.is_evaluated());
}

#[test]
fn a_changed_object_is_in_its_list_once() {
    let manifest = |rows: &str| format!("bucket,key,size,version_id\n{rows}");
    // Each name leads to where an operation goes.
    for (driver, op, path, list, refused) in [
        (
            "s3",
            "UPDATE",
            "",
            "/b/x,0,9,0/0\n/b/y,0,9,0/0\n".into(),
            false,
        ),
        (
            "s3",
            "UPDATE",
            "",
            "/b/x,0,9,0/0\n/b/x,1,9,0/0\n".into(),
            true,
        ),
        (
            "s3",
            "UPDATE",
            "",
            "/b/x,0,9,0/0\n/b/x~v,1,9,0/0\n".into(),
            true,
        ),
        (
            "s3",
            "UPDATE",
            "",
            "/b/x,0,9,0/0\n/b/./x,1,9,0/0\n".into(),
            false,
        ),
        (
            "s3",
            "UPDATE",
            "/b",
            "x,0,9,0/0\n/b/x,1,9,0/0\n".into(),
            true,
        ),
        (
            "s3",
            "UPDATE",
            "/b/d",
            "~v,0,9,0/0\n~w,1,9,0/0\n".into(),
            false,
        ),
        (
            "s3",
            "UPDATE",
            "/b/d",
            "~v,0,9,0/0\n/b/d/~v~w,1,9,0/0\n".into(),
            true,
        ),
        ("s3", "UPDATE", "", manifest("aa,x,9,\nbb,x,9,\n"), false),
        ("s3", "UPDATE", "", manifest("aa,x,9,1\naa,x,9,2\n"), true),
        ("s3", "CREATE", "/b", manifest("aa,x,9,\nbb,x,9,\n"), true),
        ("s3", "CREATE", "/b", manifest("aa,x,9,\nbb,y,9,\n"), false),
        (
            "fs",
            "UPDATE",
            "",
            "/d/x,0,9,0/0\n/d/./x,1,9,0/0\n".into(),
            true,
        ),
        (
            "fs",
            "UPDATE",
            "",
            "/d/x,0,9,0/0\n//d//x,1,9,0/0\n".into(),
            true,
        ),
        (
            "fs",
            "UPDATE",
            "",
            "d/x,0,9,0/0\n/d/x,1,9,0/0\n".into(),
            false,
        ),
        (
            "fs",
            "CREATE",
            "d",
            "d/x,0,9,0/0\n/d/x,1,9,0/0\n".into(),
            false,
        ),
        ("fs", "CREATE", "d", "d/x,0,9,0/0\nx,1,9,0/0\n".into(), true),
        ("fs", "CREATE", "/d", manifest("aa,x,9,\nbb,x,9,\n"), true),
    ] {
        let input = Input::new(list.as_bytes());
        let place = if op == "CREATE" { "output" } else { "input" };
        let mut config = json!({"item":{"input":{"file":input.0}},
            "storage":{"driver":{"type":driver},"object":{"versioning":driver == "s3"}}});
        config["item"][place]["path"] = path.into();
        let mut plan = ItemPlan::parse(&config, op).unwrap();
        plan.changed_once(driver == "fs");
        let opened = plan.open();
        let case = format!("{driver} {op} {path:?} {list}");
        match opened {
            Err(reason) => {
                let text = reason.to_string();
                assert!(refused && text.contains("in several rows"), "{case}{text}");
            }
            Ok(_) => assert!(!refused, "{case}"),
        }
        assert!(
            ItemPlan::parse(&config, op).unwrap().open().is_ok(),
            "{case}"
        );
    }
    // A list can lead to different files and to one object elsewhere, and the
    // other way round.
    for (list, elsewhere, local) in [
        ("b/x,0,9,0/0\n/b/x,1,9,0/0\n", true, false),
        ("/b/x,0,9,0/0\n/b/./x,1,9,0/0\n", false, true),
    ] {
        let input = Input::new(list.as_bytes());
        for driver in ["s3", "fs"] {
            let config =
                json!({"item":{"input":{"file":input.0}},"storage":{"driver":{"type":driver}}});
            for (files, refused) in [(false, elsewhere), (true, local)] {
                let mut plan = ItemPlan::parse(&config, "READ").unwrap();
                plan.changed_once(files);
                assert_eq!(plan.open().is_err(), refused, "{driver} {list}{files}");
            }
        }
    }
}

#[test]
fn no_copy_takes_the_place_of_another_object() {
    let manifest = |rows: &str| format!("bucket,key,size,version_id\n{rows}");
    let (name, source) = (
        Some("would have the same name"),
        Some("would replace another"),
    );
    let nested = "a,0,3,0/0\nsub/a,1,3,0/0\n";
    for (driver, versions, from, into, list, refused) in [
        ("s3", false, "/b", "/c", nested.into(), None),
        ("s3", false, "/b", "/b/sub", nested.into(), source),
        ("s3", true, "/b", "/b/sub", nested.into(), source),
        // The older version stays.
        (
            "s3",
            true,
            "/b",
            "/b/sub",
            nested.replace("sub/a", "sub/a~v"),
            None,
        ),
        ("s3", false, "b", "b/sub", nested.into(), source),
        // An earlier run has made the second one, which is no longer copied.
        (
            "s3",
            false,
            "/b",
            "/b/c",
            "/b/a,0,3,0/0\n/b/c/b/a,1,3,0/0\n".into(),
            None,
        ),
        // Two copies of one object.
        (
            "s3",
            false,
            "/b",
            "/c",
            "a,0,3,0/0\n/b/a,1,3,0/0\n".into(),
            None,
        ),
        // The same one twice.
        ("s3", false, "/b", "/c", "a,0,3,0/0\n".repeat(2), None),
        (
            "s3",
            false,
            "/b",
            "/c",
            "a,0,3,0/0\n/c/a,1,3,0/0\n".into(),
            name,
        ),
        (
            "s3",
            false,
            "/b",
            "/c",
            manifest("aa,x,9,\nbb,y,9,\n"),
            None,
        ),
        (
            "s3",
            false,
            "/b",
            "/c",
            manifest("aa,x,9,\nbb,x,9,\n"),
            name,
        ),
        (
            "s3",
            false,
            "/b",
            "/c",
            manifest("aa,x,9,1\naa,x,9,2\n"),
            name,
        ),
        // The bucket may not keep them.
        (
            "s3",
            true,
            "/b",
            "/c",
            manifest("aa,x,9,1\naa,x,9,2\n"),
            name,
        ),
        (
            "s3",
            true,
            "/b",
            "/c",
            "a~1,0,3,0/0\na~2,1,3,0/0\n".into(),
            name,
        ),
        // Of these two, only one can be right.
        (
            "fs",
            false,
            "/d",
            "/e",
            "a,0,3,0/0\na,0,6,0/0\n".into(),
            name,
        ),
        // A new object replaces the one without a version, whose name this is.
        (
            "s3",
            false,
            "/b",
            "/b/sub",
            manifest("b,a,3,\nb,sub/a,6,null\n"),
            source,
        ),
        (
            "s3",
            false,
            "/b",
            "/b/sub",
            manifest("b,a,3,\nb,sub/a,6,v\n"),
            None,
        ),
        ("fs", false, "/d", "/e", nested.into(), None),
        ("fs", false, "/d", "/d/sub", nested.into(), source),
        ("fs", false, "/d", "//d/./sub/", nested.into(), source),
        (
            "fs",
            false,
            "/d/.",
            "/d/sub",
            "/d/a,0,3,0/0\n/d/sub/a,1,3,0/0\n".into(),
            None,
        ),
        (
            "fs",
            false,
            "/d",
            "/d/.",
            "/d/a,0,3,0/0\n/d/b,1,3,0/0\n".into(),
            None,
        ),
        (
            "fs",
            false,
            "/d",
            "/e",
            manifest("aa,x,9,\nbb,x,9,\n"),
            name,
        ),
    ] {
        let input = Input::new(list.as_bytes());
        let config = json!({"item":{"input":{"file":input.0,"path":from},"output":{"path":into}},
            "storage":{"driver":{"type":driver},"object":{"versioning":versions}}});
        let case = format!("{driver} {versions} {from} {into} {list}");
        let mut plan = ItemPlan::parse(&config, "CREATE").unwrap();
        plan.copied(driver == "fs");
        match (plan.open(), refused) {
            (Ok(_), None) => {}
            (Err(reason), Some(text)) => {
                assert!(reason.to_string().contains(text), "{case}{reason}");
            }
            (opened, _) => panic!("{case}{:?}", opened.err().map(|e| e.to_string())),
        }
        // If the step also changes the copies, each of them has one row.
        let mut plan = ItemPlan::parse(&config, "CREATE").unwrap();
        plan.copied(driver == "fs");
        plan.changed_once(driver == "fs");
        let twice = case.contains("a,0,3,0/0\na,0,3,0/0\n");
        assert_eq!(plan.open().is_ok(), refused.is_none() && !twice, "{case}");
        // New objects with these names have no sources.
        let mut plan = json!(config);
        plan["item"]["input"]["path"] = json!("");
        let mut plan = ItemPlan::parse(&plan, "CREATE").unwrap();
        plan.copied(driver == "fs");
        assert!(plan.open().is_ok(), "{case}");
    }
}

#[test]
fn paths_of_files_have_several_texts() {
    for (name, path, inside) in [
        ("/a/b", "/a", true),
        ("/a/b", "//a/./", true),
        ("/./a//b", "/a/b", true),
        ("/ab", "/a", false),
        ("/a", "/a/b", false),
        ("/a", "/", true),
        ("a/b", "a//", true),
        ("a", "/", false),
        ("/a", "a", false),
        // These are two directories if the first one is part of a name.
        ("a/b", "./a", false),
        ("./a/b", "./a", true),
    ] {
        assert_eq!(spt_data::is_in(name, path), inside, "{name} {path}");
    }
}

#[test]
fn a_changing_prefix_needs_an_end() {
    let open = |prefix: &str, radix: u32, shards: u32| {
        let naming = json!({"type":"serial","radix":radix,"shards":shards,"prefix":prefix});
        let plan = ItemPlan::parse(&json!({"item":{"naming":naming}}), "CREATE").unwrap();
        plan.names().unwrap().are_open()
    };
    for (prefix, radix, expected) in [
        ("${1}", 36, true),
        ("a-${1}%{2}", 10, true),
        ("a-#{1}b2", 36, true),
        // No decimal number has this letter.
        ("#{1}b2", 10, false),
        ("#{1}B", 36, false),
        ("${1}-2", 36, false),
        ("${1}/", 36, false),
        // An expression ends at the first brace.
        ("{${1}%{0}}", 36, false),
        ("#{1}}7", 36, false),
        ("a${1}-${1}", 36, true),
        ("", 36, false),
        ("12", 36, false),
    ] {
        assert_eq!(open(prefix, radix, 0), expected, "{prefix}");
        assert!(!open(prefix, radix, 3), "{prefix}");
    }
    // Other operations take it as it is.
    let plan = json!({"item":{"naming":{"type":"serial","prefix":"/b/${1}"}}});
    let plan = ItemPlan::parse(&plan, "UPDATE").unwrap();
    assert!(!plan.names().unwrap().are_open());
}

#[test]
fn generated_names_can_repeat() {
    let plan = |kind: &str, seed: i64, step: i64, radix: u32, length: u32| {
        let naming = json!({"type":kind,"seed":seed,"step":step,"radix":radix,"length":length,"prefix":"/b/"});
        ItemPlan::parse(&json!({"item":{"naming":naming}}), "UPDATE").unwrap()
    };
    let repeat = |all: &[(&ItemPlan, Option<u64>)]| {
        let names = all.iter().map(|(plan, n)| (plan.names().unwrap(), *n));
        spt_data::repeat_names(&names.collect::<Vec<_>>())
    };
    for (seed, step, radix, length, most) in [
        (0, 1, 2, 1, 2),
        (0, 1, 10, 3, 1000),
        (7, 15, 10, 3, 200),
        (5, 1000, 10, 3, 1),
        (0, 0, 36, 12, 1),
        (3, 36, 36, 9, 36u64.pow(8)),
        // Smaller ones come until the sequence passes zero.
        (20, -5, 36, 2, 4),
        (21, -5, 36, 2, 5),
        (1 << 20, -1, 10, 7, 1 << 20),
        // Java has no larger numbers.
        (1, 1, 36, 40, i64::MAX as u64),
    ] {
        let one = plan("serial", seed, step, radix, length);
        assert!(
            !repeat(&[(&one, Some(most))]),
            "{seed} {step} {radix} {length}"
        );
        assert!(
            repeat(&[(&one, Some(most + 1))]),
            "{seed} {step} {radix} {length}"
        );
    }
    assert!(!repeat(&[(&plan("serial", 0, 1, 36, 12), None)]));
    assert!(!repeat(&[(
        &plan("serial", 0, 1000, 36, 40),
        Some(1 << 40)
    )]));
    // There is no larger number than the last one.
    for (step, left, most) in [(4, 5, 2), (1_000_000, 1 << 45, 35_184_373)] {
        let one = plan("serial", i64::MAX - left, step, 10, 19);
        assert!(!repeat(&[(&one, Some(most - 1))]), "{step}");
        assert!(repeat(&[(&one, Some(most + 1))]), "{step}");
        assert!(repeat(&[(&one, None)]), "{step}");
    }
    assert!(repeat(&[(&plan("serial", 0, 1, 36, 5), None)]));
    assert!(!repeat(&[(&plan("random", 5, 1, 36, 12), None)]));
    assert!(repeat(&[(&plan("random", 5, 1, 10, 2), Some(101))]));
    // Two workers, which have every second name, or the same ones.
    let [a, b] = [0, 1].map(|seed| plan("serial", seed, 2, 10, 2));
    assert!(!repeat(&[(&a, Some(50)), (&b, Some(50))]));
    assert!(repeat(&[(&a, Some(51)), (&b, Some(49))]));
    let [a, b] = [5, 6].map(|seed| plan("random", seed, 1, 36, 12));
    assert!(!repeat(&[(&a, Some(1000)), (&b, Some(1000))]));
    assert!(repeat(&[(&a, Some(1)), (&a, Some(1))]));
    // This seed starts below zero, so the first one gets to where the second
    // one started.
    let [a, b] = [-9, -5].map(|seed| plan("serial", seed, 8, 19, 5));
    assert!(!repeat(&[(&a, Some(619_025)), (&b, Some(619_026))]));
    assert!(repeat(&[(&a, Some(619_026)), (&b, Some(619_026))]));
    // Who has no fixed seed draws one only once.
    let naming = json!({"type":"random","seed":null,"length":1,"radix":3,"prefix":"/b/"});
    for _ in 0..50 {
        let plan = ItemPlan::parse(&json!({"item":{"naming":naming}}), "UPDATE").unwrap();
        let found = repeat(&[(&plan, Some(2))]);
        let items = plan.open().unwrap();
        let [mut one, mut two] = [String::new(), String::new()];
        items.path(0, &mut one).unwrap();
        items.path(1, &mut two).unwrap();
        assert_eq!(found, one == two, "{one} {two}");
    }
}

/// Compare the answers with the names themselves, for many short sequences.
#[test]
fn repeated_names_are_found_exactly() {
    // The last ones are close to the largest number.
    for (radix, length, from) in [
        (2, 1, 0),
        (2, 3, 0),
        (3, 2, 0),
        (10, 1, 0),
        (7, 0, 0),
        (10, 19, i64::MAX - 40),
        (36, 13, i64::MAX - 17),
    ] {
        let modulus = i64::from(radix) * i64::from(length.min(3)) + 3;
        for (step, apart) in (-modulus..=modulus).flat_map(|step| [(step, 1), (step, 3)]) {
            let plans = [-4i64, 0, 5].map(|seed| {
                let naming = json!({"type":"serial","seed":from + seed * apart,"step":step,"radix":radix,"length":length,"prefix":"/b/"});
                ItemPlan::parse(&json!({"item":{"naming":naming}}), "UPDATE").unwrap()
            });
            let all = plans.map(|plan| {
                let names = plan.names().unwrap();
                let items = plan.open().unwrap();
                let paths = (0..9).map(move |i| {
                    let mut path = String::new();
                    items.path(i, &mut path).unwrap();
                    path
                });
                (names, paths.collect::<Vec<_>>())
            });
            for counts in (0..1000).map(|n| [n % 10, n / 10 % 10, n / 100]) {
                let loads = all
                    .iter()
                    .zip(counts)
                    .map(|((names, _), n)| (*names, Some(n as u64)));
                let paths = all
                    .iter()
                    .zip(counts)
                    .flat_map(|((_, paths), n)| &paths[..n]);
                let found = spt_data::repeat_names(&loads.collect::<Vec<_>>());
                let once: std::collections::HashSet<_> = paths.collect();
                let wanted = once.len() < counts.iter().sum();
                assert_eq!(
                    found,
                    wanted,
                    "{radix}^{length} {step} {apart} {counts:?} {all:?}",
                    all = all.each_ref().map(|(_, paths)| paths)
                );
            }
        }
    }
}

#[test]
fn the_data_can_be_that_of_a_file() {
    let data = Input::new(b"0123456789ABCDEF");
    let config = |layer: usize| {
        json!({"item": {
            "output": {"path": "/bucket"},
            "naming": {"type": "serial", "seed": 2, "radix": 10},
            "data": {"size": 30, "input": {"file": data.path(), "layer": {"size": layer}}},
        }})
    };
    let payload = |layer| {
        let items = Items::from_config(&config(layer), "CREATE").unwrap();
        let mut scratch = Vec::new();
        let bytes = items.payload(0, "/bucket/3", &mut scratch).unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    };
    assert_eq!(payload(10), "345678901234567890123456789012");
    // The layer repeats a file that is too short.
    assert_eq!(payload(20), "3456789ABCDEF01230123456789ABC");
    let mut wrong = config(10);
    wrong["item"]["data"]["dedupable"] = json!(false);
    assert!(Items::prepare(&wrong, "CREATE").is_err());
    let empty = Input::new(b"");
    for file in [empty.path(), "/", "/nowhere/to/be/found"] {
        let mut config = config(10);
        config["item"]["data"]["input"]["file"] = json!(file);
        let error = Items::prepare(&config, "CREATE").err().unwrap();
        assert!(matches!(error, ItemError::Inventory(_)), "{file}: {error}");
    }
}
