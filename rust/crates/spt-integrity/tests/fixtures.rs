//! The files under testdata/integrity are shared with Go and Java.
use base64::{Engine, prelude::BASE64_STANDARD};
use serde::Deserialize;
use spt_integrity::{
    Completion, Counts, Error, HEADER, Producer, Proven, Record, publish::Staged, sort, subtract,
    validate, write_record,
};
use std::{
    fs::{self, File},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};

const RUN: i64 = 1722369600000;
const LIST: &str = "mt-001-20260730.120000.000-list";

fn shared(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../testdata/integrity")
        .join(path)
}

#[derive(Deserialize)]
struct Case {
    name: String,
    #[serde(default)]
    fields: Vec<String>,
    accept: Option<bool>,
    base64: String,
}

fn cases(file: &str) -> Vec<Case> {
    let cases: Vec<Case> =
        serde_json::from_slice(&fs::read(shared("canonical-v1").join(file)).unwrap()).unwrap();
    assert!(cases.len() > 10);
    cases
}

#[test]
fn canonical_manifests() {
    for case in cases("cases.json")
        .into_iter()
        .chain(cases("writer-cases.json"))
    {
        let bytes = BASE64_STANDARD.decode(&case.base64).unwrap();
        let result = validate(&*bytes);
        assert_eq!(
            result.is_ok(),
            case.accept.unwrap_or(true),
            "{}: {result:?}",
            case.name
        );
        if !case.fields.is_empty() {
            let mut out = Vec::new();
            write_record(&mut out, HEADER);
            write_record(&mut out, case.fields.iter().map(String::as_str));
            assert_eq!(out, bytes, "{}", case.name);
        }
    }
}

#[test]
fn completion_records() {
    for (dir, rows) in [("empty", 0), ("nonempty", 1)] {
        let manifest = shared("completion-v1").join(dir).join("verify-input.csv");
        let read = Completion::verify(&manifest, RUN, Producer::EngineStep, LIST).unwrap();
        assert_eq!(read.counts(), Counts::all(rows));
        for (run, kind, id) in [
            (RUN + 1, Producer::EngineStep, LIST),
            (RUN, Producer::CliStager, LIST),
            (RUN, Producer::EngineStep, "other"),
            (0, Producer::EngineStep, LIST),
        ] {
            assert!(Completion::verify(&manifest, run, kind, id).is_err());
        }
    }
    for entry in fs::read_dir(shared("completion-v1/markers")).unwrap() {
        let path = entry.unwrap().path();
        let valid = path.file_name().unwrap() == "valid-whitespace.json";
        assert_eq!(Completion::read(&path).is_ok(), valid, "{path:?}");
    }
}

#[test]
fn a_changed_manifest_invalidates_its_record() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("written.csv");
    fs::copy(shared("completion-v1/nonempty/verify-input.csv"), &manifest).unwrap();
    let found = validate(File::open(&manifest).unwrap()).unwrap();
    let new = |counts| {
        let (path, kind) = (&manifest, Producer::EngineStep);
        Completion::new(path, &found, RUN, kind, "create", counts)
    };
    assert!(new(Counts::all(2)).is_err());
    let counts = Counts {
        source: 5,
        unique: 3,
        selected: 1,
        delete_markers: 2,
    };
    let record = new(counts).unwrap();
    record.publish(&manifest).unwrap();
    assert!(record.publish(&manifest).is_err());
    let path = Completion::path(&manifest);
    assert_eq!(path, dir.path().join("written.complete.json"));
    let verify = || Completion::verify(&manifest, RUN, Producer::EngineStep, "create");
    assert_eq!(verify().unwrap(), record);
    assert_eq!(verify().unwrap().counts(), counts);
    // Only the first version has no count of delete markers.
    let text = fs::read_to_string(&path).unwrap();
    let count = "\"excluded_delete_marker_count\": 2";
    assert!(text.contains(count));
    for other in [
        text.replace(": 2,\n  \"manifest", ": null,\n  \"manifest"),
        {
            let line = format!("  {count},\n");
            assert!(text.contains(&line));
            text.replace(&line, "")
        },
    ] {
        assert_ne!(other, text);
        fs::write(&path, other).unwrap();
        let error = verify().unwrap_err().to_string();
        assert!(error.contains("inconsistent counts"), "{error}");
    }
    fs::write(&path, &text).unwrap();
    assert!(verify().is_ok());
    fs::write(&manifest, "bucket,key,size,version_id\nb,k,2,\n").unwrap();
    assert!(verify().is_err());
    // A record that fits is not the one that was published.
    let kind = Producer::EngineStep;
    let found = validate(File::open(&manifest).unwrap()).unwrap();
    let other = Completion::new(&manifest, &found, RUN, kind, "create", counts).unwrap();
    fs::write(&path, serde_json::to_vec(&other).unwrap()).unwrap();
    let error = verify().unwrap_err().to_string();
    assert!(error.contains("was replaced"), "{error}");
    // Whatever its path looks like, and whichever steps were in between.
    let kept = dir.path().join("kept");
    fs::create_dir(&kept).unwrap();
    let source = kept.join("written.csv");
    fs::copy(&manifest, &source).unwrap();
    let foreign = Completion::new(&source, &found, RUN + 1, kind, "create", counts).unwrap();
    foreign.publish(&source).unwrap();
    let paths = vec![manifest.clone(), kept.join("../written.csv")];
    #[cfg(unix)]
    let link = |from: &Path, to: &Path| std::os::unix::fs::symlink(from, to).unwrap();
    #[cfg(unix)]
    let paths = {
        link(dir.path(), &kept.join("whole"));
        fs::create_dir(kept.join("files")).unwrap();
        for file in [&manifest, &path] {
            link(file, &kept.join("files").join(file.file_name().unwrap()));
        }
        // A directory that has moved since, with a link in its old place.
        let (run, moved) = (dir.path().join("run"), dir.path().join("moved"));
        fs::create_dir(&run).unwrap();
        let input = run.join("verify-input.csv");
        fs::copy(&manifest, &input).unwrap();
        let publish = Completion::new(&input, &found, RUN, kind, "create", counts).unwrap();
        publish.publish(&input).unwrap();
        fs::rename(&run, &moved).unwrap();
        link(&moved, &run);
        assert!(Completion::verify(&input, RUN, kind, "create").is_ok());
        let fits = Completion::new(&input, &found, RUN, kind, "create", Counts::all(1)).unwrap();
        fs::write(Completion::path(&input), serde_json::to_vec(&fits).unwrap()).unwrap();
        let names = ["whole/written.csv", "files/written.csv"].map(|name| kept.join(name));
        [
            paths,
            names.into(),
            vec![input, moved.join("verify-input.csv")],
        ]
        .concat()
    };
    for path in paths {
        let error = Completion::verify(&path, RUN, kind, "create").unwrap_err();
        assert!(
            error.to_string().contains("was replaced"),
            "{path:?} {error}"
        );
    }
    // Another process does not know that, nor does a later run.
    fs::remove_file(&path).unwrap();
    let later = Completion::new(&manifest, &found, RUN + 1, kind, "create", counts).unwrap();
    later.publish(&manifest).unwrap();
    fs::write(&path, serde_json::to_vec(&other).unwrap()).unwrap();
    assert!(verify().is_err());
    Completion::forget();
    assert_eq!(verify().unwrap(), other);
    fs::remove_dir_all(&kept).unwrap();
    #[cfg(unix)]
    {
        fs::remove_file(dir.path().join("run")).unwrap();
        fs::remove_dir_all(dir.path().join("moved")).unwrap();
    }
    let moved = dir.path().join("moved/written.csv");
    fs::create_dir(moved.parent().unwrap()).unwrap();
    fs::rename(&manifest, &moved).unwrap();
    fs::rename(&path, Completion::path(&moved)).unwrap();
    assert!(Completion::verify(&moved, RUN, kind, "create").is_ok());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

/// Reading it once would leave nothing for the next one.
#[cfg(unix)]
#[test]
fn a_pipe_is_no_completion_record() {
    let dir = tempfile::tempdir().unwrap();
    let source = shared("completion-v1/nonempty/verify-input.csv");
    let manifest = dir.path().join("verify-input.csv");
    fs::copy(&source, &manifest).unwrap();
    let (path, text) = (
        Completion::path(&manifest),
        fs::read(Completion::path(&source)).unwrap(),
    );
    let verify = || Completion::verify(&manifest, RUN, Producer::EngineStep, LIST);
    fs::write(&path, &text).unwrap();
    assert!(verify().is_ok());
    fs::remove_file(&path).unwrap();
    let made = std::process::Command::new("mkfifo").arg(&path).status();
    assert!(made.unwrap().success());
    // What was written stays there as long as somebody has the pipe open.
    let _kept = File::options().read(true).write(true).open(&path).unwrap();
    fs::write(&path, text).unwrap();
    let error = verify().unwrap_err().to_string();
    assert!(error.contains("not a regular file"), "{error}");
}

fn record(i: u64) -> Record {
    Record {
        bucket: format!("b{}", i % 3),
        key: format!("key, {i}"),
        size: i,
        version: String::new(),
    }
}

/// Permute 0..n without storing it.
fn shuffled(n: u64) -> impl Iterator<Item = u64> {
    (0..n).map(move |i| (i * 7919 + 13) % n)
}

#[test]
fn external_sort_removes_repeats_with_bounded_files() {
    let dir = tempfile::tempdir().unwrap();
    let go = AtomicBool::new(false);
    let n = 150_001;
    let mut input = shuffled(n).chain(shuffled(1000)).map(record);
    let (mut file, rows, unique) = sort(
        || Ok(input.next()),
        dir.path(),
        tempfile::tempfile().unwrap(),
        &go,
    )
    .unwrap();
    assert_eq!((rows, unique), (n + 1000, n));
    file.rewind().unwrap();
    assert_eq!(validate(&file).unwrap().rows, n);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

    let (_, rows, unique) = sort(|| Ok(None), dir.path(), Vec::new(), &go).unwrap();
    assert_eq!((rows, unique), (0, 0));

    // The same identity can also conflict across two sorted parts.
    let mut input = shuffled(n).map(record).chain([Record {
        size: 1,
        ..record(9)
    }]);
    let conflict = sort(|| Ok(input.next()), dir.path(), Vec::new(), &go);
    assert!(matches!(conflict, Err(Error::ConflictingSizes(r)) if r.key == "key, 9"));
    let stop = AtomicBool::new(true);
    let stopped = sort(|| Ok(Some(record(1))), dir.path(), Vec::new(), &stop);
    assert!(matches!(stopped, Err(Error::Cancelled)));
}

fn manifest(rows: impl IntoIterator<Item = Record>) -> Vec<u8> {
    let mut rows = rows.into_iter();
    sort(
        || Ok(rows.next()),
        &std::env::temp_dir(),
        Vec::new(),
        &AtomicBool::new(false),
    )
    .unwrap()
    .0
}

fn proven(manifest: &[u8]) -> Proven {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(manifest).unwrap();
    Proven::new(file, validate(manifest).unwrap())
}

#[test]
fn a_change_after_the_check_is_noticed() {
    let go = AtomicBool::new(false);
    let (all, some) = (0..9, [1, 3, 8]);
    let texts = [
        manifest(all.clone().map(record)),
        manifest(some.map(record)),
    ];
    let other = |i| Record {
        key: format!("KEY, {i}"),
        ..record(i)
    };
    // Same length, order and number of records.
    let changed = [
        manifest(all.map(|i| if i == 4 { other(i) } else { record(i) })),
        manifest(some.map(|i| if i == 3 { other(i) } else { record(i) })),
    ];
    for changes in [[false, false], [true, false], [false, true]] {
        let [input, verified] = [0, 1].map(|i| {
            assert_eq!(changed[i].len(), texts[i].len());
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(if changes[i] { &changed[i] } else { &texts[i] })
                .unwrap();
            Proven::new(file, validate(&*texts[i]).unwrap())
        });
        let result = subtract(&input, &verified, Vec::new(), &go);
        match changes {
            [false, false] => assert_eq!(result.unwrap().1, 6),
            [true, _] => assert_eq!(
                result.unwrap_err().to_string(),
                "a manifest changed after it was checked"
            ),
            // The other object is not in the input either.
            _ => assert!(result.is_err()),
        }
        let itself = subtract(&input, &input, Vec::new(), &go);
        assert_eq!(itself.is_err(), changes[0]);
    }
}

#[test]
fn remaining_is_the_exact_difference() {
    let go = AtomicBool::new(false);
    let input = manifest((0..100).map(record));
    let odd = manifest((0..100).filter(|i| i % 2 == 1).map(record));
    let even = manifest((0..100).filter(|i| i % 2 == 0).map(record));
    let run = |verified: &[u8]| subtract(&proven(&input), &proven(verified), Vec::new(), &go);
    assert_eq!(run(&odd).unwrap(), (even, 50));
    assert_eq!(run(&input).unwrap(), (manifest([]), 0));
    assert_eq!(run(&manifest([])).unwrap(), (input.clone(), 100));
    for foreign in [
        record(100),
        Record {
            size: 9,
            ..record(1)
        },
        Record {
            bucket: "a".into(),
            ..record(1)
        },
        Record {
            bucket: "z".into(),
            ..record(1)
        },
    ] {
        assert!(run(&manifest([foreign])).is_err());
    }
}

#[test]
fn publication_never_replaces_other_content() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("verified.csv");
    let staged = |text: &str| {
        let mut staged = Staged::new(dir.path()).unwrap();
        staged.file().write_all(text.as_bytes()).unwrap();
        staged
    };
    staged("one").create(&path).unwrap();
    assert!(staged("one").create(&path).is_err());
    staged("one").create_or_match(&path).unwrap();
    assert!(staged("two").create_or_match(&path).is_err());
    assert!(staged("longer").create_or_match(&path).is_err());
    let read = || {
        let mut text = String::new();
        fs::File::open(&path)
            .unwrap()
            .read_to_string(&mut text)
            .unwrap();
        text
    };
    assert_eq!(read(), "one");
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}
