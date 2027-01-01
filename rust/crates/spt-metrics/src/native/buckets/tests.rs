use super::super::{Contribution, FleetMetrics, FleetRows, Measurement, MetricsConfig};
use super::*;
use serde_json::{Value, json};

const STEP: &str = "s1";

fn config(names: &[&str], settings: Value) -> MetricsConfig {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    MetricsConfig::parse(&settings)
        .unwrap()
        .with_buckets(Some(names))
}

fn start(names: &[&str]) -> StepMetrics {
    config(names, quick()).start(STEP, OpType::Create, 4, 3)
}

/// The window opens with the first operation, and everything is long enough.
fn quick() -> Value {
    json!({"output": {"metrics": {
        "quantiles": [0.5],
        "steady": {"min": {"duration": 0, "turnovers": 0}},
    }}})
}

fn record(step: &StepMetrics, shard: usize, path: &str, bytes: u64, duration: u64) {
    let buckets = step.buckets().unwrap();
    let act = move |meters: &Meters, at| {
        meters.record(at, bytes > 0, bytes, duration, duration / 2);
    };
    act(step.meters(), shard);
    buckets.add(buckets.place(path), shard, act);
}

fn cells(line: &str) -> Vec<String> {
    let mut quoted = false;
    let cells = line.split(|c| {
        quoted ^= c == '"';
        c == ',' && !quoted
    });
    cells
        .map(|cell| cell.trim_matches('"').to_owned())
        .collect()
}

/// The cells of each row by the names of their columns.
fn rows(text: &str) -> Vec<HashMap<String, String>> {
    let mut lines = text.lines();
    let names = cells(lines.next().unwrap());
    lines
        .map(|line| {
            let cells = cells(line);
            assert_eq!(cells.len(), names.len(), "{line}");
            names.iter().cloned().zip(cells).collect()
        })
        .collect()
}

fn column(rows: &[HashMap<String, String>], name: &str) -> Vec<String> {
    rows.iter().map(|row| row[name].clone()).collect()
}

struct Written {
    total: Vec<HashMap<String, String>>,
    steady: Vec<HashMap<String, String>>,
    notes: Vec<(bool, String)>,
}

fn written(write: impl FnOnce(&Path) -> Result<Vec<BucketNotes>, &'static str>) -> Written {
    let dir = std::env::temp_dir().join(format!(
        "spt-buckets-{}-{:?}",
        std::process::id(),
        thread::current().id()
    ));
    fs::create_dir_all(&dir).unwrap();
    let [notes] = <[_; 1]>::try_from(write(&dir).unwrap()).unwrap();
    assert_eq!(notes.dir, dir);
    let read = |name| rows(&fs::read_to_string(dir.join(name)).unwrap());
    let written = Written {
        total: read(TOTAL),
        steady: read(STEADY),
        notes: notes.lines,
    };
    fs::remove_dir_all(&dir).unwrap();
    written
}

fn write(fleet: &FleetMetrics, sources: Vec<BucketSource<'_>>) -> Written {
    written(|dir| fleet.write_buckets(dir, &[], sources))
}

#[test]
fn the_first_part_of_a_path_is_its_bucket() {
    let members = Members::new(["b1", "b2", "a"].map(Into::into).into());
    for (path, place) in [
        ("/b1/x", 0),
        ("b2/x/b1", 1),
        ("/b2", 1),
        ("/a/", 2),
        ("/b3/b1", 3),
        ("/b11/x", 3),
        ("//b1/x", 3),
        ("", 3),
    ] {
        assert_eq!(members.place(path), place, "{path}");
    }
    assert_eq!(members.places(), 4);
}

#[test]
fn threads_share_the_meters_of_a_large_set() {
    assert_eq!(stripes(2, 1), 1);
    assert_eq!(stripes(3, 16), 16);
    assert!((2..64).contains(&stripes(100, 64)));
    assert_eq!(stripes(1001, 64), 1);
    let names: Vec<_> = (0..1000).map(|n| format!("b{n}")).collect();
    let config = MetricsConfig::parse(&quick()).unwrap();
    assert_eq!(config.bucket_memory(64), (0, 0));
    let (bytes, meters) = config.with_buckets(Some(names)).bucket_memory(64);
    assert_eq!((meters, bytes), (1001, 1001 * Shard::SIZE));
    let off = json!({"output": {"metrics": {"summary": {"persist": false}}}});
    assert_eq!(config_memory(off), (0, 0));
}

fn config_memory(settings: Value) -> (usize, usize) {
    config(&["a", "b"], settings).bucket_memory(1)
}

#[test]
fn a_window_that_opens_too_late_is_empty() {
    let meters = Meters::new(3);
    meters.record(1, true, 5, 10, 5);
    let start = Instant::now();
    let (send, receive) = mpsc::channel();
    thread::sleep(Duration::from_millis(2));
    let end = Instant::now();
    // The step is over before the first cut.
    send.send(End([end, end])).unwrap();
    for span in measure(&meters, 1, start, &receive).unwrap() {
        assert!(span.timings.iter().all(|bins| bins.0.is_empty()));
        assert_eq!((span.counts.success, span.length), (0, Duration::ZERO));
        assert_eq!(span.late, [end - start, Duration::ZERO]);
    }
}

#[test]
fn both_files_have_a_row_for_every_bucket() {
    let step = start(&["b,1", "b2"]);
    record(&step, 0, "/b,1/x", 1 << 20, 1000);
    // The window begins after this one.
    step.tick(1, 0);
    // Its cuts come a moment later.
    thread::sleep(Duration::from_millis(200));
    for shard in 0..3 {
        record(&step, shard, "/b2/x", 2 << 20, 3000);
    }
    record(&step, 1, "/b2/x", 0, 0);
    record(&step, 1, "/other/x", 5, 10);
    step.close_window("stop", 0);
    // It does not matter when the last cuts come.
    record(&step, 2, "/b2/x", 1 << 20, 1000);
    thread::sleep(Duration::from_millis(50));
    step.finish();
    let nodes = ["n1".to_owned()];
    let all = step.together();
    assert!(all.have_buckets());
    let write = |dir: &Path| all.write_buckets(dir, &[], &nodes, vec![BucketSource::Here]);
    let written = written(write);
    let (total, steady) = (&written.total, &written.steady);
    for rows in [total, steady] {
        assert_eq!(
            column(rows, "BucketKind"),
            ["member", "member", "catch-all"]
        );
        assert_eq!(column(rows, "Bucket"), ["b,1", "b2", ""]);
        assert_eq!(column(rows, "MemberIndex"), ["0", "1", ""]);
        assert_eq!(column(rows, "OpType"), ["CREATE"; 3]);
        assert_eq!(column(rows, "NodesExpected"), ["1"; 3]);
        assert_eq!(column(rows, "NodesReceived"), ["1"; 3]);
        assert_eq!(column(rows, "BucketData"), ["complete"; 3]);
    }
    assert_eq!(column(total, "CountSucc"), ["1", "4", "1"]);
    assert_eq!(column(total, "CountFail"), ["0", "1", "0"]);
    assert_eq!(column(total, "Size"), ["1048576", "7340032", "5"]);
    assert_eq!(
        column(total, "DurationSum[s]"),
        ["0.001", "0.01", "0.00001"]
    );
    assert_eq!(column(total, "DurationAvg[us]"), ["1000", "2500", "10"]);
    assert_eq!(column(total, "LatencyMax[us]"), ["500", "1500", "5"]);
    assert_eq!(column(total, "TtfbAvg[us]"), [""; 3]);
    let number = |row: &HashMap<String, String>, name: &str| row[name].parse::<f64>().unwrap();
    for row in total {
        let seconds = number(row, "StepDuration[s]");
        assert!(seconds >= 0.2);
        assert!((number(row, "TPAvg[op/s]") * seconds - number(row, "CountSucc")).abs() < 1e-9);
        let bytes = number(row, "BWAvg[MiB/s]") * seconds * MIB;
        assert!((bytes - number(row, "Size")).abs() < 1e-3);
    }
    // Only what began and ended within the window.
    assert_eq!(column(steady, "CountSucc"), ["0", "3", "1"]);
    assert_eq!(column(steady, "CountFail"), ["0", "1", "0"]);
    assert_eq!(column(steady, "DurationSum[s]")[0], "");
    assert_eq!(column(steady, "DurationMin[us]")[0], "");
    assert_eq!(number(&steady[1], "DurationMin[us]"), 2992.);
    assert_eq!(column(steady, "SteadyStatus"), ["short", "valid", "valid"]);
    for row in steady {
        for name in ["StartDelay[ms]", "EndDelay[ms]", "PassDuration[ms]"] {
            assert!((0. ..200.).contains(&number(row, name)), "{row:?}");
        }
        assert!(number(row, "StepDuration[s]") >= 0.1);
        assert!(number(row, "SteadyTurnovers") > 0.);
    }
    let note = |file| {
        let text = format!(
            "bucket-metrics file={file} step={STEP} opType=CREATE expected=[n1] received=[n1] missing=[] data=complete"
        );
        (true, text)
    };
    assert_eq!(written.notes, [note(TOTAL), note(STEADY)]);
}

#[test]
fn a_name_has_quotes_only_if_it_needs_them() {
    assert_eq!(quoted("a b"), "a b");
    assert_eq!(quoted("a,b"), "\"a,b\"");
    assert_eq!(quoted("a\"b"), "\"a\"\"b\"");
}

/// What a worker did in the two buckets and elsewhere, and its files.
fn worker(counts: [u64; 3], window: bool) -> (Contribution, Vec<u8>) {
    let step = start(&["b1", "b2"]);
    let paths = ["/b1/x", "/b2/x", "/x/x"];
    let each = |first: bool| {
        for (path, count) in paths.iter().zip(counts) {
            let count = if first {
                count.min(1)
            } else {
                count.saturating_sub(1)
            };
            for n in 0..count {
                record(&step, n as usize % 3, path, 1 << 20, 1000);
            }
        }
    };
    each(true);
    if window {
        step.tick(1, 0);
        thread::sleep(Duration::from_millis(50));
    }
    each(false);
    step.finish();
    let (mut whole, mut own) = (Vec::new(), Vec::new());
    step.export(&mut whole).unwrap();
    step.together().export_buckets(&mut own).unwrap();
    let measured = Measurement::read(&whole[..], counts.iter().sum(), 0).unwrap();
    (Contribution::Measured(measured), own)
}

fn fleet(all: Vec<Contribution>) -> FleetMetrics {
    let rows = FleetRows::of_step(&config(&["b1", "b2"], quick()), STEP, &[OpType::Create], 4);
    let names = (1..).map(|n| format!("n{n}"));
    rows.aggregate(SystemTime::now(), names.zip(all).collect())
        .unwrap()
}

fn file(bytes: &[u8]) -> BucketSource<'_> {
    BucketSource::File(Box::new(bytes))
}

#[test]
fn workers_add_up_what_they_did_in_each_bucket() {
    let (one, first) = worker([3, 0, 2], true);
    let (two, second) = worker([2, 4, 0], true);
    let both = fleet(vec![one, two]);
    let written = write(&both, vec![file(&first), file(&second)]);
    assert_eq!(column(&written.total, "CountSucc"), ["5", "4", "2"]);
    assert_eq!(column(&written.total, "NodesReceived"), ["2"; 3]);
    assert_eq!(column(&written.total, "DurationMax[us]"), ["1000"; 3]);
    // The first object of a worker in a place precedes its window.
    assert_eq!(column(&written.steady, "CountSucc"), ["3", "3", "1"]);
    assert_eq!(column(&written.steady, "SteadyStatus"), ["valid"; 3]);
    assert!(
        written.notes[1]
            .1
            .contains("expected=[n1, n2] received=[n1, n2] missing=[] data=complete")
    );

    // Nobody can have said anything else.
    let dir = std::env::temp_dir();
    let write = |sources| both.write_buckets(&dir.join("none"), &[], sources);
    for wrong in [
        &second[..second.len() - 2],
        &[&second[..], b"{}"].concat(),
        &String::from_utf8(second.clone())
            .unwrap()
            .replace("b2", "b3")
            .into_bytes(),
        &String::from_utf8(second.clone())
            .unwrap()
            .replace("CREATE", "READ")
            .into_bytes(),
        b"",
    ] {
        assert_eq!(write(vec![file(&first), file(wrong)]).unwrap_err(), INVALID);
    }
    // Not even if it is possible.
    let other = String::from_utf8(second).unwrap();
    let other = other.replacen("\"success\":4", "\"success\":3", 1);
    let sources = vec![file(&first), file(other.as_bytes())];
    let error = both.write_buckets(&dir.join("none"), &[], sources);
    let error = error.unwrap_err();
    assert!(error.contains("do not add up"), "{error}");
}

#[test]
fn a_bucket_has_a_window_only_if_every_worker_has() {
    let (one, first) = worker([3, 0, 2], true);
    let (two, second) = worker([1, 1, 1], false);
    let some = fleet(vec![one, two]);
    let written = write(&some, vec![file(&first), file(&second)]);
    let (one, first) = worker([3, 0, 2], true);
    let idle = fleet(vec![one, Contribution::Idle]);
    let sources = vec![file(&first), BucketSource::Idle];
    let resting = write(&idle, sources);
    assert_eq!(column(&written.total, "CountSucc"), ["4", "1", "3"]);
    assert_eq!(column(&resting.total, "CountSucc"), ["3", "0", "2"]);
    for written in [written, resting] {
        assert_eq!(column(&written.steady, "NodesReceived"), ["2"; 3]);
        assert_eq!(column(&written.steady, "BucketData"), ["complete"; 3]);
        assert_eq!(column(&written.steady, "SteadyStatus"), ["not-reached"; 3]);
        for name in [
            "CountSucc",
            "Size",
            "DurationAvg[us]",
            "SteadyStart[s]",
            "EndDelay[ms]",
        ] {
            assert_eq!(column(&written.steady, name), [""; 3]);
        }
    }
}

#[test]
fn a_node_that_says_nothing_is_named() {
    let (one, first) = worker([3, 0, 2], true);
    let some = fleet(vec![one, Contribution::Missing]);
    let sources = vec![file(&first), BucketSource::Missing("lost")];
    let written = write(&some, sources);
    assert_eq!(column(&written.total, "BucketData"), ["incomplete"; 3]);
    assert_eq!(column(&written.total, "NodesReceived"), ["1"; 3]);
    assert_eq!(column(&written.steady, "SteadyStatus"), ["incomplete"; 3]);
    for (good, note) in &written.notes {
        assert!(
            !good && note.ends_with("received=[n1] missing=[n2:lost] data=incomplete"),
            "{note}"
        );
    }
}
