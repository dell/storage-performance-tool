use crate::driver::{
    Step,
    deletes::evidence as deletes,
    listing::Found,
    paths::evidence::{self, End, Requests},
    ranges::evidence as ranges,
    split, tables,
};
use serde_json::{Value, json};
use spt_core::{
    WorkerFile,
    trace::{TIMING, TRACE},
};
use spt_engine::{Report, Stop};
use spt_integrity::Completion;
use spt_metrics::native::{BUCKETS_STEADY, BUCKETS_TOTAL, BucketNotes, BucketSource, Rows};
use spt_results::{ENGINES, INDEX, PARAMS};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::{Component, Path, PathBuf},
    time::SystemTime,
};

pub(crate) const HEADER: &str = "schema_version,engine_run_id,step_id,worker_id,contexts,terminal,selected,accepted,failed,unattempted,unresolved,terminal_results,generator_buffered,driver_queued,in_flight";

/// What a step writes into its directory, beside the files of its workers.
const RESULTS: [&str; 22] = [
    "config.yaml",
    "custody.json",
    "engine.build.json",
    "errors.log",
    "event.loops.json",
    "integrity.failures.csv",
    "integrity.performance.csv",
    "messages.log",
    BUCKETS_STEADY,
    BUCKETS_TOTAL,
    "metrics.csv",
    "metrics.steady.total.csv",
    "metrics.total.csv",
    "nic.paths.csv",
    split::LIFECYCLE,
    "operation.lifecycle.csv",
    split::PARTS,
    "range.read.csv",
    "result.xml",
    tables::METRICS,
    TIMING,
    TRACE,
];

/// Create the directory of a step with its settings, of which a step with
/// several loads can have more than one document.
pub fn open(home: &Path, id: &str, settings: &[Value]) -> Result<PathBuf, String> {
    open_for_engine(home, id, settings, &crate::build())
}

pub fn open_for_engine(
    home: &Path,
    id: &str,
    settings: &[Value],
    build: &spt_build_info::EngineBuildInfo,
) -> Result<PathBuf, String> {
    let root = home.join("log");
    fs::create_dir_all(&root).map_err(|_| "cannot create log root")?;
    if root.is_symlink() {
        return Err("log root must be a directory".into());
    }
    let dir = root.join(id);
    fs::create_dir(&dir).map_err(|_| "cannot create step directory, use a fresh step id")?;
    let create = || -> io::Result<()> {
        describe(&dir, id, settings)?;
        serde_json::to_writer_pretty(File::create_new(dir.join("engine.build.json"))?, build)?;
        Ok(())
    };
    create().map_err(|_| "cannot save step configuration")?;
    Ok(dir)
}

/// The directory of a load with an ID of its own, beside that of the step.
pub fn open_beside(step: &Path, id: &str, settings: &[Value]) -> Result<PathBuf, String> {
    let dir = step.with_file_name(id);
    fs::create_dir(&dir).map_err(|_| "cannot create load directory, use a fresh step id")?;
    describe(&dir, id, settings).map_err(|_| "cannot save load configuration")?;
    Ok(dir)
}

/// Refuse an item list that is a result file in the directory of any step,
/// which can run at the same time, or in the `home` of the run. Writing the
/// result would replace the list, or the list would keep it from its name. The
/// same is true of the completion record that some steps write beside theirs.
pub(crate) fn check_outputs<'a>(
    home: &Path,
    lists: impl IntoIterator<Item = (&'a Path, bool)>,
) -> Result<(), String> {
    for (list, recorded) in lists {
        check_output(home, list, "item.output.file")?;
        if recorded {
            let record = Completion::path(list);
            check_output(home, &record, "the completion record of item.output.file")?;
        }
    }
    Ok(())
}

/// Where a path leads from a directory, by at most so many more `links` to what
/// is not there. What is there can have another path than the one that leads to
/// it. What is not there yet can have a `..` after it, and links lead to it too.
fn lead(from: PathBuf, path: &Path, links: &mut u8) -> PathBuf {
    path.components().fold(from, |mut real, part| {
        match part {
            Component::ParentDir => {
                real.pop();
            }
            part => real.push(part),
        }
        if let Ok(known) = real.canonicalize() {
            return known;
        }
        match real.read_link() {
            Ok(target) if *links > 0 => {
                *links -= 1;
                real.pop();
                lead(real, &target, links)
            }
            _ => real,
        }
    })
}

/// Refuse a directory for the files of a load that holds the results of the steps.
pub(crate) fn check_directory(home: &Path, files: &str) -> Result<(), String> {
    let real = |path: &Path| {
        let path = std::path::absolute(path).unwrap_or_else(|_| path.to_owned());
        lead(PathBuf::new(), &path, &mut 40)
    };
    if real(Path::new(files)).starts_with(real(&home.join("log"))) {
        return Err("item.output.path cannot be a directory for the results of the steps".into());
    }
    Ok(())
}

fn check_output(home: &Path, file: &Path, what: &str) -> Result<(), String> {
    let summary = spt_results::stored(home);
    let summary = summary.file_name().unwrap_or_default().to_string_lossy();
    let name = file.file_name().unwrap_or_default().to_string_lossy();
    let of_run = [INDEX, PARAMS, ENGINES, &*summary]
        .iter()
        .any(|own| own.eq_ignore_ascii_case(&name));
    let name = name.to_ascii_lowercase();
    let of_step = RESULTS.contains(&&*name)
        || WorkerFile::registered(&name).is_some()
        || deletes::is_result(&name);
    let of_delete = deletes::is_list(&name);
    if !(of_run || of_step || of_delete) {
        return Ok(());
    }
    // An empty one is the working directory.
    let parent = Path::new(".").join(file.parent().unwrap_or(Path::new("")));
    let parent = parent.canonicalize();
    let parent = parent.map_err(|_| "cannot create fresh item output")?;
    let is = |dir: &Path, known: &Path| known.canonicalize().is_ok_and(|known| known == dir);
    let steps = home.join("log");
    let whose = match parent.parent() {
        _ if of_run && is(&parent, home) => "the run",
        Some(above) if of_step && is(above, &steps) => "a step",
        Some(above) if of_delete && is(above, &steps) && deletes::is_in(&parent) => "a step",
        _ => return Ok(()),
    };
    Err(format!("{what} cannot be a result file of {whose}"))
}

/// `settings` has those of the step and then of its loads. As in v5, loads with
/// IDs of their own are only in the directory with their ID.
fn describe(dir: &Path, id: &str, settings: &[Value]) -> io::Result<()> {
    let of = |v: &&Value| v["load"]["step"]["id"] == id;
    let together = settings.iter().all(|v| of(&v));
    let settings = settings.iter().skip(usize::from(!together));
    let settings: Vec<_> = settings.filter(|v| together || of(v)).collect();
    File::create_new(dir.join("errors.log"))?;
    let mut messages = File::create_new(dir.join("messages.log"))?;
    let disabled =
        |v: &&Value| v["storage"]["driver"]["type"] == "s3-rdma" && !spt_core::uses_rdma(v);
    if settings.iter().any(disabled) {
        writeln!(messages, "RDMA disabled by configuration, using HTTP")?;
    }
    let mut config = File::create_new(dir.join("config.yaml"))?;
    for (i, v) in settings.iter().enumerate() {
        if i > 0 {
            writeln!(config, "---")?;
        }
        serde_yaml_ng::to_writer(&mut config, v).map_err(io::Error::other)?;
    }
    Ok(())
}

// The names that v5 gives in event.loops.json.
pub(crate) fn event_route(bound: bool) -> &'static str {
    if bound { "nic_set" } else { "default" }
}

pub(crate) fn event_source(threads: u64) -> &'static str {
    if threads > 0 {
        "storage.driver.threads"
    } else {
        "default"
    }
}

/// A line for `messages.log` with its level.
pub(crate) type Note = (&'static str, String);

pub(crate) fn note(dir: &Path, id: &str, notes: &[Note]) -> io::Result<()> {
    let lines = notes
        .iter()
        .map(|(level, text)| (*level, format!("{id}: {text}")));
    log(dir, "messages.log", "StorageDriver", lines)
}

/// Say in `errors.log` what went wrong.
pub(crate) fn complain(dir: &Path, text: &str) -> io::Result<()> {
    let mut log = File::options().append(true).open(dir.join("errors.log"))?;
    log.write_all(format!("{text}\n").as_bytes())
}

/// Add lines from this part of the engine to a log.
pub(crate) fn log(
    dir: &Path,
    name: &str,
    source: &str,
    lines: impl IntoIterator<Item = (&'static str, String)>,
) -> io::Result<()> {
    let ts = spt_core::format_spt_iso8601_utc(SystemTime::now());
    let mut log = File::options().append(true).open(dir.join(name))?;
    for (level, text) in lines {
        // At once, as other threads can have lines of their own.
        let line = format!("{ts} | {level} | {source} | main | {text}\n");
        log.write_all(line.as_bytes())?;
    }
    Ok(())
}

/// Write what the engine did in each of several buckets, beside the totals of
/// the step. As in v5, a failure costs only these files.
pub(crate) fn write_buckets(
    dir: &Path,
    beside: &[(String, PathBuf)],
    id: &str,
    rows: &Rows<'_>,
) -> io::Result<()> {
    if !rows.have_buckets() {
        return Ok(());
    }
    let nodes = ["local".to_owned()];
    let written = rows.write_buckets(dir, beside, &nodes, vec![BucketSource::Here]);
    note_buckets(dir, id, written)
}

/// Say what the files have, or why there are none.
pub(crate) fn note_buckets(
    dir: &Path,
    id: &str,
    written: Result<Vec<BucketNotes>, &'static str>,
) -> io::Result<()> {
    const SOURCE: &str = "MetricsManagerImpl";
    let all = written.unwrap_or_else(|reason| {
        let text = format!("{id}: failed to write the bucket metrics files ({reason})");
        vec![BucketNotes {
            dir: dir.to_owned(),
            lines: vec![(false, text)],
        }]
    });
    all.into_iter().try_for_each(|notes| {
        let lines = notes.lines.into_iter();
        let lines = lines.map(|(good, text)| (if good { "INFO" } else { "WARN" }, text));
        log(&notes.dir, "messages.log", SOURCE, lines)
    })
}

/// Of a worker, the same for its controller, who says so if it has nothing.
pub(crate) fn share_buckets(rows: &Rows<'_>, file: &mut File) {
    if rows.have_buckets() && rows.export_buckets(&mut *file).is_err() {
        let _ = file.set_len(0);
    }
}

/// A load that has ended.
pub(crate) struct Finished<'a> {
    pub step: &'a Step,
    pub redacted: &'a Value,
    pub shards: usize,
    pub report: &'a Report,
}

impl Finished<'_> {
    /// Whether lines are missing in the files with its requests or their times.
    fn has_lost(&self) -> bool {
        self.step.plan.traces.have_lost()
    }
}

/// Where the operations of a load or a step are, the number of items that it
/// `listed`, if that is not each success, and its requests, if large objects
/// have parts. The traces of a step can have `lost` lines.
fn custody(
    report: &Report,
    listed: Option<u64>,
    parts: Option<split::Requests>,
    lost: bool,
) -> Value {
    let c = report.totals;
    let mut custody = json!({"selected":c.selected,"attempted":c.attempted(),"accepted":c.accepted,"failed":c.failed,
      "unattempted":c.unattempted,"unresolved":c.unresolved,"in_custody":c.in_custody,
      "terminally_reconciled":c.is_terminally_reconciled() && report.error.is_none(),
      "stop":report.stop.name()});
    if report.cut > 0 {
        custody["cut"] = json!(report.cut);
        custody["reconciled"] = json!(report.is_reconciled() && report.error.is_none());
    }
    if let Some(listed) = listed {
        custody["listed"] = json!(listed);
    }
    if let Some(parts) = parts {
        custody["requests"] = parts.json();
    }
    if lost {
        custody["lost_lines"] = json!(true);
    }
    custody
}

/// In the log of a step that did not come to its own end.
pub(crate) const CUT_SHORT: &str = "the scenario stopped this step before the end of its work";

/// Account for the operations of a step. `report` is that of all its loads.
pub(crate) fn finish(
    dir: &Path,
    id: &str,
    loads: &[Finished<'_>],
    report: &Report,
    found: Option<Found>,
) -> io::Result<()> {
    if report.stop == Stop::Script {
        note(dir, id, &[("INFO", CUT_SHORT.into())])?;
    }
    let run = &loads[0].redacted["run"]["id"];
    let c = report.totals;
    let terminal = c.is_terminally_reconciled() && report.error.is_none();
    let contexts = loads.len();
    let row = format!(
        "{HEADER}\n1,{run},{id},0,{contexts},{terminal},{},{},{},{},{},{},0,0,{}\n",
        c.selected,
        c.accepted,
        c.failed,
        c.unattempted,
        c.unresolved,
        c.accepted + c.failed,
        c.in_custody
    );
    for name in [
        "operation.lifecycle.csv",
        "operation.lifecycle.node-000.csv",
    ] {
        fs::write(dir.join(name), &row)?;
    }
    let run_id = run.as_i64();
    let run_id = || run_id.ok_or_else(|| io::Error::other("invalid run id"));
    let mut rows = String::new();
    for (context, load) in loads.iter().enumerate() {
        let Some(ranges) = &load.step.plan.ranges else {
            continue;
        };
        let place = ranges::Place {
            run: run_id()?,
            step: id,
            worker: 0,
            context,
        };
        let (policy, totals) = (ranges.settings().policy, &load.report.totals);
        let counts = ranges.counts();
        let terminal = totals.is_terminally_reconciled()
            && load.report.error.is_none()
            && counts.match_reads(totals, ranges.settings());
        rows += &counts.row(&place, &policy, totals, terminal);
    }
    if !rows.is_empty() {
        for name in ["range.read.csv", "range.read.node-000.csv"] {
            fs::write(dir.join(name), format!("{}\n{rows}", ranges::HEADER))?;
        }
    }
    let mut contexts = Vec::new();
    let mut total = 0;
    for (i, load) in loads.iter().enumerate() {
        if load.step.client.is_none() {
            continue;
        }
        let threads = &load.redacted["storage"]["driver"]["threads"];
        let threads = threads
            .as_u64()
            .or_else(|| threads.as_str()?.parse().ok())
            .unwrap_or_default();
        let route = event_route(load.step.paths.is_some());
        let source = event_source(threads);
        contexts.push(
            json!({"context_index":i,"route":route,"driver_threads":threads,
            "source":source,"event_loops":load.shards}),
        );
        total += load.shards;
    }
    let events = json!({"schema_version":1,"engine_run_id":run,"step_id":id,"worker_id":"0",
        "hardware_threads":std::thread::available_parallelism().map_or(1,usize::from),
        "event_loops":total,"contexts":contexts});
    serde_json::to_writer(File::create_new(dir.join("event.loops.json"))?, &events)?;
    let bound: Vec<_> = (loads.iter().enumerate())
        .filter_map(|(i, load)| {
            let plan = &load.step.plan;
            let ranges = || plan.ranges.as_ref()?.counts().attempts.sum();
            let requests = match &plan.deletes {
                Some(deletes) => Some(Requests::Repeated(deletes.attempts())),
                None => (ranges().map(Requests::Repeated)).or_else(|| plan.requests()),
            };
            let end = End {
                report: load.report,
                bytes: load.step.metrics.totals().2,
                requests,
            };
            Some((i, &**load.step.paths.as_ref()?, Some(end)))
        })
        .collect();
    if !bound.is_empty() {
        evidence::write(dir, run_id()?, id, &bound)?;
    }
    let mut negotiations = std::collections::BTreeSet::new();
    for Finished { step, redacted, .. } in loads {
        let mode = redacted["storage"]["net"]["ssl"]["pqcMode"]
            .as_str()
            .unwrap_or("prefer");
        let paths = step.paths.iter().flat_map(|p| p.clients());
        let evidence = step.client.iter().chain(paths);
        let tables = step.plan.tables.iter().flat_map(|t| t.tls_evidence());
        let evidence = evidence.flat_map(|cfg| cfg.tls_evidence()).chain(tables);
        negotiations.extend(evidence.map(|e| (mode, e)));
    }
    for (mode, evidence) in negotiations {
        let notes = [
            ("INFO", format!("SSL/TLS PQC mode: {mode}")),
            ("INFO", evidence.to_string()),
        ];
        note(dir, id, &notes)?;
    }
    let lost = loads.iter().any(Finished::has_lost);
    let listed = loads.iter().filter_map(|load| load.step.plan.listed());
    let parts = |load: &Finished<'_>| {
        let Finished { step, report, .. } = load;
        let paths = step.paths.is_some();
        split::requests(&step.plan, paths, &step.metrics, &report.totals)
    };
    let mut total = custody(
        report,
        listed.reduce(|sum, n| sum + n),
        loads.iter().filter_map(parts).reduce(split::Requests::add),
        lost,
    );
    if let Some(found) = found {
        found.describe(&mut total);
    }
    if let [_, _, ..] = loads {
        // All of them write to the same files.
        let custody =
            |load: &Finished<'_>| custody(load.report, load.step.plan.listed(), parts(load), lost);
        total["loads"] = loads.iter().map(custody).collect();
    }
    serde_json::to_writer(File::create_new(dir.join("custody.json"))?, &total)?;
    Ok(())
}

#[test]
fn threads_do_not_cut_the_lines_of_others() {
    let dir = tempfile::tempdir().unwrap();
    File::create(dir.path().join("errors.log")).unwrap();
    std::thread::scope(|scope| {
        for name in ["a", "b", "c", "d"] {
            let dir = dir.path();
            scope.spawn(move || {
                for i in 0..200 {
                    let line = ("WARN", format!("{name}{i}"));
                    log(dir, "errors.log", "S", [line]).unwrap();
                }
            });
        }
    });
    let text = std::fs::read_to_string(dir.path().join("errors.log")).unwrap();
    let whole = |line: &&str| {
        let fields: Vec<_> = line.split(" | ").collect();
        fields.len() == 5 && fields[1..4] == ["WARN", "S", "main"]
    };
    assert_eq!(text.lines().filter(whole).count(), 800);
    assert_eq!(text.lines().count(), 800);
}
