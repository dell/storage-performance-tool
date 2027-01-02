//! What a run leaves beside the directories of its steps: who took part and
//! with what options, an index of all files, and a summary for the reader.
use super::*;
use serde::Serialize;
use serde_json::Value;
use spt_cli::Run;
use spt_integrity::{Error, publish::Staged};
use spt_results::{
    Build, DriverStats, ENGINES, Host, INDEX, Identity, Index, Launcher, PARAMS, Params, Phase,
    Summary, stamp, stored,
};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Mutex,
        atomic::{Ordering::SeqCst, fence},
    },
};

/// Those beside the index that every run has.
pub const NAMES: [&str; 2] = [ENGINES, PARAMS];

/// What only this process knows once the steps are over.
#[derive(Default)]
pub struct Ledger {
    found: Mutex<Found>,
    /// The time limit of the whole run has stopped it.
    expired: Arc<AtomicBool>,
}

#[derive(Default)]
struct Found {
    steps: BTreeMap<String, Detail>,
    fleet: Option<Fleet>,
}

/// The workers that were admitted, in launch order.
struct Fleet {
    hosts: Vec<Host>,
    build: spt_build_info::EngineBuildInfo,
}

/// What the last rows of a step say. A step can also leave no files.
#[derive(Default)]
struct Detail {
    /// The successes and failures of each operation.
    counts: BTreeMap<String, (u64, u64)>,
    delete: Option<Value>,
    driver: Option<DriverStats>,
    /// A worker was lost, so others can have done more.
    partial: bool,
}

impl Ledger {
    /// Stop the run after so many seconds, if any. The user can be faster.
    pub fn stop_after(&self, rt: &tokio::runtime::Handle, seconds: u64, cancel: &Arc<AtomicBool>) {
        if seconds == 0 {
            return;
        }
        let (expired, cancel) = (self.expired.clone(), cancel.clone());
        rt.spawn(async move {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            // Whoever sees the end has to see its reason.
            if !cancel.load(Relaxed) {
                expired.store(true, SeqCst);
                cancel.swap(true, SeqCst);
            }
        });
    }

    /// Whether a run has ended with this result only because its time was over.
    pub fn is_expired(&self, result: &Outcome) -> bool {
        fence(SeqCst);
        // Wrong settings have another code.
        let cancelled = matches!(result, Err((1, error)) if spt_bin::is_cancellation(error));
        cancelled && self.expired.load(SeqCst)
    }

    /// Look at what a step publishes. Only its end matters here.
    pub fn keep(&self, rows: &Value) {
        let rows = match rows {
            Value::Array(rows) => rows.as_slice(),
            row => std::slice::from_ref(row),
        };
        // Those of a step that has lost a worker are never terminal.
        let partial = |row: &Value| {
            row["partial"] == true && ["FAILED", "STOPPED"].iter().any(|end| row["state"] == *end)
        };
        if !rows
            .iter()
            .any(|row| row["terminal"] == true || partial(row))
        {
            return;
        }
        let is_sum = |row: &&Value| row["scope"] == "fleet";
        let fleet = rows.iter().any(|row| is_sum(&row));
        let mut steps = BTreeMap::<&str, Detail>::new();
        for row in rows.iter().filter(|row| !fleet || is_sum(row)) {
            let Some(id) = row["step_id"].as_str() else {
                continue;
            };
            let detail = steps.entry(id).or_default();
            detail.partial |= partial(row);
            let count = |name| row["operations"][name].as_u64().unwrap_or(0);
            let operation = row["op_type"].as_str().unwrap_or_default();
            let counts = detail.counts.entry(operation.to_owned()).or_default();
            counts.0 += count("success_count");
            counts.1 += count("failed_count");
            if let Some(delete) = row.get("delete").filter(|delete| delete.is_object()) {
                detail.delete = Some(delete.clone());
            }
            let driver = row.get("driver_stats").cloned();
            if let Some(Ok(one)) = driver.map(serde_json::from_value::<DriverStats>) {
                // The loads of a step can share its ID.
                let all = detail.driver.get_or_insert_default();
                all.add(&one);
                all.reporting = one.reporting;
            }
        }
        let steps = steps
            .into_iter()
            .map(|(id, detail)| (id.to_owned(), detail));
        self.found.lock().unwrap().steps.extend(steps);
    }

    pub fn admit(&self, hosts: Vec<Host>, build: &spt_build_info::EngineBuildInfo) {
        let build = build.clone();
        self.found.lock().unwrap().fleet = Some(Fleet { hosts, build });
    }
}

/// A JSON file that is ready to be published in `root`.
pub fn json(root: &Path, content: &impl Serialize) -> Result<Staged, Error> {
    let mut staged = Staged::new(root)?;
    serde_json::to_writer_pretty(staged.file(), content)
        .map_err(io::Error::from)
        .and_then(|()| staged.file().write_all(b"\n"))
        .map_err(|e| Error::Io("write it", e))?;
    Ok(staged)
}

fn warn(text: &str) {
    spt_tui::diagnostic(format!("Warning: {text}"));
}

/// Describe a run whose steps have ended, and add what its files prove to its
/// result. The returned text is for the user, after the display.
pub fn conclude(
    rt: &Runtime,
    run: &mut Run,
    (ledger, cancel): (&Ledger, &AtomicBool),
    source: Option<&str>,
    result: Outcome,
) -> (Outcome, String) {
    let found = std::mem::take(&mut *ledger.found.lock().unwrap());
    let known: Vec<_> = found.steps.keys().cloned().collect();
    // Not from the files, as they can be missing or those of another run.
    let failures = found.steps.iter();
    let failures: Vec<_> = failures
        .flat_map(|(id, detail)| spt_results::failures(id, &detail.counts))
        .collect();
    let judged = match failures.is_empty() {
        true => Ok(()),
        false => Err(failure(failures.join("; "))),
    };
    let limited = ledger.is_expired(&result);
    let result = result.and(judged.clone());
    // A step that has told its end did begin, whatever is left of its files.
    let found_any = || {
        let index = Index::look(&run.output, Some(run.id), &known, []);
        index.is_ok_and(|index| !index.steps.is_empty())
    };
    if known.is_empty() && !found_any() {
        let result = match limited {
            true => Err(failure(format!(
                "auto-terminate: the {} s deadline was over before the first step began",
                run.auto_terminate_seconds
            ))),
            false => result,
        };
        let (result, proof) = verification::conclude(rt, run, result);
        return (result, proof.unwrap_or_default());
    }
    let stopped = cancel.load(Relaxed);
    // The user has planned the end at the time limit, so the steps are judged
    // as if they had ended there. A verification is not over before its end.
    let result = match limited && run.verification.is_none() {
        true => judged,
        false => result,
    };
    let (state, error) = match &result {
        Ok(()) if limited => ("STOPPED", String::new()),
        Ok(()) => ("COMPLETED", String::new()),
        Err((_, error)) if stopped => ("STOPPED", error.clone()),
        Err((_, error)) => ("FAILED", error.clone()),
    };
    run.params.lifecycle.workload = Phase::new(state, error);
    let old = clear(run);
    let described = describe(run, found, known, source)
        .map_err(|e| format!("the options of the run were not saved ({e})"));
    let (mut result, proof) = verification::conclude(rt, run, result);
    let mut text = match limited {
        true => format!(
            "Auto-terminate: the run was stopped at the {} s deadline\n",
            run.auto_terminate_seconds
        ),
        false => String::new(),
    };
    text += &proof.unwrap_or_default();
    // Without its own files, the numbers could be those of another run.
    match described.and_then(|()| summarize(run)) {
        Ok(summary) => text += &summary,
        Err(e) => {
            let mut error = format!("the results summary could not be produced: {e}");
            if !old.is_empty() {
                let old = old.join(", ");
                error += &format!(". The results directory still has the {old} of another run");
            }
            if result.is_ok() && !stopped {
                result = Err(failure(error));
            } else {
                warn(&error);
            }
        }
    }
    (result, text)
}

/// Save the index and the summary of a run. Returns what the user gets of it.
fn summarize(run: &Run) -> Result<String, String> {
    if run.verification.is_none() {
        index(run).map_err(|e| format!("{INDEX} was not saved ({e})"))?;
    }
    let summary = Summary::load(&run.output)?;
    let path = stored(&run.output);
    save(&path, &summary.full()).map_err(|e| format!("it was not saved ({e})"))?;
    let shown = if spt_tui::interactive(run.headless) {
        summary.compact()
    } else {
        summary.console()
    };
    let path = path.display();
    Ok(format!("{shown}Auto-results: summary saved to {path}\n"))
}

/// Remove what the run before has said about this directory. Nobody shall find
/// it there if this run cannot save its own. Returns what is still there.
fn clear(run: &Run) -> Vec<String> {
    if run.verification.is_some() {
        return Vec::new();
    }
    let files = [INDEX, PARAMS, ENGINES].map(|name| run.output.join(name));
    let files = files.into_iter().chain([stored(&run.output)]);
    let kept = files.filter(|path| {
        // What cannot be removed cannot be replaced either.
        let _ = fs::remove_file(path);
        path.symlink_metadata().is_ok()
    });
    let name = |path: PathBuf| path.file_name().map(|name| name.to_string_lossy().into());
    kept.filter_map(name).collect()
}

/// Refuse a results directory with the evidence of a verification, which no
/// other run may replace. Nobody knows what an unreadable index was.
pub fn replaceable(run: &Run) -> Result<(), Error> {
    if run.verification.is_some() {
        return Ok(());
    }
    let reason = match Index::read(&run.output) {
        Ok(index) => {
            let proof = index.and_then(|index| index.integrity);
            // It can have failed before it had an index.
            let failed = || {
                let params = Params::read(&run.output).ok().flatten();
                let verifies = params.is_some_and(|params| params.verifies());
                verification::evidence(&run.output).or(verifies.then(|| PARAMS.into()))
            };
            let name = proof.map(|_| INDEX.to_owned()).or_else(failed);
            match name {
                Some(name) => format!("the results directory has the {name} of a verification"),
                None => return Ok(()),
            }
        }
        Err(e) => format!("the results directory has an index that nobody can read: {e}"),
    };
    Err(Error::Invalid(format!("{reason}. Use a fresh one")))
}

/// Save who took part and with what options.
fn describe(
    run: &mut Run,
    found: Found,
    known: Vec<String>,
    source: Option<&str>,
) -> Result<(), Error> {
    let own = build();
    let now = stamp(SystemTime::now());
    let (hosts, engine) = match found.fleet {
        Some(fleet) => (fleet.hosts, fleet.build),
        None => (Vec::new(), own.clone()),
    };
    let engine = Build {
        build_id: "build-1".into(),
        product: engine.product,
        version: engine.version,
        revision: engine.revision,
        build_time: engine.build_time,
        development: engine.development,
        source_dirty: engine.source_dirty,
    };
    let names: Vec<_> = hosts.iter().map(|host| host.host.clone()).collect();
    let schema = own.schema_version;
    let identity = Identity::same(run.id, now.clone(), schema, engine, &names);
    json(&run.output, &identity)?.replace(&run.output.join(ENGINES))?;

    let stored = source.zip(run.script.as_deref());
    let stored = stored.and_then(|(source, path)| copy_script(&run.output, path, source));
    let params = &mut run.params;
    params.scenario_stored_path = stored.unwrap_or_default();
    params.generated_at = now;
    params.results_root = run.output.to_string_lossy().into_owned();
    if !run.steps.is_empty() {
        let planned = run
            .steps
            .iter()
            .filter(|step| !deletion::needless(step, &AtomicBool::new(false)))
            .filter_map(|step| Some(step.id()?.to_owned()));
        params.expected_step_ids = planned.collect();
    } else if params.expected_step_ids.is_empty() {
        // Nobody knows the steps of a script of the user before it has run.
        params.expected_step_ids = known;
    }
    let chosen = names
        .iter()
        .filter_map(|host| run.host_interfaces.get_key_value(host));
    params.host_interfaces = chosen
        .map(|(host, list)| match &list[..] {
            [] => (host.clone(), "none".to_owned()),
            list => (host.clone(), list.join(",")),
        })
        .collect();
    params.hosts = hosts;
    if params.hosts.is_empty() {
        let host = "127.0.0.1".to_owned();
        let original = host.clone();
        params.hosts.push(Host { host, original });
    }
    let mut missing = Vec::new();
    for (id, detail) in found.steps {
        if let Some(delete) = detail.delete {
            params.delete_metrics.insert(id.clone(), delete);
        }
        match detail.driver {
            Some(stats) if stats.partial => {
                missing.push(format!("those of step {id} lack a worker"));
            }
            Some(stats) => drop(params.driver_stats.insert(id, stats)),
            // A step without work has none.
            None if run.rdma
                && (detail.partial || detail.counts.values().any(|counts| *counts != (0, 0))) =>
            {
                missing.push(format!("step {id} has none"));
            }
            None => {}
        }
    }
    params.driver_stats_error = missing.join("; ");
    params.cli = Launcher {
        version: own.version,
        revision: own.revision,
        build_time: own.build_time,
    };
    params.engine_info_file = ENGINES.into();
    params.engine_consistency = identity.status().into();
    json(&run.output, params)?.replace(&run.output.join(PARAMS))
}

/// Keep the script of a run with its results. Returns where.
fn copy_script(root: &Path, path: &Path, source: &str) -> Option<String> {
    let copy = || {
        let to = root.join(path.file_name().unwrap_or_default());
        let mut staged = Staged::new(root)?;
        let written = staged.file().write_all(source.as_bytes());
        written.map_err(|e| Error::Io("write it", e))?;
        // It can be the script itself.
        staged.create_or_match(&to)?;
        Ok(to.to_string_lossy().into_owned())
    };
    copy()
        .map_err(|e: Error| warn(&format!("the script was not copied to the results: {e}")))
        .ok()
}

fn index(run: &Run) -> Result<(), Error> {
    // That of another run can be there and have the same name.
    let script = Path::new(&run.params.scenario_stored_path).file_name();
    let script = script.map(|name| name.to_string_lossy().into_owned());
    let replay = (run.params.workload_type == spt_cli::replay::NAME).then_some(replay::METADATA);
    let names = NAMES.into_iter().chain(replay).map(str::to_owned);
    let names = names.chain(script);
    let known = &run.params.expected_step_ids;
    let index = Index::look(&run.output, Some(run.id), known, names);
    let index = index.map_err(|e| Error::Io("look for the files", e))?;
    json(&run.output, &index)?.replace(&run.output.join(INDEX))
}

fn save(path: &Path, text: &str) -> Result<(), Error> {
    let mut staged = Staged::new(path.parent().unwrap_or(Path::new(".")))?;
    let file = staged.file();
    let written = file.write_all(text.as_bytes());
    // Anybody may read it, as in v5.
    #[cfg(unix)]
    let written = written.and_then(|()| {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o644))
    });
    written.map_err(|e| Error::Io("write it", e))?;
    staged.replace(path)
}

pub const USAGE: &str = "Usage: spt results [DIR]
Shows the summary of the run with the results directory DIR, also if it is one of v5.
If DIR has the results directories of several runs, it lists them. DIR is ./results by default.";

/// The command for the runs of the past.
pub fn show(args: &[String]) -> Outcome {
    let root = match args {
        [] => Path::new("results"),
        [dir] if !dir.is_empty() && !dir.starts_with('-') => Path::new(dir),
        _ => return Err(argument(USAGE.into())),
    };
    let unreadable = |e| failure(format!("cannot read {}: {e}", root.display()));
    let text = if spt_results::is_run(root) {
        let text = spt_results::read(&stored(root)).ok();
        let text = text.and_then(|text| String::from_utf8(text).ok());
        match text.filter(|text| !text.trim().is_empty()) {
            Some(text) => text,
            None => Summary::load(root).map_err(failure)?.full(),
        }
    } else {
        let runs = spt_results::runs(root).map_err(unreadable)?;
        let none = || failure(format!("{} has no results of a run", root.display()));
        runs.ok_or_else(none)?
    };
    match io::stdout().write_all(text.as_bytes()) {
        Err(e) if e.kind() != io::ErrorKind::BrokenPipe => {
            Err(failure(format!("cannot print: {e}")))
        }
        _ => Ok(()),
    }
}
