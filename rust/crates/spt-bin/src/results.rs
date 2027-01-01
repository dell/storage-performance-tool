//! What a run leaves beside the directories of its steps: who took part and
//! with what options, an index of all files, and a summary for the reader.
use super::*;
use serde::Serialize;
use serde_json::Value;
use spt_cli::Run;
use spt_integrity::{Error, publish::Staged};
use spt_results::{
    Build, DriverStats, ENGINES, Host, INDEX, Identity, Index, Launcher, PARAMS, Phase, Summary,
    stamp, stored,
};
use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::Mutex,
};

/// Those beside the index that every run has.
pub const NAMES: [&str; 2] = [ENGINES, PARAMS];

/// What only this process knows once the steps are over.
#[derive(Default)]
pub struct Ledger(Mutex<Found>);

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

/// What the last rows of a step say and none of its files does.
#[derive(Default)]
struct Detail {
    delete: Option<Value>,
    driver: Option<DriverStats>,
}

impl Ledger {
    /// Look at what a step publishes. Only its end matters here.
    pub fn keep(&self, rows: &Value) {
        let rows = match rows {
            Value::Array(rows) => rows.as_slice(),
            row => std::slice::from_ref(row),
        };
        if !rows.iter().any(|row| row["terminal"] == true) {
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
        self.0.lock().unwrap().steps.extend(steps);
    }

    pub fn admit(&self, hosts: Vec<Host>, build: &spt_build_info::EngineBuildInfo) {
        let build = build.clone();
        self.0.lock().unwrap().fleet = Some(Fleet { hosts, build });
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
    let began = Index::look(&run.output, Some(run.id), []);
    let began = began.is_ok_and(|index| !index.steps.is_empty());
    let kept = run.verification.is_none() && belongs_to_a_verification(&run.output);
    if began && kept {
        warn(&format!(
            "the results directory has the {INDEX} of a verification, so this run gets no summary. Use a fresh one"
        ));
    }
    if !began || kept {
        let (result, proof) = verification::conclude(rt, run, result);
        return (result, proof.unwrap_or_default());
    }
    let (state, error) = match &result {
        Ok(()) => ("COMPLETED", String::new()),
        Err((_, error)) if cancel.load(Relaxed) => ("STOPPED", error.clone()),
        Err((_, error)) => ("FAILED", error.clone()),
    };
    run.params.lifecycle.workload = Phase::new(state, error);
    if let Err(e) = describe(run, ledger, source) {
        warn(&format!("the options of the run were not saved: {e}"));
    }
    let (mut result, proof) = verification::conclude(rt, run, result);
    if run.verification.is_none()
        && let Err(e) = index(run)
    {
        warn(&format!("{INDEX} was not saved: {e}"));
    }
    let mut text = proof.unwrap_or_default();
    match Summary::load(&run.output) {
        Ok(summary) => {
            let failures = summary.failures();
            if result.is_ok() && !failures.is_empty() {
                result = Err(failure(failures.join("; ")));
            }
            text += &if spt_tui::interactive(run.headless) {
                summary.compact()
            } else {
                summary.console()
            };
            let path = stored(&run.output);
            match save(&path, &summary.full()) {
                Ok(()) => {
                    text += &format!("Auto-results: summary saved to {}\n", path.display());
                }
                Err(e) => warn(&format!("the summary of the run was not saved: {e}")),
            }
        }
        Err(e) => warn(&format!("the run has no summary: {e}")),
    }
    (result, text)
}

fn belongs_to_a_verification(root: &Path) -> bool {
    let index = fs::read(root.join(INDEX)).ok();
    let index = index.and_then(|text| serde_json::from_slice::<Index>(&text).ok());
    index.is_some_and(|index| index.integrity.is_some())
}

/// Save who took part and with what options.
fn describe(run: &mut Run, ledger: &Ledger, source: Option<&str>) -> Result<(), Error> {
    let found = std::mem::take(&mut *ledger.0.lock().unwrap());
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
    params.expected_step_ids = run
        .steps
        .iter()
        .filter(|step| !deletion::needless(step, &AtomicBool::new(false)))
        .filter_map(|step| Some(step.id()?.to_owned()))
        .collect();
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
            None => {}
        }
    }
    if run.rdma && params.driver_stats.is_empty() && missing.is_empty() {
        missing.push("the engine reported no driver statistics".into());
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
    let script = run.script.as_ref().and_then(|path| path.file_name());
    let script = script.map(|name| name.to_string_lossy().into_owned());
    let names = NAMES.map(str::to_owned).into_iter().chain(script);
    let index = Index::look(&run.output, Some(run.id), names);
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
        match fs::read_to_string(stored(root)) {
            Ok(text) => text,
            Err(_) => Summary::load(root).map_err(failure)?.full(),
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
