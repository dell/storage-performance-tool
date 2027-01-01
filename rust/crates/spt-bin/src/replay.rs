//! `spt replay`: get an archived run, turn it into a scenario for the storage
//! of today, and run that like any other scenario.
use super::*;
use spt_cli::replay::{Replay as Request, Selection, Workload};
use spt_js::Event;
use spt_replay::{Archive, Problem, Replay, Target, class, problem};
use spt_results::stamp;
use spt_web::{Client, Get, StatusCode, Url};
use std::{
    collections::HashSet,
    fs::File,
    io::{BufRead, BufReader, Read, Write},
};

const SCENARIO: &str = "replay-scenario.js";
const DEFAULTS: &str = "defaults.yaml";
/// What a program can read about a replay.
pub const METADATA: &str = "replay-metadata.json";

/// For each file of an archive.
const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_ARTIFACT: usize = 16 * 1024 * 1024;
const REDIRECTS: usize = 10;

pub fn run(args: &[String]) -> Outcome {
    let request = spt_cli::replay::parse(args).map_err(argument)?;
    let (generate_only, output_dir) = (request.generate_only, request.output_dir.clone());
    let rt = control()?;
    let archive = fetch(&rt, &request.from).map_err(|e| refused(None, e))?;
    let mut replay = spt_replay::convert(&archive, &target(&request));
    for note in request.notes() {
        replay.warn(note);
    }
    if let Some(problem) = replay.problem() {
        return Err(refused(Some(&replay), problem));
    }
    let script = replay.script.clone().unwrap_or_default();
    let mut run = request
        .run(workload(&replay))
        .map_err(|e| refused(Some(&replay), problem(class::ENDPOINT_SELECTION, e)))?;
    let base = configure(&run)?;
    // No step may begin if a later one cannot.
    if let Err(e) = check(&run, &base, &script, &replay.bucket) {
        let e = problem(class::SETTING, e);
        if !generate_only {
            return Err(refused(Some(&replay), e));
        }
        replay.warn(format!("this host cannot run the scenario: {}", e.text));
    }
    if !generate_only {
        results::replaceable(&run).map_err(|e| failure(e.to_string()))?;
    }
    let defaults = (generate_only || output_dir.is_some()).then(|| base.redacted());
    let dir = match output_dir {
        Some(dir) => dir,
        None if generate_only => temporary()?,
        None => run.output.clone(),
    };
    let text = write(&dir, &replay, &script, defaults, run.id)
        .map_err(|e| failure(format!("cannot write the files of the replay: {e}")))?;
    print(format!("{}{text}", replay.preflight()));
    if generate_only {
        return Ok(());
    }
    if spt_tui::interactive(run.headless) {
        confirm().map_err(failure)?;
    }
    let endpoints = base.values()["storage"]["net"]["node"]["addrs"].as_array();
    print(format!(
        "Launching replay against {} configured endpoint(s)...\n",
        endpoints.map_or(0, Vec::len)
    ));
    run.script = Some(dir.join(SCENARIO));
    drop(rt);
    execute(run)
}

/// The output can be closed, which is no reason to stop a run.
fn print(text: String) {
    spt_tui::report(text);
}

/// Tell why there is no replay, and what is known of it.
fn refused(replay: Option<&Replay>, problem: Problem) -> (u8, String) {
    let text = replay.map(Replay::preflight).unwrap_or_default();
    print(format!("{text}\nReplay failure class: {}\n", problem.class));
    failure(problem.text)
}

fn fetch(rt: &Runtime, from: &str) -> Result<Archive, Problem> {
    let client = Client::new(format!("spt/{}", env!("CARGO_PKG_VERSION")));
    spt_replay::fetch(from, |url| {
        let get = Get {
            url,
            headers: &[],
            most: MAX_ARTIFACT,
            redirects: REDIRECTS,
            allowed: &|_: &Url| true,
        };
        let answer = rt.block_on(async { tokio::time::timeout(TIMEOUT, client.get(&get)).await });
        let answer = answer.map_err(|_| {
            let text = format!("no answer within {} s", TIMEOUT.as_secs());
            problem(class::TIMEOUT, text)
        })?;
        let answer = answer.map_err(|e| match e {
            spt_web::Error::TooLarge(_) => {
                problem(class::ARTIFACT_TOO_LARGE, format!("artifact {e}"))
            }
            e => problem(class::HTTP, e.to_string()),
        })?;
        match answer.status {
            StatusCode::OK => Ok(answer.body),
            status => Err(problem(class::HTTP, format!("HTTP {status}"))),
        }
    })
}

/// The storage and the hosts of today.
fn target(request: &Request) -> Target {
    let hosts = request.run.fleet.as_ref().map(|fleet| &fleet.hosts);
    let hosts = hosts.into_iter().flatten().map(|host| host.address.clone());
    let mut hosts: Vec<_> = hosts.collect();
    if hosts.is_empty() {
        hosts.push("127.0.0.1".into());
    }
    let limit = |limit: Option<i32>| limit.and_then(|millis| u64::try_from(millis).ok());
    Target {
        endpoints: request.endpoints.clone(),
        hosts,
        bucket: request.bucket.clone().unwrap_or_default(),
        driver: request.driver.into(),
        label: request.run.params.label.clone(),
        stamp: request.stamp.clone(),
        selection: spt_replay::Selection {
            mode: request.selection.mode.clone(),
            dns_timeout: limit(request.selection.dns_timeout),
            connect_timeout: limit(request.selection.connect_timeout),
        },
    }
}

/// What the archive adds to the options of the user.
fn workload(replay: &Replay) -> Workload {
    let limit = |limit: Option<u64>| limit.and_then(|millis| i32::try_from(millis).ok());
    let shape = replay.shape();
    Workload {
        script: SCENARIO.into(),
        bucket: replay.bucket.clone(),
        step_ids: replay.step_ids().map(str::to_owned).collect(),
        size: shape.size,
        concurrency: shape.concurrency,
        duration: shape.duration,
        count: shape.count,
        selection: Selection {
            mode: replay.selection.mode.clone(),
            dns_timeout: limit(replay.selection.dns_timeout),
            connect_timeout: limit(replay.selection.connect_timeout),
        },
    }
}

/// Whether SPT can run every step of the scenario.
fn check(run: &spt_cli::Run, base: &Config, script: &str, bucket: &str) -> Result<(), String> {
    let home = run.output.to_string_lossy();
    let events = spt_js::record(script, &Default::default(), &home)?;
    let commands = events
        .iter()
        .any(|event| matches!(event, Event::Command(_)));
    if cfg!(not(unix)) && (commands || script.contains(".mkdirs();")) {
        return Err("it prepares item files, which needs Linux or macOS".into());
    }
    let loads = events.into_iter().filter_map(|event| match event {
        Event::Load(load) => Some(load),
        Event::Command(_) | Event::Sleep(_) => None,
    });
    let loads: Vec<_> = loads.collect();
    let scenario = Scenario {
        base: base.clone(),
        home: run.output.clone(),
        trusted: true,
        cancel: Arc::default(),
        publish: Arc::new(|_| {}),
    };
    if let Some(fleet) = &run.fleet {
        distributed::check(&scenario, run, fleet, &loads).map_err(|(_, e)| e)?;
    } else {
        loads.iter().try_for_each(|load| {
            let step = scenario.resolve(&load.class, &load.config, &load.appended);
            let step = step.and_then(|step| scenario.validated(&step));
            step.map(drop).map_err(StepError::message)
        })?;
    }
    loads
        .iter()
        .flat_map(|load| &load.config)
        .try_for_each(|settings| stays(settings, bucket, base, &run.output))
}

/// Refuse lists of this host that lead to another bucket than that of the
/// user. An archive can name any file, and a step could delete its objects.
fn stays(
    settings: &serde_json::Value,
    bucket: &str,
    base: &Config,
    home: &Path,
) -> Result<(), String> {
    let count = settings["storage"]["targetBucket"]["count"].as_u64();
    let count = count.and_then(|count| usize::try_from(count).ok());
    let several = count.filter(|count| *count > 1).map(|count| {
        let names = spt_core::buckets::generated(bucket, count);
        names.map(|names| names.into_iter().collect::<HashSet<_>>())
    });
    let several = several.transpose()?.unwrap_or_default();
    let item = &settings["item"]["input"]["file"];
    for list in [item, &settings["load"]["op"]["delete"]["input"]["file"]] {
        // The steps before it make those of the run.
        let Some(list) = list
            .as_str()
            .filter(|list| !Path::new(list).starts_with(home))
        else {
            continue;
        };
        let items = spt_data::ItemPlan::existing(base.values(), list)
            .and_then(spt_data::ItemPlan::open)
            .map_err(|e| format!("the list {list} {e}"))?;
        let buckets = items.buckets();
        let own = |name: &str| matches!(name, "") || name == bucket || several.contains(name);
        if let Some(other) = buckets.names().iter().find(|name| !own(name)) {
            return Err(format!(
                "the list {list} names objects of the bucket {other:?}, and this replay is for \
                 {bucket:?}"
            ));
        }
    }
    Ok(())
}

/// A private directory that stays.
fn temporary() -> Result<PathBuf, (u8, String)> {
    let mut dir = tempfile::Builder::new();
    dir.prefix("spt-replay-");
    #[cfg(unix)]
    dir.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
    let dir = dir.tempdir();
    let dir = dir.map_err(|e| failure(format!("cannot create a temporary directory: {e}")))?;
    Ok(dir.keep())
}

/// Write the files of a replay. Returns what the user is told about them.
fn write(
    dir: &Path,
    replay: &Replay,
    script: &str,
    defaults: Option<serde_json::Value>,
    run_id: i64,
) -> Result<String, String> {
    use spt_integrity::publish::Staged;
    fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    let save = |name: &str, content: &str| {
        let path = dir.join(name);
        let mut staged = Staged::new(dir).map_err(|e| e.to_string())?;
        let written = staged.file().write_all(content.as_bytes());
        written.map_err(|e| format!("{name}: {e}"))?;
        staged.replace(&path).map_err(|e| format!("{name}: {e}"))?;
        Ok::<_, String>(path.display().to_string())
    };
    let scenario = save(SCENARIO, script)?;
    let defaults = match defaults {
        Some(settings) => {
            let text = serde_yaml_ng::to_string(&settings).map_err(|e| e.to_string())?;
            save(DEFAULTS, &text)?
        }
        None => "in memory only".into(),
    };
    let now = stamp(SystemTime::now());
    let metadata = replay.metadata(&now, run_id.unsigned_abs());
    let metadata = save(METADATA, &metadata)?;
    Ok(format!(
        "\nGenerated files\n  Directory: {}\n  Scenario: {scenario}\n  Defaults: {defaults}\n  \
         Metadata: {metadata}\n",
        dir.display()
    ))
}

/// Ask the user, who has just read what the replay would do.
fn confirm() -> Result<(), String> {
    const TERMINAL: &str = if cfg!(windows) { "CONIN$" } else { "/dev/tty" };
    print("Replay is ready. Press Enter to start, or q/Esc then Enter to abort.\n".into());
    let terminal = File::options().read(true).write(true).open(TERMINAL);
    let terminal = terminal.map_err(|e| {
        format!(
            "replay confirmation requires an interactive terminal; \
             rerun with --headless or --generate-only: {e}"
        )
    })?;
    let mut line = Vec::new();
    BufReader::new(terminal.take(4096))
        .read_until(b'\n', &mut line)
        .map_err(|e| format!("read replay confirmation: {e}"))?;
    match line.trim_ascii() {
        // Without the key, the terminal has only closed its input.
        b"" if line.ends_with(b"\n") => Ok(()),
        b"q" | b"Q" | b"\x1b" => Err("replay aborted by user".into()),
        _ => Err("replay aborted; press Enter to start or q/Esc to abort".into()),
    }
}
