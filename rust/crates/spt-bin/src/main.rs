mod controller;
mod deletion;
mod distributed;
mod generate;
mod nic_plan;
mod notices;
mod phases;
mod replay;
mod results;
mod scope;
mod status;
mod update;
mod verification;
mod verify;
mod worker;

use serde_json::json;
use spt_api::{ApiConfig, Server};
use spt_bin::{Allowed, CANCELLED, Scenario, StepError, build, validate_sizes};
use spt_config::Config;
use std::{
    env, fs,
    io::{self, Seek},
    net::{IpAddr, Ipv4Addr},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Runtime;

const HELP: &str = "Storage Performance Tool (native preview)
Usage: spt <command> [options]

  run       Local or distributed write, read, mixed, delete, list, tables, mock or JavaScript scenario
  engine    Run a step with --key=value engine flags and optional workers
  node      Start a REST listener with optional workers
  verify    Verify local or remote native worker sessions
  replay    Repeat the workload of an archived run on the S3 storage of today
  nic-plan  Inspect Linux network interfaces and plan IPv4 paths
  status    Show REST node readiness, run state and recent metrics
  results   Show the summary of a run, or list the runs of a directory
  update    Replace this executable with the latest release on GitHub
  version   Print build metadata (also -v or --version)";

fn main() -> ExitCode {
    let args = env::args().skip(1).collect::<Vec<_>>();
    match start(args) {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, message)) => {
            if !message.is_empty() {
                spt_tui::diagnostic(format!("spt: {message}"));
            }
            ExitCode::from(code)
        }
    }
}

type Outcome = Result<(), (u8, String)>;
fn argument(s: String) -> (u8, String) {
    (2, s)
}
fn failure(s: String) -> (u8, String) {
    (1, s)
}

fn step_error(error: StepError) -> (u8, String) {
    match error {
        StepError::Configuration(s) => argument(s),
        StepError::Execution(s) => failure(s),
    }
}

fn start(mut args: Vec<String>) -> Outcome {
    // All options of an engine are its settings.
    if matches!(args.first().map(String::as_str), Some("engine" | "node")) {
        return command(&args, None);
    }
    let warning = spt_cli::without_log(&mut args).map_err(argument)?;
    match args.first().map(String::as_str) {
        // Their warnings also belong into the trace.
        Some("run" | "replay") => command(&args, warning),
        _ => {
            if let Some(warning) = warning {
                spt_tui::diagnostic(format!("Warning: {warning}"));
            }
            command(&args, None)
        }
    }
}

fn command(args: &[String], warning: Option<String>) -> Outcome {
    let Some((name, rest)) = args.split_first() else {
        return Err(argument(HELP.into()));
    };
    let help = rest.iter().any(|s| matches!(s.as_str(), "-h" | "--help"));
    match name.as_str() {
        "--version" | "-v" | "version" if rest.is_empty() => {
            let b = build();
            println!(
                "spt version: {}\ncommit: {}\nbuilt: {}",
                b.version, b.revision, b.build_time
            );
        }
        "version" if rest == ["--json"] => println!("{}", json!(build())),
        "version" if help => println!("Usage: spt version [--json]"),
        "help" | "--help" | "-h" => println!("{HELP}"),
        "run" if help => println!("{}", spt_cli::help()),
        "run" => {
            let mut run = spt_cli::parse(args).map_err(argument)?;
            run.warnings.splice(..0, warning);
            return execute(run, None);
        }
        "replay" if help => println!("{}", spt_cli::replay::help()),
        "replay" => return replay::run(args, warning),
        "verify" if help => println!("{}", spt_cli::verify::help()),
        "verify" => return verify::run(args),
        "nic-plan" if help => println!("{}", spt_cli::nic_plan::help()),
        "nic-plan" => return nic_plan::run(args),
        "status" if help => println!("{}", spt_cli::status::help()),
        "status" => return status::run(args),
        "results" if help => println!("{}", results::USAGE),
        "results" => return results::show(rest),
        "update" if help => println!("{}", spt_cli::update::help()),
        "update" => return update::run(args),
        "engine" | "node" if help && !rest.iter().any(|s| s == "--worker-session") => println!(
            "Usage: spt {name} [--log-dir DIR] [--api-bind IP] [--api-port PORT] [--test-hosts LIST] [--cgroup-slice NAME.slice] [--key=value ...]\nUse --run-scenario=FILE.js or --load-op-limit-count=N for standalone execution.\nWith explicit --test-hosts, use --ssh-config FILE, --worker-stage-dir DIR, --min-hosts N or --cgroup-slice NAME.slice for workers. Node submissions support inline mock scenarios only.\nNon-loopback listeners require SPT_API_TOKEN.\n--cgroup-slice requires Linux with unified cgroup v2 and permission to create a system scope."
        ),
        "engine" | "node" => return standalone(rest, name == "node"),
        _ => return Err(argument(HELP.into())),
    }
    Ok(())
}

fn control() -> Result<Runtime, (u8, String)> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .map_err(|_| failure("cannot start control runtime".into()))
}

async fn signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// What becomes true once the user wants an end.
fn cancellation(rt: &Runtime) -> Arc<AtomicBool> {
    let flag = Arc::new(AtomicBool::new(false));
    let stop = flag.clone();
    rt.spawn(async move {
        signal().await;
        stop.store(true, Relaxed);
    });
    flag
}

fn read_script(path: &Path) -> Result<String, (u8, String)> {
    spt_js::validate_path(path).map_err(argument)?;
    let metadata = path
        .metadata()
        .map_err(|_| failure("cannot open scenario".into()))?;
    if !metadata.is_file() || metadata.len() > 1024 * 1024 {
        return Err(failure("expected a JavaScript file up to 1 MiB".into()));
    }
    let source =
        fs::read_to_string(path).map_err(|_| failure("cannot read JavaScript scenario".into()))?;
    spt_js::validate(&source)
        .map_err(|_| failure("JavaScript scenario failed (syntax error)".into()))?;
    Ok(source)
}

fn script(s: &Scenario, source: &str) -> Result<(), String> {
    s.script(source).map_err(script_error)
}

fn script_error(error: String) -> String {
    match &*error {
        CANCELLED | spt_js::CANCELLED => CANCELLED.into(),
        _ => format!("scenario failed ({error})"),
    }
}

fn init(config: &mut Config, id: i64) -> Result<(), String> {
    config.merge(&json!({"run":{"id":id,"version":env!("CARGO_PKG_VERSION")}}))
}

fn run_id() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// The settings that all steps of a run share.
fn configure(run: &spt_cli::Run) -> Result<Config, (u8, String)> {
    let mut base = Config::load_local().map_err(argument)?;
    base.apply_args(&run.engine_args).map_err(argument)?;
    validate_sizes(&base).map_err(argument)?;
    init(&mut base, run.id).map_err(argument)?;
    Ok(base)
}

/// `allowed` restricts the objects of a replay.
fn execute(mut run: spt_cli::Run, allowed: Option<Arc<Allowed>>) -> Outcome {
    trace(&mut run)?;
    warn(&run);
    if !run.notes.is_empty() {
        spt_tui::diagnostic(run.notes.join("\n"));
    }
    let base = configure(&run)?;
    let source = run.script.as_deref().map(read_script).transpose()?;
    let rt = control()?;
    let mut scenario = Scenario {
        base,
        home: run.output.clone(),
        trusted: true,
        cancel: cancellation(&rt),
        publish: Arc::new(|_| {}),
        allowed,
    };
    notices::before(&scenario, &run);
    if let Some(options) = run.fleet.take() {
        let source = source.as_deref();
        let result = distributed::run(&rt, &mut scenario, &mut run, &options, source);
        rt.shutdown_timeout(Duration::from_secs(3));
        return result;
    }
    // Never create seed objects for a statically invalid read or cleanup.
    // JavaScript supplies steps dynamically and is validated at each callback.
    let mut steps = run
        .steps
        .iter()
        .map(|step| {
            let step = scenario.validate(&step.class, &step.overlay, &step.loads);
            step.map(Some)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(step_error)?;
    if generate::scenario(&run, &scenario.base, None)? {
        return Ok(());
    }
    let listener = listen(&rt, &run, &scenario)?;
    verification::stage(&run, &scenario.cancel)?;
    let _input = deletion::stage(&run, &scenario.cancel)?;
    let display = Arc::new(spt_tui::Display::new(run.headless, run.minimal));
    let ui = display.clone();
    let ledger = Arc::new(results::Ledger::default());
    ledger.stop_after(rt.handle(), run.auto_terminate_seconds, &scenario.cancel);
    let (kept, served) = (ledger.clone(), listener.as_ref().map(|l| l.publish.clone()));
    scenario.publish = Arc::new(move |row| {
        kept.keep(&row);
        ui.update(&row);
        if let Some(served) = &served {
            served(row);
        }
    });
    let result = (|| -> Outcome {
        if let Some(source) = &source {
            return script(&scenario, source).map_err(failure);
        }
        phases::run(&run, &scenario.cancel, |i, settings| {
            let planned = &run.steps[i];
            let step = match settings {
                Some(settings) => scenario.validate(&planned.class, &settings, &planned.loads),
                None => Ok(steps[i].take().expect("a phase is executed once")),
            };
            step.and_then(|step| step.prepare_until(&scenario.cancel))
                .map_err(step_error)?
                .execute(&scenario.cancel, &scenario.publish)
                .map_err(failure)
        })?;
        remove_temporary_items(&run)
    })();
    let known = (&*ledger, &*scenario.cancel);
    let source = source.as_deref();
    let (result, report) = results::conclude(&rt, &mut run, known, source, result);
    display.finish(result.is_ok(), &run.output);
    if !report.is_empty() {
        spt_tui::report(report);
    }
    result
}

fn warn(run: &spt_cli::Run) {
    if !run.warnings.is_empty() {
        spt_tui::diagnostic(format!("Warning: {}", run.warnings.join("\nWarning: ")));
    }
}

/// Let the user have a copy of the output, if they want one.
fn trace(run: &mut spt_cli::Run) -> Outcome {
    let Some(trace) = run.trace.take() else {
        return Ok(());
    };
    let (file, new) = open_trace(&trace).map_err(|e| {
        let path = trace.path.display();
        failure(format!("cannot open the trace file {path}: {e}"))
    })?;
    let _ = spt_js::COPY.set(spt_tui::note);
    spt_tui::trace(file, new);
    Ok(())
}

/// The file, and whether it is empty.
fn open_trace(trace: &spt_cli::Trace) -> io::Result<(fs::File, bool)> {
    if let Some(parent) = trace.path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut options = fs::OpenOptions::new();
    // Reading shows what is in the very file that this writes. Not all devices allow it,
    // and nobody has to allow it for an empty file.
    let known = fs::metadata(&trace.path);
    let known = known.is_ok_and(|file| !file.is_file() || file.len() == 0);
    options.create(true).write(true);
    options.append(trace.append).read(!known);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Opening a pipe that nobody reads would never end.
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits() as i32);
    }
    let mut file = options.open(&trace.path)?;
    let metadata = file.metadata()?;
    // The user may have named a scenario, or the evidence of another run.
    let old = metadata.is_file() && metadata.len() > 0;
    if old {
        if !spt_tui::is_trace(&file)? {
            return Err(io::Error::other(
                "it exists and is no trace, so choose another name",
            ));
        }
        if !trace.append {
            file.set_len(0)?;
            file.rewind()?;
        }
    }
    #[cfg(unix)]
    if !metadata.is_file() {
        use rustix::fs::{OFlags, fcntl_getfl, fcntl_setfl};
        fcntl_setfl(&file, fcntl_getfl(&file)? - OFlags::NONBLOCK)?;
    }
    Ok((file, !(old && trace.append)))
}

/// Serve the measurements of a run until the returned value is gone.
fn listen(
    rt: &Runtime,
    run: &spt_cli::Run,
    scenario: &Scenario,
) -> Result<Option<Listener>, (u8, String)> {
    let Some(port) = run.api_port else {
        return Ok(None);
    };
    let (schema, log) = (scenario.base.schema().clone(), run.output.join("log"));
    let mut api = ApiConfig::new(build(), schema, scenario.base.redacted(), log);
    api.bind.set_port(port);
    api.bearer_token = env::var("SPT_API_TOKEN").ok();
    Listener::open(rt, api, run.id).map(Some)
}

/// What answers questions about the measurements while this process has some.
struct Listener {
    publish: spt_api::Publisher,
    end: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Listener {
    fn open(rt: &Runtime, api: ApiConfig, id: i64) -> Result<Self, (u8, String)> {
        let server = rt.block_on(Server::bind_metrics(api, id));
        let (server, publish) = server.map_err(|e| failure(e.to_string()))?;
        let (end, ended) = tokio::sync::oneshot::channel();
        let task = rt.spawn(server.serve(async {
            let _ = ended.await;
        }));
        Ok(Self { publish, end, task })
    }

    fn close(self, rt: &Runtime) -> Outcome {
        let _ = self.end.send(());
        rt.block_on(self.task)
            .map_err(|_| failure("metrics server stopped unexpectedly".into()))?
            .map_err(|e| failure(e.to_string()))
    }
}

fn remove_temporary_items(run: &spt_cli::Run) -> Outcome {
    if let Some(path) = &run.temporary_items {
        fs::remove_file(path).map_err(|_| failure("cannot remove temporary inventory".into()))?;
    }
    Ok(())
}

struct Options {
    slice: Option<scope::Slice>,
    fleet: Option<spt_cli::verify::Verify>,
    home: PathBuf,
    bind: IpAddr,
    port: Option<u16>,
    engine: Vec<String>,
}

fn options(args: &[String]) -> Result<Options, String> {
    let mut home = env::var_os("SPT_LOG_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("results"));
    let mut bind = Ipv4Addr::LOCALHOST.into();
    let mut port = None;
    let mut slice = None;
    let mut workers = vec!["workers".to_owned()];
    let mut engine = vec![];
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let (name, inline) = arg
            .split_once('=')
            .map_or((arg.as_str(), None), |(name, v)| (name, Some(v)));
        if matches!(
            name,
            "--log-dir"
                | "--api-bind"
                | "--api-port"
                | "--cgroup-slice"
                | "--test-hosts"
                | "--ssh-config"
                | "--min-hosts"
                | "--worker-stage-dir"
        ) {
            let value = inline
                .or_else(|| args.next().map(String::as_str))
                .filter(|s| !s.is_empty() && !s.starts_with("--"))
                .ok_or("missing native option value")?;
            match name {
                "--cgroup-slice" => {
                    if slice.is_some() {
                        return Err("duplicate --cgroup-slice".into());
                    }
                    slice = Some(value);
                }
                "--test-hosts" | "--ssh-config" | "--min-hosts" | "--worker-stage-dir" => {
                    workers.push(format!("{name}={value}"));
                }
                "--log-dir" => home = PathBuf::from(value),
                "--api-bind" => bind = value.parse().map_err(|_| "invalid --api-bind")?,
                _ => port = Some(value.parse().map_err(|_| "invalid --api-port")?),
            }
        } else {
            engine.push(arg.clone());
        }
    }
    let fleet = if workers.len() > 1 {
        if let Some(name) = slice.take() {
            workers.push(format!("--cgroup-slice={name}"));
        }
        Some(spt_cli::verify::explicit(&workers)?)
    } else {
        None
    };
    Ok(Options {
        fleet,
        slice: slice.map(scope::Slice::parse).transpose()?,
        home,
        bind,
        port,
        engine,
    })
}

fn standalone(args: &[String], node: bool) -> Outcome {
    let scoped = args.first().is_some_and(|arg| arg == scope::REENTRY);
    let args = &args[usize::from(scoped)..];
    if let [flag, rest @ ..] = args
        && flag == "--worker-session"
    {
        if !node {
            return Err(argument("--worker-session requires node".into()));
        }
        return worker::start(rest, scoped);
    }
    let opts = options(args).map_err(argument)?;
    if scoped && opts.slice.is_none() {
        return Err(argument("missing --cgroup-slice".into()));
    }
    let mut base = if node {
        Config::load()
    } else {
        Config::load_local()
    }
    .map_err(argument)?;
    if !node {
        for (key, var) in [("uid", "S3_ACCESS_KEY"), ("secret", "S3_SECRET_KEY")] {
            if let Ok(value) = env::var(var) {
                base.merge(&json!({"storage":{"auth":{(key):value}}}))
                    .map_err(argument)?;
            }
        }
    }
    base.apply_args(&opts.engine).map_err(argument)?;
    validate_sizes(&base).map_err(argument)?;
    if let Some(slice) = opts.slice {
        slice
            .enter(scoped)
            .map_err(|message| failure(message.into()))?;
    }
    let id = base.values()["run"]["id"]
        .as_i64()
        .filter(|n| *n != 0)
        .unwrap_or_else(run_id);
    init(&mut base, id).map_err(argument)?;
    let mut api = ApiConfig::new(
        build(),
        base.schema().clone(),
        base.redacted(),
        opts.home.join("log"),
    );
    api.bind.set_ip(opts.bind);
    if let Some(p) = opts.port {
        api.bind.set_port(p);
    }
    api.bearer_token = env::var("SPT_API_TOKEN").ok();
    let rt = control()?;
    if node {
        return rt.block_on(async move {
            let server = Server::bind(api, move |request, cancel, publish| {
                spt_integrity::Completion::forget();
                let mut config = base.clone();
                config.merge(&request.config)?;
                config.apply_args(&request.args)?;
                init(&mut config, request.run_id)?;
                let scenario = Scenario {
                    base: config,
                    home: opts.home.clone(),
                    trusted: false,
                    cancel,
                    publish,
                    allowed: None,
                };
                if let Some(workers) = &opts.fleet {
                    // Reject disallowed base settings before opening any worker channel.
                    // The final overlay is checked again for every script step.
                    scenario.check_base().map_err(StepError::message)?;
                    if let Some(source) = request.scenario.as_deref() {
                        spt_js::validate(source)
                            .map_err(|_| "JavaScript scenario failed (syntax error)")?;
                    }
                    return distributed::dispatch(
                        &tokio::runtime::Handle::current(),
                        &scenario,
                        workers,
                        request.scenario.as_deref(),
                    )
                    .map_err(|(_, e)| e);
                }
                match request.scenario {
                    Some(source) => scenario.script(&source),
                    None => scenario.step("Load", &json!({})),
                }
            })
            .await
            .map_err(|e| failure(e.to_string()))?;
            eprintln!(
                "SPT node listening on {}",
                server.local_addr().map_err(|e| failure(e.to_string()))?
            );
            server
                .serve(signal())
                .await
                .map_err(|e| failure(e.to_string()))
        });
    }
    let mut scenario = Scenario {
        base,
        home: opts.home,
        trusted: true,
        cancel: cancellation(&rt),
        publish: Arc::new(|_| {}),
        allowed: None,
    };
    let path = scenario.base.values()["run"]["scenario"]
        .as_str()
        .filter(|s| !s.is_empty());
    enum Source<'a> {
        Fleet(
            spt_cli::verify::Verify,
            Option<String>,
            distributed::Preflight<'a>,
        ),
        Script(String),
        Step(Box<spt_bin::PreparedStep>),
    }
    let resolved;
    let prepared = if let Some(workers) = opts.fleet {
        let source = path.map(|path| read_script(Path::new(path))).transpose()?;
        resolved = distributed::resolve_steps(&scenario, None, &workers, source.as_deref())?;
        let checked = distributed::preflight(&resolved, &scenario, &workers)?;
        Source::Fleet(workers, source, checked)
    } else {
        match path {
            Some(path) => Source::Script(read_script(Path::new(path))?),
            None => Source::Step(Box::new(
                scenario.prepare("Load", &json!({})).map_err(step_error)?,
            )),
        }
    };
    let listener = opts.port.map(|_| Listener::open(&rt, api, id));
    let listener = listener.transpose()?;
    if let Some(listener) = &listener {
        scenario.publish = listener.publish.clone();
    }
    let result = match prepared {
        Source::Fleet(workers, source, validated) => {
            validated.dispatch(rt.handle(), &scenario, None, &workers, source.as_deref())
        }
        Source::Step(step) => step
            .execute(&scenario.cancel, &scenario.publish)
            .map_err(failure),
        Source::Script(source) => script(&scenario, &source).map_err(failure),
    };
    if let Some(listener) = listener {
        listener.close(&rt)?;
    }
    result
}
