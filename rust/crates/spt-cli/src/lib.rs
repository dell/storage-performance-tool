//! Parse runs, status queries and verification requests without starting an engine or mutating the process environment.
mod args;
mod buckets;
pub mod delete;
mod hosts;
mod mixed;
pub mod nic_plan;
mod params;
mod parts;
mod plan;
mod range;
mod rdma;
pub mod replay;
mod retired;
mod selection;
pub mod status;
mod storage;
mod tables;
pub mod update;
pub mod verification;
pub mod verify;

use args::{Environment, Flags, Workload};
use clap::{ArgAction, CommandFactory, Parser};
use parts::{Parts, Whole};
pub use retired::without_log;
use serde_json::Value;
use spt_results::Params;
use std::{
    any::TypeId,
    path::{Path, PathBuf},
};

pub const EXIT_SUCCESS: u8 = 0;
pub const EXIT_FAILURE: u8 = 1;
pub const EXIT_ARGUMENT: u8 = 2;

// Intentionally no Debug/Serialize. In particular, engine_args carries credentials.
pub struct Run {
    /// Milliseconds since 1970, which distinguish it from other runs.
    pub id: i64,
    pub fleet: Option<verify::Verify>,
    /// Normalized host identities. Apply to the actual admitted subset.
    pub host_interfaces: std::collections::HashMap<String, Vec<String>>,
    /// Native home_dir. The engine writes log/<step-id>/ below this directory.
    pub output: PathBuf,
    /// What the results say about the run, as far as the options tell it.
    pub params: Params,
    pub steps: Vec<Step>,
    /// Private config setters. Pass in process only, before merging the step overlays.
    pub engine_args: Vec<String>,
    /// The generated steps select the S3-RDMA driver.
    pub rdma: bool,
    pub script: Option<PathBuf>,
    /// Private write inventory to remove after successful cleanup, before indexing.
    pub temporary_items: Option<PathBuf>,
    /// What to stage before and to prove after the steps of a verification.
    pub verification: Option<verification::Verification>,
    /// The step of a run that measures deletes, and the list it may need.
    pub deletion: Option<delete::Deletion>,
    pub headless: bool,
    pub minimal: bool,
    pub warnings: Vec<String>,
    /// What else to tell the user before the run.
    pub notes: Vec<String>,
    pub auto_terminate_seconds: u64,
    /// Where to serve the measurements.
    pub api_port: Option<u16>,
    pub trace: Option<Trace>,
    pub scenario: Generated,
}

/// A file for everything that the user gets to see.
pub struct Trace {
    pub path: PathBuf,
    pub append: bool,
}

/// What to do with the steps as a JavaScript scenario.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Generated {
    Nothing,
    /// Write it, and run the steps.
    Keep,
    Only,
}

pub struct Step {
    pub class: String,
    pub overlay: Value,
    /// What its loads add to these settings, if the class has several.
    pub loads: Vec<Value>,
    /// Before it starts.
    pub pause_seconds: u64,
    /// There is nothing to do if this list, which an earlier phase wrote, is
    /// empty.
    pub optional: Option<PathBuf>,
    /// It follows the others even if they have failed, and its own failure
    /// does not count.
    pub best_effort: bool,
}

impl Step {
    pub fn id(&self) -> Option<&str> {
        self.overlay["load"]["step"]["id"].as_str()
    }
}

pub fn help() -> String {
    command::<Flags>().render_long_help().to_string()
}

/// The options of a command. As in v5, each switch also takes a value, such as
/// `--verbose=false`.
fn command<T: CommandFactory>() -> clap::Command {
    T::command().mut_args(|arg| {
        if arg.get_value_parser().type_id() != TypeId::of::<bool>() {
            return arg;
        }
        // Those without a default can be absent, which `Option<bool>` tells.
        let plain = matches!(arg.get_action(), ArgAction::SetTrue);
        let plain = plain && arg.get_default_values().is_empty();
        let arg = arg
            .action(ArgAction::Set)
            .num_args(0..=1)
            .require_equals(true)
            .default_missing_value("true")
            .value_parser(args::boolean)
            .value_name("BOOL");
        match plain {
            true => arg.default_value("false").hide_default_value(true),
            false => arg,
        }
    })
}

fn read<T: Parser>(args: &[String]) -> Result<T, clap::Error> {
    T::from_arg_matches(&command::<T>().try_get_matches_from(args)?)
}

/// Takes argv after the executable name, including "run". Handle help before parsing.
/// Errors are safe to print and indicate an argument error (exit 2).
pub fn parse(args: &[String]) -> Result<Run, String> {
    let flags = flags(args)?;
    flags.resolve(Environment::load()?)
}

fn flags(args: &[String]) -> Result<Flags, String> {
    if args.first().map(String::as_str) != Some("run") {
        return Err(
            "expected spt run write, read, mixed, write-verify, read-verify, delete, list, tables, mock or --scenario FILE.js"
                .into(),
        );
    }
    read(args).map_err(|e| refused(&e, &Flags::command(), "run"))
}

/// Clap errors can quote unknown flags, values and positional arguments.
fn refused(error: &clap::Error, command: &clap::Command, name: &str) -> String {
    let arg = error
        .get(clap::error::ContextKind::InvalidArg)
        .map(ToString::to_string);
    // Such as `--minimal[=<BOOL>]`.
    let end = |c: char| c.is_whitespace() || "[=".contains(c);
    if let Some(flag) = arg.as_deref().and_then(|s| s.split(end).next())
        && command
            .get_arguments()
            .any(|a| a.get_long() == flag.strip_prefix("--") && a.get_long().is_some())
    {
        return format!("invalid or missing value for {flag}, see spt {name} --help");
    }
    format!("invalid {name} arguments, see spt {name} --help")
}

impl Flags {
    /// A run without any step yet, and the time in the names of its steps.
    fn begin(&mut self, env: &Environment) -> Result<(Run, String), String> {
        let mut warnings: Vec<_> = self.retired.check()?.into_iter().collect();
        let port = self.api_port.as_deref().filter(|port| !port.is_empty());
        let api_port = port.map(status::port).transpose()?;
        let trace = self.trace_file.take();
        let trace = trace.filter(|path| !path.as_os_str().is_empty());
        if self
            .workers
            .test_hosts
            .as_deref()
            .is_none_or(|v| v.trim().is_empty())
            && env.get("WORKER_HOSTS").is_some_and(|v| {
                !matches!(
                    v.to_ascii_lowercase().as_str(),
                    "localhost" | "127.0.0.1" | "::1" | "[::1]"
                )
            })
        {
            return Err(
                "use --test-hosts to select workers explicitly instead of WORKER_HOSTS".into(),
            );
        }
        let workers = verify::resolve(std::mem::take(&mut self.workers), env)?;
        let local = workers.hosts.len() == 1 && workers.hosts[0].local && workers.slice.is_none();
        let host_interfaces = if self.scenario.is_some() || self.workload == Some(Workload::Mock) {
            Default::default()
        } else {
            verify::host_overrides(&self.host_interfaces, env, &workers.hosts)?
        };
        let fleet = (!local).then_some(workers);
        let now = time::OffsetDateTime::now_utc();
        let stamp = format!(
            "{:04}{:02}{:02}.{:02}{:02}{:02}.{:03}",
            now.year(),
            u8::from(now.month()),
            now.day(),
            now.hour(),
            now.minute(),
            now.second(),
            now.millisecond()
        );
        let label = match self.label.trim() {
            "" => "mt".to_owned(),
            s => s
                .chars()
                .take(64)
                .map(|c| {
                    if c.is_ascii_alphanumeric() || "._-".contains(c) {
                        c
                    } else {
                        '_'
                    }
                })
                .collect(),
        };
        let given = self.log_dir.iter().chain(&self.results_dir);
        if given.into_iter().any(|dir| dir.as_os_str().is_empty()) {
            return Err("empty results directory".into());
        }
        let below = |root: &Path| root.join(format!("{label}-{stamp}"));
        let output = self
            .log_dir
            .take()
            .or_else(|| self.results_dir.take().map(|root| below(&root)))
            .or_else(|| env.get("SPT_LOG_DIR").map(PathBuf::from))
            .unwrap_or_else(|| below(Path::new("./results")));
        if !self.auto_results {
            warnings.push(
                "native runs always write results locally, ignoring --auto-results=false".into(),
            );
        }
        let run = Run {
            id: (now.unix_timestamp_nanos() / 1_000_000) as i64,
            fleet,
            host_interfaces,
            output,
            params: Params {
                label,
                ..Params::default()
            },
            steps: vec![],
            engine_args: vec![],
            rdma: false,
            script: None,
            temporary_items: None,
            verification: None,
            deletion: None,
            headless: self.headless,
            minimal: self.minimal,
            warnings,
            notes: vec![],
            auto_terminate_seconds: self.auto_terminate_seconds,
            api_port,
            trace: trace.map(|path| Trace {
                path,
                append: self.trace_append,
            }),
            scenario: match (self.generate_only, self.keep_scenario) {
                (true, _) => Generated::Only,
                (false, true) => Generated::Keep,
                _ => Generated::Nothing,
            },
        };
        Ok((run, stamp))
    }

    fn resolve(mut self, env: Environment) -> Result<Run, String> {
        let (mut run, stamp) = self.begin(&env)?;
        if self.output_dir.is_some() {
            let hint = "ignoring --output-dir, as results go below --results-dir";
            run.warnings.push(hint.into());
        }
        run.script = self.scenario.take();
        if let Some(path) = &run.script {
            if run.scenario != Generated::Nothing {
                return Err("--generate-only and --keep-scenario are for generated steps, not for --scenario".into());
            }
            if path
                .extension()
                .is_none_or(|ext| !ext.eq_ignore_ascii_case("js"))
            {
                return Err(
                    "only JavaScript (.js) scenarios are supported. Convert Groovy or Python to JS"
                        .into(),
                );
            }
            // No implicit S3 credentials or environment overrides for arbitrary scripts.
            run.engine_args = args::overrides(&self.engine_override)?;
            run.params.workload_type = "script".into();
            run.params.scenario_params.run_id = run.id;
            return Ok(run);
        }
        let workload = self.workload.ok_or(
            "expected write, read, mixed, write-verify, read-verify, delete, list, tables, mock or --scenario FILE.js",
        )?;
        let verification = self.verification_options(workload, &env)?;
        let deletion = self.deletion_options(workload)?;
        run.params.workload_type = workload.name();
        let threads = self
            .threads
            .or(env.parse("THREADS", self.threads.is_none())?)
            .unwrap_or(1);
        if !(1..=i32::MAX as u32).contains(&threads) {
            return Err("--threads must be a positive 32-bit integer".into());
        }
        run.engine_args
            .push("--output-metrics-average-period=1s".into());
        if workload == Workload::Mock
            && (self.interfaces.is_some()
                || !self.host_interfaces.is_empty()
                || self.slice_endpoints)
        {
            return Err("--interfaces requires an S3 workload".into());
        }
        if workload == Workload::Mock && !self.selection.settings()?.is_empty() {
            return Err("--endpoint-selection requires an S3 workload".into());
        }
        let target = if workload == Workload::Mock {
            self.rdma.check(self.s3_driver.as_deref(), &env)?;
            self.check_no_bucket_set(workload)?;
            None
        } else if workload == Workload::Tables {
            Some(self.table_service(&env, &mut run)?)
        } else {
            Some(self.s3(&env, &mut run, workload)?)
        };
        if self.engine_override.is_empty()
            && let Some(raw) = env.get("SPT_ENGINE_OVERRIDES")
        {
            self.engine_override = raw
                .split([';', '\r', '\n'])
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect();
        }
        if !self.bucket_set.bucket_metrics {
            run.engine_args
                .push("--output-metrics-bucket-enabled=false".into());
        }
        let overrides = args::overrides(&self.engine_override)?;
        self.check_random_objects(workload, &overrides)?;
        let parts = self.data_settings(&env, workload, &overrides, &mut run)?;
        if workload.verifies() {
            verification::check_overrides(&overrides)?;
        }
        if run
            .engine_args
            .iter()
            .any(|arg| arg.starts_with("--storage-net-interfaces="))
            && overrides
                .iter()
                .any(|arg| arg.starts_with("--storage-net-interfaces="))
        {
            return Err("choose either --interfaces or the storage.net.interfaces override".into());
        }
        if !run.host_interfaces.is_empty()
            && overrides.iter().any(|s| {
                s.starts_with("--storage-net-nodeInterfaces")
                    || s.starts_with("--storage-net-interfaces=")
            })
        {
            return Err("choose either --host-interfaces or engine interface overrides".into());
        }
        run.engine_args.extend(overrides);
        run.params.scenario_params =
            self.describe(&env, &run, (workload, target.as_ref(), threads))?;
        let label = run.params.label.clone();
        self.plan(
            &mut run,
            workload,
            target,
            threads,
            plan::Names {
                label: &label,
                stamp: &stamp,
            },
            plan::Options {
                verification,
                deletion,
                parts,
            },
        )?;
        let supplied = match (&run.verification, &run.deletion) {
            (Some(run), _) => matches!(run.source, verification::Source::Supplied(_)),
            (_, Some(run)) => run.supplied.is_some(),
            _ => false,
        };
        if supplied && run.scenario != Generated::Nothing {
            return Err("--generate-only and --keep-scenario need no --items-file for read-verify and delete, as only spt run can check such a list".into());
        }
        let cleans = |step: &Step| {
            let after = step.id().is_some_and(|id| id.ends_with("-cleanup"));
            after || (workload != Workload::Delete && step.class == "DeleteLoad")
        };
        run.params.scenario_params.cleanup = run.steps.iter().any(cleans)
            || (workload == Workload::Mock && run.steps.iter().any(|step| !step.loads.is_empty()));
        Ok(run)
    }

    fn data_settings(
        &self,
        env: &Environment,
        workload: Workload,
        overrides: &[String],
        run: &mut Run,
    ) -> Result<Parts, String> {
        if workload == Workload::Tables {
            return Ok(Parts::default());
        }
        if let Some(flag) = self.tables.given() {
            run.warnings.push(format!("ignoring {flag} outside tables"));
        }
        if workload != Workload::Mixed {
            if self.mixed.read_items_file.is_some() {
                run.warnings.push(
                    "ignoring --read-items-file outside mixed. Use --items-file for read".into(),
                );
            }
            if let Some(flag) = self.mixed.given().next() {
                run.warnings.push(format!("ignoring {flag} outside mixed"));
            }
        }
        let existing = self.items_file.is_some() || self.delete.delete_existing == Some(true);
        let whole = Whole::of(workload, existing, || self.mixed.whole());
        let objects = (self.object_size(workload), self.object_size.is_some());
        let parts = (self.parts).resolve(env, whole, objects, overrides, &mut run.warnings)?;
        if workload == Workload::WriteVerify && parts.apart {
            run.notes.push("Integrity notice: each multipart object is fully pre-hashed before multipart initiation.".into());
        }
        if let Some(name) = self.checksum.as_deref().or(env.get("SPT_CHECKSUM")) {
            const KNOWN: [&str; 5] = ["crc32", "crc32c", "sha1", "sha256", "crc64-nvme"];
            let name = name.trim().to_ascii_lowercase();
            if !name.is_empty() {
                if !KNOWN.contains(&name.as_str()) {
                    return Err(format!(
                        "invalid --checksum (SPT_CHECKSUM), it must be one of: {}",
                        KNOWN.join(", ")
                    ));
                }
                if workload == Workload::WriteVerify && (name != "sha256" || parts.apart) {
                    run.notes.push("Integrity notice: the selected transport checksum requires an additional payload digest pass; see integrity.performance.csv.".into());
                }
                run.engine_args.extend([
                    "--storage-checksum-enabled=true".into(),
                    format!("--storage-checksum-algorithm={name}"),
                ]);
            }
        }
        if let Some(percent) = self.object_data_compressibility.or(env.parse(
            "SPT_OBJECT_DATA_COMPRESSIBILITY",
            self.object_data_compressibility.is_none(),
        )?) {
            if !(0.0..=100.0).contains(&percent) {
                return Err("--object-data-compressibility must be between 0 and 100".into());
            }
            run.engine_args
                .push(format!("--item-data-input-compressibility={percent}"));
        }
        if let Some(dedupable) = self.object_data_dedupable.or(env.parse(
            "SPT_OBJECT_DATA_DEDUPABLE",
            self.object_data_dedupable.is_none(),
        )?) {
            run.engine_args
                .push(format!("--item-data-dedupable={dedupable}"));
        }
        Ok(parts)
    }
}

#[cfg(test)]
mod tests;
