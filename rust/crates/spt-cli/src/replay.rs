//! Options of `spt replay`, which runs the workload of an archived run on the
//! storage of today. The caller gets the archive and converts it, as nothing
//! in here uses the network.
use crate::{Environment, Flags, Generated, Run, args, refused, retired};
use clap::{Arg, Command, FromArgMatches, Parser, parser::ValueSource, value_parser};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "spt replay",
    bin_name = "spt replay",
    about = "Repeat the workload of an archived run of SPT or Mongoose on the S3 storage of today. Endpoints, credentials, bucket and hosts are never those of the archive, except for the name of the bucket if you give none.",
    args_override_self = true
)]
struct Options {
    /// HTTP(S) URL of the folder that has the launch script and the scenario of the run.
    #[arg(long, value_name = "URL")]
    from: Option<String>,
    #[command(flatten)]
    run: Flags,
}

/// The workload type in the results of a replay.
pub const NAME: &str = "replay";

/// The options of a run that a replay has too. The archive decides the rest.
fn is_option(name: &str) -> bool {
    const KNOWN: [&str; 29] = [
        "access_key",
        "api_port",
        "auth_version",
        "auto_results",
        "auto_terminate_seconds",
        "bucket",
        "cgroup_slice",
        "endpoints",
        "from",
        "generate_only",
        "headless",
        "help",
        "host_interfaces",
        "interfaces",
        "label",
        "log_dir",
        "min_hosts",
        "minimal",
        "output_dir",
        "provision_target_bucket",
        "region",
        "results_dir",
        "s3_driver",
        "secret_key",
        "slice_endpoints",
        "test_hosts",
        "trace_append",
        "trace_file",
        "verbose",
    ];
    let of_group = ["dns_", "endpoint_", "rdma_"];
    KNOWN.contains(&name)
        || of_group.iter().any(|group| name.starts_with(group))
        || retired::NAMES.contains(&name)
        || matches!(name, "use_rdma" | "ssh_config" | "worker_stage_dir")
}

fn command() -> Command {
    let adapt = |arg: Arg| {
        match arg.get_id().as_str() {
        // The one of a run is required.
        "workload" => Arg::new("workload")
            .value_parser(value_parser!(args::Workload))
            .hide(true),
        "label" => arg.default_value(NAME),
        "generate_only" => arg.help(
            "Write the scenario, the settings and the report of the replay, and run nothing.",
        ),
        "output_dir" => arg.hide(false).value_name("DIR").help(
            "Directory for these files (default: that of the results, or a temporary one with --generate-only).",
        ),
        name if is_option(name) => arg,
        _ => arg.hide(true),
    }
    };
    crate::command::<Options>().mut_args(adapt)
}

pub fn help() -> String {
    command().render_long_help().to_string()
}

fn options(given: &[String]) -> Result<Options, String> {
    let command = command();
    let matches = command.clone().try_get_matches_from(given);
    let matches = matches.map_err(|e| refused(&e, &command, "replay"))?;
    for arg in command.get_arguments() {
        let id = arg.get_id().as_str();
        let given = matches.value_source(id) == Some(ValueSource::CommandLine);
        if given && !is_option(id) {
            return Err(match arg.get_long() {
                Some(flag) => {
                    format!("--{flag} does not apply to replay, as the archive decides it")
                }
                None => "replay takes its workload from the archive, see spt replay --help".into(),
            });
        }
    }
    Options::from_arg_matches(&matches).map_err(|e| refused(&e, &command, "replay"))
}

/// How requests get to the endpoints, as far as somebody has said it. The
/// limits are in milliseconds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Selection {
    pub mode: Option<String>,
    pub dns_timeout: Option<i32>,
    pub connect_timeout: Option<i32>,
}

/// What is known of a replay before anybody has read the archive. Like a run,
/// it has credentials.
pub struct Replay {
    pub from: String,
    pub generate_only: bool,
    pub output_dir: Option<PathBuf>,
    /// The names of the steps end with the time.
    pub stamp: String,
    pub endpoints: Vec<String>,
    /// That of the user, if any.
    pub bucket: Option<String>,
    /// The value of `storage.driver.type`.
    pub driver: &'static str,
    /// What the user has chosen.
    pub selection: Selection,
    /// Without a script and its steps.
    pub run: Run,
    flags: Flags,
    env: Environment,
    /// About the options themselves.
    warnings: Vec<String>,
    /// The keys that the user has not given.
    missing: Vec<&'static str>,
}

/// What the archive decides.
pub struct Workload {
    pub script: PathBuf,
    pub bucket: String,
    pub step_ids: Vec<String>,
    /// What all steps have in common. The rest is empty or 0.
    pub size: String,
    pub concurrency: u32,
    pub duration: String,
    pub count: u64,
    /// What the user has not chosen.
    pub selection: Selection,
}

/// Takes argv after the executable name, including "replay". Handle help before
/// parsing. Errors are safe to print and indicate an argument error (exit 2).
pub fn parse(args: &[String]) -> Result<Replay, String> {
    resolve(options(args)?, Environment::load()?)
}

fn resolve(options: Options, env: Environment) -> Result<Replay, String> {
    let Options {
        from,
        run: mut flags,
    } = options;
    let output_dir = flags.output_dir.take();
    let from = from.unwrap_or_default();
    if from.trim().is_empty() {
        return Err("--from URL is required".into());
    }
    if output_dir
        .as_ref()
        .is_some_and(|dir| dir.as_os_str().is_empty())
    {
        return Err("empty --output-dir".into());
    }
    let (mut run, stamp) = flags.begin(&env)?;
    run.params.workload_type = NAME.into();
    let generate_only = run.scenario == Generated::Only;
    let warnings = run.warnings.clone();
    let mut missing = Vec::new();
    if generate_only {
        // Nobody uses them, and no file has them.
        for (flag, variable, name) in [
            (&mut flags.access_key, "S3_ACCESS_KEY", "access"),
            (&mut flags.secret_key, "S3_SECRET_KEY", "secret"),
        ] {
            let given = flag.as_deref().or(env.get(variable)).unwrap_or_default();
            if given.is_empty() {
                *flag = Some("unknown".into());
                missing.push(name);
            }
        }
    }
    let bucket = flags.one_base(&env, args::Workload::Write, 1)?.bucket;
    // Without a mode of the user, that of the archive decides what the other
    // options of a selection mean.
    let selection = flags.selection.known()?;
    let all = match selection.mode {
        Some(_) => None,
        None => Some(std::mem::take(&mut flags.selection)),
    };
    let driver = flags.connect(&env, &mut run)?.name();
    if let Some(all) = all {
        flags.selection = all;
    }
    let endpoints = flags.given_endpoints(&env)?;
    Ok(Replay {
        from,
        generate_only,
        output_dir,
        stamp,
        endpoints: endpoints.into_iter().map(str::to_owned).collect(),
        bucket,
        driver,
        selection,
        run,
        flags,
        env,
        warnings,
        missing,
    })
}

impl Replay {
    /// What the reader of a generated replay has to know.
    pub fn notes(&self) -> impl Iterator<Item = String> {
        self.missing
            .iter()
            .map(|name| format!("local S3 {name} key not set; a run of this replay needs one"))
    }

    /// The run of the archived workload.
    pub fn run(self, workload: Workload) -> Result<Run, String> {
        let Self {
            mut run,
            mut flags,
            env,
            driver,
            warnings,
            ..
        } = self;
        // It can have another way to the endpoints now.
        run.engine_args.clear();
        run.warnings = warnings;
        run.notes.clear();
        flags.selection.add(workload.selection);
        flags.connect(&env, &mut run)?;
        run.engine_args.extend([
            "--output-metrics-average-period=1s".into(),
            "--output-metrics-bucket-enabled=false".into(),
            "--item-data-dedupable=true".into(),
        ]);
        let threads = workload.concurrency.max(1);
        run.engine_args
            .push(format!("--storage-driver-limit-concurrency={threads}"));
        let mut given = spt_results::Workload {
            run_id: run.id,
            threads: workload.concurrency.into(),
            bucket: workload.bucket,
            object_size: workload.size,
            object_count: workload.count,
            duration: workload.duration,
            ..Default::default()
        };
        flags.describe_storage(&env, &run, driver, &mut given)?;
        run.params.scenario_params = given;
        run.params.expected_step_ids = workload.step_ids;
        run.script = Some(workload.script);
        Ok(run)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replay(line: &str, env: &[(&str, &str)]) -> Result<Replay, String> {
        let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
        let env = env
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()));
        resolve(options(&args)?, Environment(env.collect()))
    }

    const KEYS: [(&str, &str); 3] = [
        (
            "S3_ENDPOINTS",
            "http://192.0.2.1:9020,http://192.0.2.2:9020",
        ),
        ("S3_ACCESS_KEY", "one"),
        ("S3_SECRET_KEY", "two"),
    ];

    fn workload() -> Workload {
        Workload {
            script: "replay-scenario.js".into(),
            bucket: "then".into(),
            step_ids: vec!["replay-1-create".into()],
            size: "1KB".into(),
            concurrency: 8,
            duration: String::new(),
            count: 5,
            selection: Selection::default(),
        }
    }

    #[test]
    fn the_archive_decides_the_workload() {
        let it = replay("replay --from http://x/ --headless --auth-version 2", &KEYS).unwrap();
        assert_eq!((it.bucket.as_deref(), it.driver), (None, "s3"));
        assert!(it.run.output.starts_with("results") || it.run.output.starts_with("./results"));
        assert_eq!(it.run.params.label, "replay");
        let run = it.run(workload()).unwrap();
        for arg in [
            "--storage-net-node-addrs=192.0.2.1,192.0.2.2",
            "--storage-auth-version=2",
            "--storage-driver-limit-concurrency=8",
        ] {
            assert!(run.engine_args.iter().any(|one| one == arg), "{arg}");
        }
        let given = &run.params.scenario_params;
        assert_eq!((given.threads, &*given.bucket), (8, "then"));
        assert_eq!(run.params.expected_step_ids, ["replay-1-create"]);
        for (line, part) in [
            ("replay", "--from URL is required"),
            ("replay --from x --threads 4", "--threads does not apply"),
            (
                "replay --from x write",
                "takes its workload from the archive",
            ),
            (
                "replay --from x --scenario a.js",
                "--scenario does not apply",
            ),
            (
                "replay --from x --bucket-count 4",
                "--bucket-count does not",
            ),
            ("replay --from x --spt-image y", "runs natively"),
            (
                "replay --from x --auth-version y",
                "value for --auth-version",
            ),
            ("replay --from x --secret", "invalid replay arguments"),
        ] {
            let error = replay(line, &KEYS).err().unwrap();
            assert!(error.contains(part), "{line}: {error}");
        }
        let error = replay("replay --from x", &KEYS[..1]).err().unwrap();
        assert!(error.contains("missing --access-key"), "{error}");
        let it = replay("replay --from x --generate-only", &KEYS[..2]).unwrap();
        assert_eq!(it.notes().count(), 1);
    }

    #[test]
    fn a_selection_has_parts_of_both() {
        let of = |line: &str, mode: Option<&str>| {
            let mut it = workload();
            it.selection = Selection {
                mode: mode.map(str::to_owned),
                dns_timeout: None,
                // It belongs to the mode.
                connect_timeout: mode.filter(|_| !line.contains("default")).map(|_| 700),
            };
            let run = replay(&format!("replay --from x {line}"), &KEYS)?.run(it)?;
            let args = run.engine_args.into_iter();
            Ok::<_, String>(
                args.filter(|arg| arg.contains("-endpoint-"))
                    .collect::<Vec<_>>(),
            )
        };
        let set = |name: &str, value: &str| format!("--storage-net-endpoint-{name}={value}");
        assert_eq!(of("", None), Ok(Vec::new()));
        assert_eq!(
            of("", Some("round-robin")),
            Ok(vec![
                set("selection", "round-robin"),
                set("connect-timeoutMilliSec", "700")
            ])
        );
        assert_eq!(
            of(
                "--endpoint-hostname s3.test --endpoint-connect-timeout 2s",
                Some("round-robin")
            ),
            Ok(vec![
                set("selection", "round-robin"),
                set("hostname", "s3.test"),
                set("connect-timeoutMilliSec", "2000")
            ])
        );
        assert!(
            of("--endpoint-connect-timeout 2s", None)
                .unwrap_err()
                .contains("requires")
        );
        assert!(
            of("--endpoint-connect-timeout 2", None)
                .unwrap_err()
                .contains("--endpoint-connect")
        );
        assert_eq!(
            of("--endpoint-selection default", Some("round-robin")),
            Ok(Vec::new())
        );
    }
}
