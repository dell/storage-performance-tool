//! `write-verify` and `read-verify` prove that stored objects still have the
//! bytes that SPT wrote. The caller runs the steps, then judges the evidence.
use crate::{Environment, Flags, Workload, args, parts::Parts, plan::Plan};
use clap::{Args, ValueEnum};
use serde_json::{Value, json};
use std::path::PathBuf;

/// Names the command line as the producer of a supplied manifest.
pub const STAGER: &str = "spt-cli-items-stager-v1";
pub const WRITTEN: &str = "written.csv";
pub const INPUT: &str = "verify-input.csv";
pub const VERIFIED: &str = "verified.csv";

/// The evidence of one verification run, by the steps that leave it.
pub struct Verification {
    pub source: Source,
    /// The READ step. Absent when the readback is deferred.
    pub reader: Option<String>,
    pub allow_empty: bool,
    /// Failed objects to name on the console.
    pub console_failures: usize,
}

/// Where the objects to verify come from.
pub enum Source {
    /// A CREATE step of this run.
    Written(String),
    /// A LIST step of this run.
    Listed(String),
    /// The user's manifest. Copy it to `INPUT` in the results before the READ.
    Supplied(PathBuf),
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub(super) enum Versions {
    Current,
    All,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub(super) enum Tier {
    Image,
    Payload,
}

#[derive(Args)]
pub(super) struct IntegrityFlags {
    /// read-verify, the object versions to discover (default current).
    #[arg(long)]
    pub versions: Option<Versions>,
    /// write-verify, stop after the writes and verify them in a later run (SPT_DEFER_VERIFICATION).
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub defer_verification: Option<bool>,
    /// read-verify, accept that no object was selected.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub allow_empty_selection: Option<bool>,
    /// Failed objects to name on the console (SPT_INTEGRITY_MAX_CONSOLE_FAILURES, default 20).
    #[arg(long)]
    pub integrity_max_console_failures: Option<usize>,
    // Native workers always run one checked executable, so both tiers hold.
    #[arg(long, hide = true)]
    pub integrity_runtime_identity_tier: Option<Tier>,
}

#[derive(Default)]
pub(super) struct Options {
    defer: bool,
    all_versions: bool,
    allow_empty: bool,
    console_failures: usize,
}

/// Settings that would change what a verification reads or compares.
const EXCLUDED: [&str; 8] = [
    "item-data-input-file",
    "item-input-file",
    "item-data-ranges-concat",
    "item-data-ranges-random",
    "item-data-ranges-fixed",
    "load-op-recycle-mode",
    "load-op-recycle-content-update",
    "load-op-type",
];

pub(super) fn check_overrides(overrides: &[String]) -> Result<(), String> {
    for path in overrides.iter().filter_map(|arg| {
        arg.strip_prefix("--")?
            .split_once('=')
            .map(|(path, _)| path)
    }) {
        if EXCLUDED.contains(&path) {
            return Err(format!(
                "engine override {} is excluded from verification workloads",
                path.replace('-', ".")
            ));
        }
    }
    Ok(())
}

pub(super) fn refuse(flags: &[(&str, bool)], workload: Workload) -> Result<(), String> {
    match flags.iter().find(|(_, given)| *given) {
        Some((flag, _)) => Err(format!("{flag} is not supported for {}", workload.name())),
        None => Ok(()),
    }
}

impl Flags {
    pub(super) fn verification_options(
        &self,
        workload: Workload,
        env: &Environment,
    ) -> Result<Options, String> {
        let flags = &self.integrity;
        let given = |key: &str| env.get(key).is_some();
        let defer = args::switch(flags.defer_verification, env, "SPT_DEFER_VERIFICATION")?;
        if workload != Workload::WriteVerify {
            refuse(
                &[(
                    "--defer-verification",
                    flags.defer_verification.is_some() || defer == Some(true),
                )],
                workload,
            )?;
        }
        if workload != Workload::ReadVerify {
            refuse(
                &[
                    ("--versions", flags.versions.is_some()),
                    (
                        "--allow-empty-selection",
                        flags.allow_empty_selection.is_some(),
                    ),
                ],
                workload,
            )?;
        }
        if !workload.verifies() {
            refuse(
                &[
                    (
                        "--integrity-max-console-failures",
                        flags.integrity_max_console_failures.is_some(),
                    ),
                    (
                        "--integrity-runtime-identity-tier",
                        flags.integrity_runtime_identity_tier.is_some()
                            && self.delete.delete_existing != Some(true),
                    ),
                ],
                workload,
            )?;
            return Ok(Options::default());
        }
        if !cfg!(target_os = "linux") {
            return Err(format!("{} requires Linux", workload.name()));
        }
        if !self.auto_results {
            return Err("verification workloads require --auto-results=true".into());
        }
        if workload == Workload::WriteVerify {
            refuse(&[("--items-file", self.items_file.is_some())], workload)?;
            if defer == Some(true) && self.cleanup == Some(true) {
                return Err("--defer-verification cannot be used with --cleanup".into());
            }
        } else {
            refuse(
                &[
                    ("--duration", self.duration.is_some()),
                    (
                        "--part-size",
                        match self.parts.part_size.as_deref() {
                            Some(size) => !size.trim().is_empty(),
                            None => given("SPT_PART_SIZE"),
                        },
                    ),
                    (
                        "--mpu-concurrent-objects",
                        self.parts.mpu_concurrent_objects.is_some(),
                    ),
                    (
                        "--mpu-concurrent-parts",
                        self.parts.mpu_concurrent_parts.is_some(),
                    ),
                    ("--cleanup", self.cleanup.is_some()),
                    ("--save-items", self.save_items.is_some()),
                    ("--object-size", self.object_size.is_some()),
                    (
                        "--object-data-compressibility",
                        self.object_data_compressibility.is_some()
                            || given("SPT_OBJECT_DATA_COMPRESSIBILITY"),
                    ),
                    (
                        "--object-data-dedupable",
                        self.object_data_dedupable.is_some() || given("SPT_OBJECT_DATA_DEDUPABLE"),
                    ),
                    ("--seed-objects", self.seed_objects.is_some()),
                    ("--prefix-shards", self.prefix_shards.is_some()),
                ],
                workload,
            )?;
            if self.items_file.is_some() && flags.versions.is_some() {
                return Err(
                    "--versions only applies to discovery. Omit it with --items-file".into(),
                );
            }
        }
        Ok(Options {
            defer: defer == Some(true),
            all_versions: flags.versions == Some(Versions::All),
            allow_empty: flags.allow_empty_selection == Some(true),
            console_failures: flags
                .integrity_max_console_failures
                .or(env.parse(
                    "SPT_INTEGRITY_MAX_CONSOLE_FAILURES",
                    flags.integrity_max_console_failures.is_none(),
                )?)
                .unwrap_or(20),
        })
    }

    pub(super) fn verification(
        &self,
        mut plan: Plan<'_>,
        workload: Workload,
        options: Options,
        parts: &Parts,
    ) -> Result<(), String> {
        let (source, input) = if workload == Workload::WriteVerify {
            self.written(&mut plan, parts)?
        } else if let Some(file) = &self.items_file {
            for (flag, given) in [
                ("--prefix", self.prefix.is_some()),
                ("--object-count", self.object_count != 0),
            ] {
                if given {
                    let note = format!("ignoring {flag}, --items-file selects the objects");
                    plan.run.warnings.push(note);
                }
            }
            let input = plan.run.output.join(INPUT);
            (Source::Supplied(file.clone()), input)
        } else {
            let (id, input) = self.listing(&mut plan, options.all_versions);
            (Source::Listed(id), input)
        };
        let (provenance, producer) = match &source {
            Source::Supplied(_) => ("cli_stager", STAGER),
            Source::Written(step) | Source::Listed(step) => ("engine_step", step.as_str()),
        };
        let mut reader = None;
        if !options.defer {
            let read = plan.consume("verify", "ReadLoad", "read", &input);
            describe(read, provenance, producer);
            read["load"]["op"]["limit"]["fail"]["count"] = json!(0);
            let id = step_id(read);
            let verified = plan.save(VERIFIED);
            if self.cleanup == Some(true) {
                // Whatever did not verify stays for an investigation.
                let delete = plan.existing("delete", "DeleteLoad", &verified);
                describe(delete, "engine_step", &id);
            }
            reader = Some(id);
        }
        plan.run.verification = Some(Verification {
            source,
            reader,
            allow_empty: options.allow_empty,
            console_failures: options.console_failures,
        });
        Ok(())
    }

    fn written(&self, plan: &mut Plan<'_>, parts: &Parts) -> Result<(Source, PathBuf), String> {
        let step = plan.push("create", "CreateLoad", "create");
        // Only a whole object can prove itself to the next phase.
        parts.split(step);
        describe(step, "none", "");
        if let Some(prefix) = self.prefix.as_deref().map(str::trim)
            && !prefix.is_empty()
        {
            let prefix = prefix.trim_start_matches('/');
            if prefix.is_empty() {
                return Err("--prefix must contain a character other than a slash".into());
            }
            step["item"]["naming"]["prefix"] = json!(prefix);
        }
        self.limit(step, 1000);
        let id = step_id(step);
        Ok((Source::Written(id), plan.save(WRITTEN)))
    }

    /// Add a phase that lists what is under the prefix. Return its name and
    /// the path of its manifest.
    pub(super) fn listing(&self, plan: &mut Plan<'_>, all_versions: bool) -> (String, PathBuf) {
        let step = plan.push("list", "Load", "list");
        describe(step, "none", "");
        step["storage"]["integrity"]["selection"] = json!({"maxCount":self.object_count});
        step["storage"]["targetBucket"]["provision"] = json!(false);
        // The bucket is what to list, not where to write.
        let bucket = step["item"]["output"]["path"].take();
        step["item"] = json!({
            "type":"path",
            "input":{"path":bucket},
            "naming":{"type":"random", "radix":36}
        });
        if let Some(prefix) = self.prefix.as_deref().filter(|prefix| !prefix.is_empty()) {
            // Like v5, a single slash means the whole bucket.
            let key = Some(prefix.trim_start_matches('/')).filter(|key| !key.is_empty());
            step["item"]["naming"]["prefix"] = json!(key.unwrap_or(prefix));
        }
        step["load"]["batch"]["size"] = json!(1000);
        step["load"]["op"]["list"] = json!({
            "delimiter":"",
            "fetch_metadata":true,
            "include_versions":all_versions,
            "max_keys":1000
        });
        step["load"]["op"]["limit"]["rate"] = json!(0);
        (step_id(step), plan.save(INPUT))
    }
}

pub(super) fn step_id(step: &Value) -> String {
    step["load"]["step"]["id"]
        .as_str()
        .unwrap_or_default()
        .into()
}

/// Settings that every phase with a manifest has.
pub(super) fn describe(step: &mut Value, provenance: &str, producer: &str) {
    step["storage"]["integrity"] = json!({
        "mode":"metadata",
        "algorithm":"sha256",
        "input":{"provenance":provenance, "expectedProducerId":producer}
    });
    step["load"]["op"]["wait"]["finish"] = json!(true);
    step["output"]["metrics"]["summary"]["persist"] = json!(true);
}
