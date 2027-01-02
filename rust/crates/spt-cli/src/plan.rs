use crate::{
    Flags, Run, Step, Workload, delete, params, parts::Parts, storage::Target, verification,
};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    slice,
};

impl Flags {
    pub fn plan(
        &self,
        run: &mut Run,
        workload: Workload,
        target: Option<Target>,
        threads: u32,
        names: Names<'_>,
        options: Options,
    ) -> Result<(), String> {
        let Options {
            verification,
            deletion,
            parts,
        } = options;
        let deletes = deletion.is_some();
        let object_size = self.object_size(workload);
        let hosts = run.fleet.as_ref().map_or(1, |fleet| fleet.hosts.len());
        let save_items = self.save_items == Some(true);
        let read = workload == Workload::Read;
        let mock = workload == Workload::Mock;
        let mixed = workload == Workload::Mixed;
        let lists = workload == Workload::List;
        let has_prefix = workload == Workload::Write || workload.verifies() || deletes || lists;
        if self.prefix.is_some() && !has_prefix {
            return Err(
                "--prefix is only supported on write, write-verify, read-verify, delete and list"
                    .into(),
            );
        }
        if lists && self.cleanup == Some(true) {
            return Err("--cleanup is not supported for list, which creates no objects".into());
        }
        if !read
            && (self.shuffle
                || self.shuffle_batch_size.is_some()
                || self.read_phase_pause_seconds.is_some())
        {
            return Err("shuffle and read phase pause flags require read".into());
        }
        if self.read_phase_pause_seconds == Some(0) {
            return Err("--read-phase-pause-seconds must be positive".into());
        }
        if self
            .shuffle_batch_size
            .is_some_and(|n| !self.shuffle || !(1..=1_000_000).contains(&n))
        {
            return Err(
                "--shuffle-batch-size requires --shuffle and a size from 1 to 1000000".into(),
            );
        }
        let from_file = if mixed {
            self.mixed.read_items_file.is_some()
        } else {
            (read || deletes || workload == Workload::ReadVerify) && self.items_file.is_some()
        };
        if self.seed_objects == Some(0) && mixed && !from_file {
            return Err("--seed-objects must be > 0 when --read-items-file is not provided".into());
        }
        if self.object_count > i64::MAX as u64
            || self
                .seed_objects
                .is_some_and(|n| (n == 0 && !mixed) || n > i64::MAX as u64)
        {
            return Err("invalid --object-count or --seed-objects".into());
        }
        if self.object_count != 0 && self.duration.is_some() {
            return Err("cannot specify both --object-count and --duration".into());
        }
        if workload == Workload::Tables {
            let plan = Plan {
                run,
                shared: json!({}),
                base: Value::Null,
                names,
                pause_seconds: 0,
            };
            return self.benchmark_tables(plan, hosts as u64);
        }
        if let Some(limit) = &self.duration {
            check_duration(limit)?;
        }
        spt_core::size::parse_cli(object_size)
            .ok_or("invalid --object-size. Use bytes or a binary size such as 4KiB")?;
        if self.items_file.is_some() && mixed {
            run.warnings.push("mixed ignores --items-file and does not read the file; use --read-items-file for the READ pool or --delete-items-file for the DELETE queue".into());
        } else if self.items_file.is_some() && !from_file {
            run.warnings
                .push("ignoring --items-file outside read".into());
        }
        if save_items && workload != Workload::Write {
            run.warnings
                .push("ignoring --save-items outside write".into());
        }
        if self.seed_objects.is_some() && !deletes && (!(read || mixed) || from_file) {
            run.warnings
                .push("ignoring --seed-objects without a seed phase".into());
        }
        let default_read = read && self.duration.is_none() && self.object_count == 0;
        let cleanup = self.cleanup.unwrap_or(default_read && !from_file);
        // Such a run deletes while it creates. As in v5, one with a time limit
        // does not.
        let pipeline = mock && cleanup && self.duration.is_none();
        if mock && cleanup && !pipeline {
            run.warnings
                .push("ignoring --cleanup, a mock run with --duration leaves nothing".into());
        }
        let cleanup = cleanup && !mock;
        let range = self
            .range
            .settings(workload, target.as_ref(), &parts, &run.engine_args)?;
        let mut shared = json!({
            "storage":{"driver":{"type":target.as_ref().map_or("dummy-mock", |t| t.driver), "limit":{"concurrency":threads}}},
            "item":{"data":{"size":object_size}}
        });
        parts.limit(&mut shared);
        if !workload.verifies() {
            parts.split(&mut shared);
        }
        let (bucket, several) = target.map_or((None, None), |t| (t.bucket, t.several));
        if let Some(bucket) = &bucket {
            shared["item"]["output"]["path"] = json!(format!("/{bucket}"));
        }
        let mut base = Value::Null;
        if let Some(several) = several {
            shared["storage"]["targetBucket"] = several.setting;
            if several.counted {
                base = shared["item"]["output"].clone();
            }
        }
        let shards = match self.prefix_shards.unwrap_or(-1) {
            -1 if mock
                || (from_file && !mixed)
                || workload == Workload::ReadVerify
                || deletes
                || lists =>
            {
                0
            }
            -1 => i32::try_from(u64::from(threads) * hosts as u64)
                .map_err(|_| "--threads is too high for automatic prefix shards")?,
            n if n < 0 || (n > 0 && (mock || (from_file && !mixed) || deletes || lists)) => {
                return Err("invalid --prefix-shards for this workload".into());
            }
            n => n,
        };
        if shards > 0 {
            if run
                .engine_args
                .iter()
                .any(|arg| arg.starts_with("--item-naming-shards="))
            {
                return Err("--prefix-shards conflicts with item.naming.shards override".into());
            }
            run.engine_args
                .push(format!("--item-naming-shards={shards}"));
        }
        let mut plan = Plan {
            run,
            shared,
            base,
            names,
            pause_seconds: 0,
        };
        if workload.verifies() {
            return self.verification(plan, workload, verification, &parts);
        }
        if let Some(options) = deletion {
            let lanes = u64::from(threads) * hosts as u64;
            return self.deletes(plan, options, bucket, lanes);
        }
        if lists {
            self.list(&mut plan, bucket.as_deref().unwrap_or_default());
            return Ok(());
        }
        if read || mixed || cleanup {
            plan.pause_seconds = self.read_phase_pause_seconds.unwrap_or(10);
        }
        if mixed {
            return self.mix(plan);
        }
        let engine_args = plan.run.engine_args.clone();
        let mut items = self.items_file.clone().unwrap_or_default();
        if !from_file {
            if read {
                plan.check_seed("--items-file")?;
            }
            let name = match () {
                _ if read => "seed",
                _ if pipeline => "create-delete",
                _ => "create",
            };
            let class = if read {
                "PreconditionLoad"
            } else if pipeline {
                "PipelineLoad"
            } else if cleanup {
                "CreateLoad"
            } else {
                "Load"
            };
            let step = plan.push(name, class, "create");
            if let Some(prefix) = &self.prefix {
                step["item"]["naming"]["prefix"] = json!(prefix.trim_start_matches('/'));
            }
            if read {
                step["load"]["op"]["limit"]["count"] = json!(self.seed_objects.unwrap_or(2500));
            } else {
                self.limit(step, if mock { 100 } else { 1000 });
            }
            if pipeline {
                let delete = json!({"load":{"op":{"type":"delete","limit":{"count":0}}}});
                plan.run.steps.last_mut().unwrap().loads = vec![json!({}), delete];
            }
            if read || cleanup || (save_items && !mock) {
                items = plan.save("items.csv");
            }
        }
        if read {
            if items.as_os_str().is_empty() {
                return Err("--items-file cannot be empty".into());
            }
            let step = plan.existing("read", "ReadLoad", &items);
            // As in v5, a read goes through its objects again and again, also
            // for a count, unless an override says otherwise.
            let recycle = params::setting(&engine_args, "load-op-recycle-mode");
            let once = recycle.is_some_and(|mode| mode.trim().eq_ignore_ascii_case("false"));
            step["load"]["op"]["recycle"]["mode"] = json!(!once && !self.takes_any_object());
            if self.takes_any_object() {
                step["load"]["op"]["randomItems"] = json!(true);
            }
            if let Some(range) = range {
                step["load"]["op"]["read"]["range"] = range;
            }
            if self.shuffle {
                step["load"]["op"]["shuffle"] = json!(true);
                step["load"]["batch"]["size"] = json!(self.shuffle_batch_size.unwrap_or(512000));
            }
            if default_read {
                step["load"]["step"]["limit"]["time"] = json!("60s");
            } else {
                self.limit(step, 0);
            }
        }
        if cleanup {
            plan.existing("delete", "DeleteLoad", &items);
            if !read && !save_items {
                plan.run.temporary_items = Some(items);
            }
        }
        Ok(())
    }

    /// Whether each read takes any of the objects.
    pub(super) fn takes_any_object(&self) -> bool {
        self.random_objects == Some(true)
    }

    /// An override would reach every step of a run, and each object of a read
    /// at random can come again anyway.
    pub(super) fn check_random_objects(
        &self,
        workload: Workload,
        overrides: &[String],
    ) -> Result<(), String> {
        const SETTING: &str = "load-op-randomItems";
        if params::setting(overrides, SETTING).is_some() {
            return Err("the engine override load.op.randomItems would reach every step of the run. Use --random-objects with read instead".into());
        }
        // As in v5, others refuse it with any value.
        if self.random_objects.is_none() {
            return Ok(());
        }
        match workload {
            Workload::Read => {}
            Workload::Mixed => {
                return Err("--random-objects is not supported for mixed, whose reads already choose their objects at random".into());
            }
            other => {
                let name = other.name();
                return Err(format!(
                    "--random-objects is not supported for {name}, only for read"
                ));
            }
        }
        if !self.takes_any_object() {
            return Ok(());
        }
        if self.shuffle {
            return Err("--random-objects cannot be used with --shuffle".into());
        }
        for (names, path) in [
            (
                &["load-op-shuffle", "load-generator-shuffle"][..],
                "load.op.shuffle",
            ),
            (&["load-op-recycle-mode"], "load.op.recycle.mode"),
        ] {
            let given = overrides.iter().rev().find_map(|arg| {
                let set = |name: &&str| params::setting(slice::from_ref(arg), name);
                names.iter().find_map(set)
            });
            if given
                .unwrap_or_default()
                .trim()
                .eq_ignore_ascii_case("true")
            {
                return Err(format!(
                    "--random-objects cannot be used with the engine override {path}=true"
                ));
            }
        }
        Ok(())
    }

    /// One phase lists all there is, unless it reaches a limit before.
    fn list(&self, plan: &mut Plan<'_>, bucket: &str) {
        let step = plan.push("list", "Load", "list");
        step["storage"]["targetBucket"]["provision"] = json!(false);
        // The bucket is what to list, not where to write.
        step["item"] = json!({"type":"path","input":{"path":format!("/{bucket}")}});
        let prefix = self.prefix.as_deref().unwrap_or_default().trim();
        let prefix = prefix.trim_start_matches('/');
        if !prefix.is_empty() {
            step["item"]["naming"]["prefix"] = json!(prefix);
        }
        if self.duration.is_some() || self.object_count > 0 {
            self.limit(step, 0);
        }
    }

    pub(super) fn object_size(&self, workload: Workload) -> &str {
        let size = self.object_size.as_deref().map(str::trim);
        size.unwrap_or(match workload {
            Workload::Delete => "1KB",
            _ => "1MB",
        })
    }

    pub(super) fn limit(&self, step: &mut Value, default: u64) {
        if let Some(duration) = &self.duration {
            step["load"]["step"]["limit"]["time"] = json!(duration);
        } else {
            step["load"]["op"]["limit"]["count"] = json!(if self.object_count == 0 {
                default
            } else {
                self.object_count
            });
        }
    }
}

/// Options of single workloads, which were checked before.
pub(super) struct Options {
    pub verification: verification::Options,
    pub deletion: Option<delete::Options>,
    pub parts: Parts,
}

/// What the names of all phases of a run have in common.
pub(super) struct Names<'a> {
    pub label: &'a str,
    pub stamp: &'a str,
}

pub(super) struct Plan<'a> {
    pub run: &'a mut Run,
    shared: Value,
    /// The `item.output` that the names of several buckets follow from.
    base: Value,
    names: Names<'a>,
    /// Between the phases that are added from now on.
    pub pause_seconds: u64,
}

impl Plan<'_> {
    pub fn push(&mut self, name: &str, class: &str, op: &str) -> &mut Value {
        let id = format!(
            "{}-{:03}-{}-{name}",
            self.names.label,
            self.run.steps.len() + 1,
            self.names.stamp
        );
        let mut overlay = self.shared.clone();
        overlay["load"] = json!({"op":{"type":op},"step":{"id":id}});
        let pause_seconds = if self.run.steps.is_empty() {
            0
        } else {
            self.pause_seconds
        };
        self.run.steps.push(Step {
            class: class.into(),
            overlay,
            loads: Vec::new(),
            pause_seconds,
            optional: None,
            best_effort: false,
        });
        self.last()
    }

    /// The settings of the phase that was added last.
    pub fn last(&mut self) -> &mut Value {
        let step = self.run.steps.last_mut().expect("a phase was added");
        &mut step.overlay
    }

    pub fn existing(&mut self, op: &str, class: &str, path: &Path) -> &mut Value {
        self.consume(op, class, op, path)
    }

    /// A phase that works on the objects listed at `path`.
    pub fn consume(&mut self, name: &str, class: &str, op: &str, path: &Path) -> &mut Value {
        let step = self.push(name, class, op);
        step["storage"]["targetBucket"]["provision"] = json!(false);
        step["item"]["input"]["file"] = json!(path);
        step
    }

    /// The last phase creates objects, and no earlier one has done so in all of
    /// several buckets.
    pub fn first_to_create(&mut self) {
        if self.shared["storage"]["targetBucket"].is_object() {
            let step = self.last();
            let target = step["storage"]["targetBucket"].as_object_mut();
            target.expect("a set").remove("provision");
        }
    }

    /// Let the last phase delete what is listed at `path`, and nothing else.
    pub fn only(&mut self, path: &Path) -> &mut Value {
        let mut item = json!({"type":"data", "input":{"file":path}});
        if !self.base.is_null() {
            item["output"] = self.base.clone();
        }
        let step = self.last();
        step["item"] = item;
        step
    }

    /// A naming prefix that only this run has, within the one that an engine
    /// override asks for.
    pub fn own_prefix(&self, name: &str) -> String {
        let given = self.given("item-naming-prefix").unwrap_or_default();
        format!("{given}{name}-{}-", self.names.stamp)
    }

    /// An override of the item list reaches every phase that has no list of its
    /// own. One that creates objects to read would write over those in the list.
    pub fn check_seed(&self, flag: &str) -> Result<(), String> {
        if self.given("item-input-file").is_none_or(str::is_empty) {
            return Ok(());
        }
        Err(format!(
            "the engine override item.input.file would let the seed phase write over the objects of that list. Use {flag} to read them"
        ))
    }

    /// What an engine override sets for an option.
    pub fn given(&self, option: &str) -> Option<&str> {
        params::setting(&self.run.engine_args, option)
    }

    /// The path of a file that the last phase writes with its results.
    pub fn beside(&self, name: &str) -> PathBuf {
        let last = self.run.steps.last().expect("a phase was added");
        self.run
            .output
            .join("log")
            .join(last.id().unwrap_or_default())
            .join(name)
    }

    /// Let the last phase save its objects beside its other results.
    pub fn save(&mut self, name: &str) -> PathBuf {
        let path = self.beside(name);
        self.last()["item"]["output"]["file"] = json!(path);
        path
    }
}

pub(super) fn check_duration(duration: &str) -> Result<(), String> {
    match spt_core::parse_duration(duration) {
        Some(value) if !value.is_zero() => Ok(()),
        _ => Err("invalid --duration. Use a positive duration such as 30s or 5m".into()),
    }
}
