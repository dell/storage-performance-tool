use crate::{Flags, Run, Step, Workload, storage::Target, verification};
use serde_json::{Value, json};
use std::path::Path;

impl Flags {
    pub fn plan(
        &self,
        run: &mut Run,
        workload: Workload,
        target: Option<Target>,
        threads: u32,
        names: Names<'_>,
        verification: verification::Options,
    ) -> Result<(), String> {
        let object_size = self.object_size.as_deref().unwrap_or("1MB").trim();
        let save_items = self.save_items == Some(true);
        let read = workload == Workload::Read;
        let mock = workload == Workload::Mock;
        if self.prefix.is_some() && workload != Workload::Write && !workload.verifies() {
            return Err("--prefix is only supported on write, write-verify and read-verify".into());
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
        if self.object_count > i64::MAX as u64
            || self
                .seed_objects
                .is_some_and(|n| n == 0 || n > i64::MAX as u64)
        {
            return Err("invalid --object-count or --seed-objects".into());
        }
        if self.object_count != 0 && self.duration.is_some() {
            return Err("cannot specify both --object-count and --duration".into());
        }
        if let Some(limit) = &self.duration {
            check_duration(limit)?;
        }
        spt_core::size::parse_cli(object_size)
            .ok_or("invalid --object-size. Use bytes or a binary size such as 4KiB")?;
        let from_file = (read || workload == Workload::ReadVerify) && self.items_file.is_some();
        if self.items_file.is_some() && !from_file {
            run.warnings
                .push("ignoring --items-file outside read".into());
        }
        if save_items && workload != Workload::Write {
            run.warnings
                .push("ignoring --save-items outside write".into());
        }
        if self.seed_objects.is_some() && (!read || from_file) {
            run.warnings
                .push("ignoring --seed-objects without a seed phase".into());
        }
        let default_read = read && self.duration.is_none() && self.object_count == 0;
        let cleanup = self.cleanup.unwrap_or(default_read && !from_file);
        if mock && cleanup {
            return Err("mock --cleanup requires PipelineLoad, unavailable in this build".into());
        }
        if read || cleanup {
            run.phase_pause_seconds = self.read_phase_pause_seconds.unwrap_or(10);
        }
        let mut shared = json!({
            "storage":{"driver":{"type":target.as_ref().map_or("dummy-mock", |t| t.driver), "limit":{"concurrency":threads}}},
            "item":{"data":{"size":object_size}}
        });
        if let Some(target) = target {
            shared["item"]["output"]["path"] = json!(format!("/{}", target.bucket));
        }
        let hosts = run.fleet.as_ref().map_or(1, |fleet| fleet.hosts.len());
        let shards = match self.prefix_shards.unwrap_or(-1) {
            -1 if mock || from_file || workload == Workload::ReadVerify => 0,
            -1 => i32::try_from(u64::from(threads) * hosts as u64)
                .map_err(|_| "--threads is too high for automatic prefix shards")?,
            n if n < 0 || (n > 0 && (mock || from_file)) => {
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
        let mut plan = Plan { run, shared, names };
        if workload.verifies() {
            return self.verification(plan, workload, verification);
        }
        let mut items = self.items_file.clone().unwrap_or_default();
        if !from_file {
            let name = if read { "seed" } else { "create" };
            let class = if read {
                "PreconditionLoad"
            } else if cleanup {
                "CreateLoad"
            } else {
                "Load"
            };
            let home = plan.run.output.clone();
            let step = plan.push(name, class, "create");
            if let Some(prefix) = &self.prefix {
                step["item"]["naming"]["prefix"] = json!(prefix.trim_start_matches('/'));
            }
            if read || cleanup || (save_items && !mock) {
                items = home
                    .join("log")
                    .join(step["load"]["step"]["id"].as_str().unwrap())
                    .join("items.csv");
                step["item"]["output"]["file"] = json!(items);
            }
            if read {
                step["load"]["op"]["limit"]["count"] = json!(self.seed_objects.unwrap_or(2500));
            } else {
                self.limit(step, if mock { 100 } else { 1000 });
            }
        }
        if read {
            if items.as_os_str().is_empty() {
                return Err("--items-file cannot be empty".into());
            }
            let step = plan.existing("read", "ReadLoad", &items);
            // v5.17.4 cycles through the inventory even when a count exceeds its length.
            step["load"]["op"]["recycle"]["mode"] = json!(true);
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

/// What the names of all phases of a run have in common.
pub(super) struct Names<'a> {
    pub label: &'a str,
    pub stamp: &'a str,
}

pub(super) struct Plan<'a> {
    pub run: &'a mut Run,
    shared: Value,
    names: Names<'a>,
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
        self.run.steps.push(Step {
            class: class.into(),
            overlay,
        });
        &mut self.run.steps.last_mut().unwrap().overlay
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
}

fn check_duration(duration: &str) -> Result<(), String> {
    match spt_core::parse_duration(duration) {
        Some(value) if !value.is_zero() => Ok(()),
        _ => Err("invalid --duration. Use a positive duration such as 30s or 5m".into()),
    }
}
