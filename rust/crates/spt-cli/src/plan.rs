use crate::{Flags, Run, Step, Workload};
use serde_json::{Value, json};
use std::path::Path;

impl Flags {
    pub fn plan(
        &self,
        run: &mut Run,
        workload: Workload,
        bucket: Option<String>,
        threads: u32,
        label: &str,
        stamp: &str,
    ) -> Result<(), String> {
        let read = workload == Workload::Read;
        let mock = workload == Workload::Mock;
        if self.prefix.is_some() && workload != Workload::Write {
            return Err("--prefix is only supported on write".into());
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
        check_size(&self.object_size)?;
        let from_file = read && self.items_file.is_some();
        if self.items_file.is_some() && !read {
            run.warnings
                .push("ignoring --items-file outside read".into());
        }
        if self.save_items && workload != Workload::Write {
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
            "storage":{"driver":{"type": if mock {"dummy-mock"} else {"s3"}, "limit":{"concurrency":threads}}},
            "item":{"data":{"size":self.object_size}}
        });
        if let Some(bucket) = bucket {
            shared["item"]["output"]["path"] = json!(format!("/{bucket}"));
        }
        let shards = match self.prefix_shards {
            -1 if mock || from_file => 0,
            -1 => threads as i32,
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
        let mut plan = Plan {
            run,
            shared,
            label,
            stamp,
        };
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
            if read || cleanup || (self.save_items && !mock) {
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
            if !read && !self.save_items {
                plan.run.temporary_items = Some(items);
            }
        }
        Ok(())
    }

    fn limit(&self, step: &mut Value, default: u64) {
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

struct Plan<'a> {
    run: &'a mut Run,
    shared: Value,
    label: &'a str,
    stamp: &'a str,
}

impl Plan<'_> {
    fn push(&mut self, name: &str, class: &str, op: &str) -> &mut Value {
        let id = format!(
            "{}-{:03}-{}-{name}",
            self.label,
            self.run.steps.len() + 1,
            self.stamp
        );
        let mut overlay = self.shared.clone();
        overlay["load"] = json!({"op":{"type":op},"step":{"id":id}});
        self.run.steps.push(Step {
            class: class.into(),
            overlay,
        });
        &mut self.run.steps.last_mut().unwrap().overlay
    }

    fn existing(&mut self, op: &str, class: &str, path: &Path) -> &mut Value {
        let step = self.push(op, class, op);
        step["storage"]["targetBucket"]["provision"] = json!(false);
        step["item"]["input"]["file"] = json!(path);
        step
    }
}

// Preserve expressions for the engine's config evaluator and keep binary size spellings.
fn check_size(size: &str) -> Result<(), String> {
    if size.starts_with("%{") && size.ends_with('}') {
        return Ok(());
    }
    const ERROR: &str = "invalid --object-size. Use bytes or a binary size such as 4KiB";
    let size = size.trim();
    let end = size.bytes().take_while(u8::is_ascii_digit).count();
    let n = size[..end].parse::<i64>().map_err(|_| ERROR)?;
    let unit = size[end..].trim().to_ascii_uppercase();
    let power = match unit.as_str() {
        "" | "B" => 0,
        "K" | "KB" | "KIB" => 1,
        "M" | "MB" | "MIB" => 2,
        "G" | "GB" | "GIB" => 3,
        "T" | "TB" | "TIB" => 4,
        "P" | "PB" | "PIB" => 5,
        "E" | "EB" | "EIB" => 6,
        _ => return Err(ERROR.into()),
    };
    n.checked_mul(1024_i64.pow(power)).ok_or(ERROR)?;
    Ok(())
}

fn check_duration(duration: &str) -> Result<(), String> {
    const ERROR: &str = "invalid --duration. Use a positive duration such as 30s or 5m";
    let end = duration.bytes().take_while(u8::is_ascii_digit).count();
    let n = duration[..end].parse::<u64>().map_err(|_| ERROR)?;
    let factor = match duration[end..].to_ascii_lowercase().as_str() {
        "ms" => 1,
        "" | "s" | ".seconds" => 1000,
        "m" | ".minutes" => 60000,
        "h" | ".hours" => 3600000,
        "d" | ".days" => 86400000,
        _ => return Err(ERROR.into()),
    };
    if n == 0 || n.checked_mul(factor).is_none() {
        return Err(ERROR.into());
    }
    Ok(())
}
