//! `spt run mixed`: GET, STAT, PUT and DELETE by weight, on objects that a
//! seed phase creates or that files name.
use crate::{Flags, parts, plan::Plan};
use serde_json::json;
use std::path::PathBuf;

#[derive(clap::Args)]
pub(super) struct MixedFlags {
    /// Percentage of GET operations of a mixed run (default 45).
    #[arg(long, allow_negative_numbers = true)]
    pub get_distrib: Option<i32>,
    /// Percentage of STAT (HEAD) operations of a mixed run (default 30).
    #[arg(long, allow_negative_numbers = true)]
    pub stat_distrib: Option<i32>,
    /// Percentage of PUT operations of a mixed run (default 15).
    #[arg(long, allow_negative_numbers = true)]
    pub put_distrib: Option<i32>,
    /// Percentage of DELETE operations of a mixed run (default 10).
    #[arg(long, allow_negative_numbers = true)]
    pub delete_distrib: Option<i32>,
    /// Objects that a mixed run gets and stats, instead of seeding them.
    #[arg(long)]
    pub read_items_file: Option<PathBuf>,
    /// Objects that a mixed run deletes before those it creates. DELETE may
    /// then have a higher percentage than PUT.
    #[arg(long)]
    pub delete_items_file: Option<PathBuf>,
}

impl MixedFlags {
    /// The flags that only a mixed run uses.
    pub fn given(&self) -> impl Iterator<Item = &'static str> {
        [
            ("--get-distrib", self.get_distrib.is_some()),
            ("--stat-distrib", self.stat_distrib.is_some()),
            ("--put-distrib", self.put_distrib.is_some()),
            ("--delete-distrib", self.delete_distrib.is_some()),
            ("--delete-items-file", self.delete_items_file.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, given)| given.then_some(name))
    }

    /// What its objects do if they have no parts.
    pub fn whole(&self) -> String {
        let has = |weight: Option<i32>| weight.is_none_or(|n| n > 0);
        parts::effect_on_mixed(
            self.read_items_file.is_none(),
            has(self.put_distrib),
            has(self.get_distrib),
        )
    }

    /// The percentages, which nobody has checked yet.
    pub fn shares(&self) -> [(&'static str, i32); 4] {
        [
            ("get", self.get_distrib.unwrap_or(45)),
            ("put", self.put_distrib.unwrap_or(15)),
            ("delete", self.delete_distrib.unwrap_or(10)),
            ("stat", self.stat_distrib.unwrap_or(30)),
        ]
    }

    fn weights(&self, listed: bool) -> Result<[(&'static str, i32); 4], String> {
        let weights = self.shares();
        if let Some((name, n)) = weights.iter().find(|(_, n)| *n < 0) {
            return Err(format!(
                "negative distribution value for --{name}-distrib ({n})"
            ));
        }
        let sum: i64 = weights.iter().map(|(_, n)| i64::from(*n)).sum();
        let [(_, get), (_, put), (_, delete), (_, stat)] = weights;
        if sum != 100 {
            return Err(format!(
                "distribution percentages sum to {sum}, must equal 100 (got: --get-distrib {get} --put-distrib {put} --delete-distrib {delete} --stat-distrib {stat})"
            ));
        }
        if weights.iter().filter(|(_, n)| *n > 0).count() < 2 {
            return Err("at least two operation types must have a non-zero distribution".into());
        }
        if delete > put && !listed {
            return Err(format!(
                "delete-distrib ({delete}) exceeds put-distrib ({put}): PUT must sustain the DELETE queue (use --delete-items-file to relax this constraint)"
            ));
        }
        Ok(weights)
    }
}

impl Flags {
    pub(super) fn mix(&self, mut plan: Plan<'_>) -> Result<(), String> {
        // The flag, or the engine override that has the same effect.
        let listed = self.mixed.delete_items_file.clone().or_else(|| {
            let file = plan.given("load-op-delete-input-file")?;
            (!file.is_empty()).then(|| file.into())
        });
        let weights = self.mixed.weights(listed.is_some())?;
        let Some(duration) = self.duration.as_deref() else {
            return Err("--duration is required for mixed workload (e.g. --duration 2m)".into());
        };
        let files = [&self.mixed.read_items_file, &listed];
        if files
            .iter()
            .any(|file| file.as_ref().is_some_and(|f| f.as_os_str().is_empty()))
        {
            return Err("--read-items-file and --delete-items-file cannot be empty".into());
        }
        let cleanup = self.cleanup == Some(true);
        if cleanup && files.iter().any(|file| file.is_some()) {
            return Err("--cleanup cannot be used with --read-items-file or --delete-items-file: spt did not create those objects".into());
        }
        let [pool, deletes] = files;
        // An earlier run may have created the objects of the DELETE list with
        // the same naming settings. New ones must not take their place.
        let apart = deletes.as_ref().map(|_| plan.own_prefix("seed"));
        let pool = match pool {
            Some(file) => file.clone(),
            None => {
                plan.check_seed("--read-items-file")?;
                let step = plan.push("seed", "PreconditionLoad", "create");
                step["load"]["op"]["limit"]["count"] = json!(self.seed_objects.unwrap_or(2500));
                if let Some(prefix) = apart {
                    step["item"]["naming"]["prefix"] = json!(prefix);
                }
                plan.save("items.csv")
            }
        };
        plan.consume("mixed", "MixedLoad", "create", &pool);
        if self.mixed.read_items_file.is_some() {
            plan.first_to_create();
        }
        let step = plan.last();
        step["load"]["step"]["limit"]["time"] = json!(duration);
        for (name, weight) in weights {
            step["load"]["op"]["weights"][name] = json!(weight);
        }
        if let Some(file) = deletes {
            step["load"]["op"]["delete"]["input"]["file"] = json!(file);
        }
        if cleanup {
            let created = plan.beside("put-remaining.csv");
            plan.consume("cleanup-seed", "DeleteLoad", "delete", &pool);
            // Without a PUT there is no such list, and nothing to remove.
            if !weights.contains(&("put", 0)) {
                plan.pause_seconds = 0;
                plan.consume("cleanup-put", "DeleteLoad", "delete", &created);
                // Maybe no PUT succeeded, or the time was over before the first.
                let step = plan.run.steps.last_mut().expect("a phase was added");
                step.optional = Some(created);
            }
        }
        Ok(())
    }
}
