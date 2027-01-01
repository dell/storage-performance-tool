//! `spt run delete`: how fast a storage deletes the objects of a list, which
//! is complete before the measurement begins.
use crate::{
    Flags, Workload,
    plan::Plan,
    verification::{INPUT, STAGER, WRITTEN, describe, refuse, step_id},
};
use clap::ArgAction::Set;
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};

const SEEDS: u64 = 2500;
const WHOLE: &str = "all discovered identities (unbounded)";

/// What the caller has to do for the step that is measured.
pub struct Deletion {
    /// Its place in the run.
    pub step: usize,
    /// Its setting for the time that the phases before it have taken.
    pub setup: Option<&'static str>,
    pub supplied: Option<Supplied>,
}

/// The user's list. Copy it to `verification::INPUT` in the results.
pub struct Supplied {
    pub file: PathBuf,
    /// The only bucket that it may name.
    pub bucket: Option<String>,
    /// Keep as many objects.
    pub max: Option<u64>,
    /// A request can have several objects, so they need the same bucket.
    pub batches: bool,
}

#[derive(clap::Args)]
pub(super) struct DeleteFlags {
    /// delete, objects per request, up to 1000 (default 100). A request for one object uses DeleteObject, and others use DeleteObjects.
    #[arg(long, allow_negative_numbers = true)]
    pub delete_batch_size: Option<i64>,
    /// delete, DESTRUCTIVE: take the objects that are under --prefix now, whoever created them.
    #[arg(long, action=Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub delete_existing: Option<bool>,
    /// delete, let --delete-existing --prefix='' select the whole bucket.
    #[arg(long, action=Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub allow_empty_prefix: Option<bool>,
    /// delete, objects that may fail before the run stops and fails (default 100000).
    #[arg(long, allow_negative_numbers = true)]
    pub max_failed_objects: Option<i64>,
    /// delete, percentage of objects that may fail, instead of a number.
    #[arg(long, allow_negative_numbers = true)]
    pub max_failure_percent: Option<f64>,
    /// delete, time before a positive --max-failure-percent applies (default 30s).
    #[arg(long)]
    pub failure_budget_grace: Option<String>,
    /// delete, do not start unless every object is there. Also turns on --verify.
    #[arg(long, action=Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub validate_inventory: Option<bool>,
    /// delete, look for every object again after the measurement (default false).
    #[arg(long, action=Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub verify: Option<bool>,
    /// delete, time for each of these two checks (default 30s).
    #[arg(long)]
    pub verification_timeout: Option<String>,
}

enum Source {
    /// This run creates the objects.
    Seeded,
    /// They are under the prefix already.
    Existing,
    Listed(PathBuf),
}

pub(super) struct Options {
    source: Source,
    batch: u64,
    budget: Value,
    before: bool,
    after: bool,
    timeout: Duration,
}

/// Nanoseconds of a duration in the form of Go, such as 1m30s or 500ms.
pub(super) fn duration(flag: &str, text: &str) -> Result<i128, String> {
    let invalid = || format!("invalid {flag}. Use a duration such as 30s or 1m30s");
    let text = text.trim();
    let (negative, mut rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    if rest == "0" {
        return Ok(0);
    }
    if rest.is_empty() {
        return Err(invalid());
    }
    let mut total: i128 = 0;
    while !rest.is_empty() {
        let end = rest.find(|c: char| !c.is_ascii_digit() && c != '.');
        let (number, tail) = rest.split_at(end.ok_or_else(invalid)?);
        let end = tail.find(|c: char| c.is_ascii_digit() || c == '.');
        let (unit, tail) = tail.split_at(end.unwrap_or(tail.len()));
        let scale: i128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return Err(invalid()),
        };
        let (whole, part) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && part.is_empty() || part.contains('.') {
            return Err(invalid());
        }
        let digits = |text: &str| match text {
            "" => Ok(0),
            _ => text.parse::<i128>().map_err(|_| invalid()),
        };
        // No unit has more than 13 digits. What follows is below 1 ns.
        let part = &part[..part.len().min(15)];
        let tenths = 10i128.pow(part.len() as u32);
        total = digits(whole)?
            .checked_mul(scale)
            .and_then(|n| n.checked_add(digits(part).ok()? * scale / tenths))
            .and_then(|n| n.checked_add(total))
            .filter(|n| *n <= i64::MAX.into())
            .ok_or_else(invalid)?;
        rest = tail;
    }
    Ok(if negative { -total } else { total })
}

impl DeleteFlags {
    fn given(&self) -> [(&'static str, bool); 9] {
        [
            ("--delete-batch-size", self.delete_batch_size.is_some()),
            ("--delete-existing", self.delete_existing.is_some()),
            ("--allow-empty-prefix", self.allow_empty_prefix.is_some()),
            ("--max-failed-objects", self.max_failed_objects.is_some()),
            ("--max-failure-percent", self.max_failure_percent.is_some()),
            (
                "--failure-budget-grace",
                self.failure_budget_grace.is_some(),
            ),
            ("--validate-inventory", self.validate_inventory.is_some()),
            ("--verify", self.verify.is_some()),
            (
                "--verification-timeout",
                self.verification_timeout.is_some(),
            ),
        ]
    }

    /// The setting `load.op.failureBudget`.
    fn budget(&self) -> Result<Value, String> {
        if self.max_failed_objects.is_some() && self.max_failure_percent.is_some() {
            return Err(
                "--max-failed-objects and --max-failure-percent are mutually exclusive".into(),
            );
        }
        let objects = self.max_failed_objects.unwrap_or(100_000);
        if objects < 0 {
            return Err("--max-failed-objects must be greater than or equal to zero".into());
        }
        let percent = self.max_failure_percent.unwrap_or(0.0);
        if !(0.0..=100.0).contains(&percent) {
            return Err("--max-failure-percent must be between 0 and 100 inclusive".into());
        }
        let grace = match &self.failure_budget_grace {
            Some(_) if percent <= 0.0 => {
                return Err(
                    "--failure-budget-grace requires a positive --max-failure-percent".into(),
                );
            }
            Some(text) => duration("--failure-budget-grace", text)?,
            None => 30_000_000_000,
        };
        if grace < 0 {
            return Err("--failure-budget-grace must be greater than or equal to zero".into());
        }
        if grace % 1_000_000_000 != 0 {
            return Err("--failure-budget-grace must be a whole number of seconds".into());
        }
        let mode = match self.max_failure_percent {
            Some(_) => "percentage",
            None => "fixed",
        };
        Ok(json!({
            "mode":mode,
            "maxFailedObjects":objects,
            "maxFailurePercent":percent,
            "graceSeconds":(grace / 1_000_000_000) as u64
        }))
    }
}

impl Flags {
    /// None for another workload.
    pub(super) fn deletion_options(&self, workload: Workload) -> Result<Option<Options>, String> {
        let flags = &self.delete;
        if workload != Workload::Delete {
            refuse(&flags.given(), workload)?;
            return Ok(None);
        }
        let budget = flags.budget()?;
        let timeout = match &flags.verification_timeout {
            Some(text) => duration("--verification-timeout", text)?,
            None => 30_000_000_000,
        };
        if timeout <= 0 {
            return Err("--verification-timeout must be greater than zero".into());
        }
        if timeout % 1_000_000 != 0 {
            return Err("--verification-timeout must use whole milliseconds".into());
        }
        if self.auto_terminate_seconds > 0 {
            return Err("delete does not support --auto-terminate-seconds. Use --duration, with enough objects for all of it".into());
        }
        let batch = flags.delete_batch_size.unwrap_or(100);
        if !(1..=1000).contains(&batch) {
            return Err("--delete-batch-size must be between 1 and 1000".into());
        }
        let existing = flags.delete_existing == Some(true);
        let empty = flags.allow_empty_prefix == Some(true);
        let cleanup = self.cleanup == Some(true);
        if existing && self.items_file.is_some() {
            return Err(
                "delete takes its objects either from --items-file or with --delete-existing"
                    .into(),
            );
        }
        if empty && !existing {
            return Err("--allow-empty-prefix requires --delete-existing".into());
        }
        if cleanup && (existing || self.items_file.is_some()) {
            return Err("delete --cleanup removes only what the run has created, so it cannot be used with --items-file or --delete-existing".into());
        }
        let source = if existing {
            match self.prefix.as_deref() {
                None => return Err("--delete-existing requires --prefix. Use --prefix='' with --allow-empty-prefix only to delete a whole bucket".into()),
                Some("") if !empty => return Err("to delete a whole bucket, use both --prefix='' and --allow-empty-prefix".into()),
                Some(prefix) if prefix.starts_with('/') => return Err("--prefix must not start with a slash with --delete-existing, as S3 would list other objects".into()),
                Some(_) => Source::Existing,
            }
        } else if let Some(file) = &self.items_file {
            if file.as_os_str().is_empty() {
                return Err("--items-file cannot be empty".into());
            }
            if self.prefix.as_deref().is_some_and(|p| !p.trim().is_empty()) {
                return Err("--items-file cannot be combined with --prefix".into());
            }
            Source::Listed(file.clone())
        } else {
            if self.duration.is_some() && self.seed_objects == Some(0) {
                return Err("delete --duration requires --seed-objects greater than zero".into());
            }
            Source::Seeded
        };
        let before = flags.validate_inventory == Some(true);
        Ok(Some(Options {
            source,
            batch: batch as u64,
            budget,
            before,
            after: flags.verify.unwrap_or(before),
            timeout: Duration::from_nanos(timeout as u64),
        }))
    }

    /// `lanes` can have a request at the same time.
    pub(super) fn deletes(
        &self,
        mut plan: Plan<'_>,
        options: Options,
        bucket: Option<String>,
        lanes: u64,
    ) -> Result<(), String> {
        let notes = &mut plan.run.notes;
        notes.push("DELETE selection order: canonical. Cross-tool comparisons may be affected by input ordering.".into());
        if !options.before && !options.after {
            notes.push("Verification disabled; results describe logical DELETE API outcomes, not confirmed object removal.".into());
        }
        let limited = (self.object_count > 0).then_some(self.object_count);
        let mut ignored = Vec::new();
        let seeded = matches!(options.source, Source::Seeded);
        if self.seed_objects.is_some() && (!seeded || self.duration.is_none()) {
            ignored.push(
                "--seed-objects, which delete uses for the objects to create with --duration",
            );
        }
        if self.object_size.is_some() && !seeded {
            ignored.push("--object-size, as delete does not create the objects");
        }
        let ignored = ignored.iter().map(|what| format!("ignoring {what}"));
        plan.run.warnings.extend(ignored);

        let mut supplied = None;
        let (input, producer, setup) = match options.source {
            Source::Seeded => {
                let seeds = match &self.duration {
                    Some(_) => self.seed_objects.unwrap_or(SEEDS),
                    None => limited.unwrap_or(SEEDS),
                };
                let wave = lanes.saturating_mul(options.batch);
                if seeds < wave {
                    let flag = if self.duration.is_some() {
                        "--seed-objects"
                    } else {
                        "--object-count"
                    };
                    plan.run.warnings.push(format!("{seeds} objects are too few for {lanes} concurrent requests of {} objects. Increase {flag} to {wave} or more for a full load", options.batch));
                }
                let namespace = match self
                    .prefix
                    .as_deref()
                    .unwrap_or("")
                    .trim()
                    .trim_matches('/')
                {
                    "" => format!("spt-delete-{}/", plan.run.id),
                    root => format!("{root}/spt-delete-{}/", plan.run.id),
                };
                let step = plan.push("seed", "CreateLoad", "create");
                describe(step, "none", "");
                step["storage"]["integrity"]["output"] = json!({"requireExactCount":true});
                step["item"]["naming"]["prefix"] = json!(namespace);
                step["load"]["op"]["limit"]["count"] = json!(seeds);
                let id = step_id(step);
                (plan.save(WRITTEN), Some(id), Some("seedMillis"))
            }
            Source::Existing => {
                let prefix = match self.prefix.as_deref() {
                    None | Some("") => "(empty; entire bucket)",
                    Some(prefix) => prefix,
                };
                let what = limited.map_or(WHOLE, |_| "the frozen current-key selection");
                plan.run.notes.push(format!("DANGER: --delete-existing will delete {what} under bucket {:?} prefix {prefix:?}. Keep the namespace quiescent; concurrent writers can replace a frozen identity before deletion. Discovery is setup and is excluded from DELETE request timing.", bucket.as_deref().unwrap_or_default()));
                let (id, list) = self.listing(&mut plan, false);
                let step = plan.last();
                step["item"]["naming"]["prefix"] = json!(self.prefix);
                step["storage"]["integrity"]["selection"]["requireNonEmpty"] = json!(true);
                // No override may leave out a part of the selection.
                step["load"]["op"]["limit"]["count"] = json!(0);
                step["load"]["step"]["limit"] = json!({"size":0, "time":0});
                (list, Some(id), Some("discoveryMillis"))
            }
            Source::Listed(file) => {
                supplied = Some(Supplied {
                    file,
                    bucket,
                    max: limited,
                    batches: options.batch > 1,
                });
                (plan.run.output.join(INPUT), None, None)
            }
        };
        let step = plan.consume("delete", "DeleteLoad", "delete", &input);
        match &producer {
            Some(id) => describe(step, "engine_step", id),
            None => describe(step, "cli_stager", STAGER),
        }
        // The list has the buckets.
        step["item"] = json!({"type":"data", "input":{"file":input}});
        step["load"]["batch"]["size"] = json!(options.batch);
        let op = &mut step["load"]["op"];
        op["delete"] = json!({
            "standalone":true,
            "batchSize":options.batch,
            "duration":self.duration.is_some(),
            "selectionOrder":"canonical",
        });
        if options.before || options.after {
            op["delete"]["preValidation"] = json!(options.before);
            op["delete"]["postVerification"] = json!(options.after);
            op["delete"]["verificationTimeoutMillis"] = json!(options.timeout.as_millis() as u64);
        }
        op["failureBudget"] = options.budget;
        op["recycle"]["mode"] = json!(false);
        op["retry"] = json!(false);
        if let Some(duration) = &self.duration {
            step["load"]["step"]["limit"]["time"] = json!(duration);
        }
        plan.run.deletion = Some(Deletion {
            step: plan.run.steps.len() - 1,
            setup,
            supplied,
        });
        if self.cleanup == Some(true) {
            let left = plan.beside("items.csv");
            let step = plan.consume("cleanup", "DeleteLoad", "delete", &left);
            step["item"] = json!({"type":"data", "input":{"file":left}});
            step["load"]["op"]["limit"]["fail"] = json!({"count":0, "rate":false});
            step["load"]["op"]["retry"] = json!(false);
            step["load"]["op"]["wait"]["finish"] = json!(true);
            step["output"]["metrics"]["summary"]["persist"] = json!(true);
            let step = plan.run.steps.last_mut().expect("a phase was added");
            step.optional = Some(left);
            step.best_effort = true;
        }
        Ok(())
    }
}

#[test]
fn durations_have_the_form_of_go() {
    let parse = |text| duration("--x", text);
    for (text, nanos) in [
        ("30s", 30_000_000_000),
        ("1m30s", 90_000_000_000),
        ("1.5h", 5_400_000_000_000),
        ("500ms", 500_000_000),
        (".5s", 500_000_000),
        ("1.s", 1_000_000_000),
        ("0", 0),
        ("-2s", -2_000_000_000),
        ("+1us2ns", 1_002),
        ("0.1234567890123456789s", 123_456_789),
    ] {
        assert_eq!(parse(text), Ok(nanos), "{text}");
    }
    for text in [
        "",
        "5",
        "s",
        ".s",
        "1..2s",
        "1 s",
        "1d",
        "-",
        "1s2",
        "9999999999h",
        "1é",
    ] {
        assert!(parse(text).is_err(), "{text}");
    }
}
