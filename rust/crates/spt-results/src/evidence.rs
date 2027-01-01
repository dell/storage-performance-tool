//! What the files of one step say beside its metrics.
use crate::{index::StepFiles, text::plural};
use serde::Deserialize;
use serde_json::Value;
use spt_core::Stop;
use std::{fs, path::Path};

/// A JSON document of a step, if there is a readable one.
pub(crate) fn document(root: &Path, step: &StepFiles, name: &str) -> Option<Value> {
    let text = fs::read(step.find(root, name)?).ok()?;
    serde_json::from_slice(&text).ok()
}

/// The number in the name of a file that each worker has: 1 for
/// `event.loops.node-001.json`, and 0 for the one of a single engine.
fn node(name: &str, before: &str, after: &str) -> Option<(bool, u32)> {
    let middle = name.strip_prefix(before)?.strip_suffix(after)?;
    match middle.strip_prefix(".node-") {
        Some(number) => Some((true, number.parse().ok()?)),
        None => middle.is_empty().then_some((false, 0)),
    }
}

/// The files of a kind, either those of the workers or that of one engine.
fn of_nodes<'a>(step: &'a StepFiles, before: &str, after: &str) -> Vec<(u32, &'a str, &'a str)> {
    let found = step
        .names()
        .filter_map(|(path, name)| Some((node(name, before, after)?, path, name)));
    let mut found: Vec<_> = found.collect();
    found.sort();
    let shared = found.last().is_some_and(|((shared, _), ..)| *shared);
    let found = found
        .into_iter()
        .filter(|((of_worker, _), ..)| *of_worker == shared);
    found
        .map(|((_, node), path, name)| (node, path, name))
        .collect()
}

/// Where the counters of each network path are. `nodes` have taken part.
pub(crate) fn nic_paths(step: &StepFiles, nodes: u64) -> Option<String> {
    let files = of_nodes(step, "nic.paths", ".csv");
    let (first, name) = files.first().map(|(_, path, name)| (*path, *name))?;
    if name == "nic.paths.csv" {
        return Some(format!("NIC paths: {first}"));
    }
    let start = first.strip_suffix(name).unwrap_or_default();
    let count = files.len() as u64;
    let all = nodes.max(count);
    Some(format!(
        "NIC paths: {start}nic.paths.node-NNN.csv ({count} of {all} nodes)"
    ))
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Loops {
    hardware_threads: u64,
    event_loops: u64,
    contexts: Vec<Context>,
}

#[derive(Default, Deserialize, PartialEq)]
#[serde(default)]
struct Context {
    route: String,
    source: String,
    event_loops: u64,
}

impl Loops {
    /// Such as `8 (default, 192 hardware threads)`. None if the driver has
    /// none of its own.
    fn describe(&self) -> Option<String> {
        let first = self.contexts.first()?;
        let drivers = self.contexts.len();
        let total = self.event_loops;
        if self.contexts.iter().any(|one| one != first) {
            return Some(format!(
                "{total} ({drivers} drivers that differ, see event.loops*.json)"
            ));
        }
        let mut parts = Vec::new();
        if drivers > 1 {
            parts.push(format!("{drivers} drivers × {}", first.event_loops));
        }
        if first.route == "nic_set" {
            parts.push("NIC set".into());
        }
        parts.push(match &*first.source {
            "default" => format!("default, {} hardware threads", self.hardware_threads),
            "" => "source not reported".into(),
            source => source.into(),
        });
        Some(format!("{total} ({})", parts.join(", ")))
    }
}

/// The threads for network I/O, in one line for the whole run.
pub(crate) fn event_loops(root: &Path, steps: &[StepFiles]) -> String {
    let mut nodes: Vec<(u32, String)> = Vec::new();
    for step in steps {
        for (node, _, name) in of_nodes(step, "event.loops", ".json") {
            let loops = document(root, step, name).and_then(|one| Loops::deserialize(one).ok());
            let Some(text) = loops.and_then(|loops| loops.describe()) else {
                continue;
            };
            match nodes.iter().find(|(known, _)| *known == node) {
                Some((_, known)) if *known == text => {}
                Some(_) => return "vary by step, see event.loops*.json".into(),
                None => nodes.push((node, text)),
            }
        }
    }
    nodes.sort();
    match &nodes[..] {
        [] => String::new(),
        [(_, first), rest @ ..] if rest.iter().all(|(_, text)| text == first) => {
            first.replacen(' ', " per engine ", 1)
        }
        all => {
            let all = all
                .iter()
                .map(|(node, text)| format!("node-{node:03} {text}"));
            all.collect::<Vec<_>>().join("; ")
        }
    }
}

/// Whether a step or one of its loads stopped at a failure limit.
pub(crate) fn failure_stops(custody: &Value) -> bool {
    let loads = custody["loads"].as_array().into_iter().flatten();
    loads
        .chain([custody])
        .any(|one| one["stop"] == Stop::FailureLimit.name())
}

/// A value of a JSON document, by its path. Empty if it is not there.
pub(crate) fn at<'a>(value: &'a Value, path: &str) -> &'a Value {
    path.split('.').fold(value, |value, key| &value[key])
}

/// The texts of a delete, each with its label.
pub(crate) fn delete(
    metrics: &Value,
    cleanup: Option<f64>,
    record: Option<&Value>,
    source: Option<&Value>,
) -> Vec<(String, String)> {
    let text = |path: &str| match at(metrics, path) {
        Value::String(text) => text.clone(),
        Value::Null => "0".into(),
        other => other.to_string(),
    };
    let fixed = |path: &str, digits: usize| {
        format!("{:.digits$}", at(metrics, path).as_f64().unwrap_or(0.0))
    };
    // `name path, name path` with the value of each path.
    let list = |names: &[(&str, &str)]| {
        let parts = names
            .iter()
            .map(|(name, path)| format!("{name} {}", text(path)));
        parts.collect::<Vec<_>>().join(", ")
    };
    let seconds = |name: &str| match name {
        "cleanup" => at(metrics, "phases.cleanup").as_f64().or(cleanup),
        "total_wall_seconds" => {
            let total = at(metrics, "phases.total_wall_seconds").as_f64();
            let known = at(metrics, "phases.cleanup").is_null();
            total.map(|total| total + cleanup.filter(|_| known).unwrap_or(0.0))
        }
        _ => at(metrics, "phases")[name].as_f64(),
    };
    let phases = [
        ("seed", "seed"),
        ("discovery", "discovery"),
        ("pre-validation", "pre_validation"),
        ("scheduled DELETE", "scheduled_delete_seconds"),
        ("drain", "drain_seconds"),
        ("post-verification", "post_verification"),
        ("cleanup", "cleanup"),
        ("total wall", "total_wall_seconds"),
    ];
    let phases = phases.map(|(name, key)| match seconds(key) {
        Some(value) => format!("{name} {value:.6}s"),
        None => format!("{name} N/A"),
    });
    let timing = |name: &str| {
        let stat = &metrics["timing"][name];
        let definition = text(&format!("timing.{name}_definition"));
        match stat["count"].as_u64() {
            None | Some(0) => format!("{definition}; N/A"),
            Some(count) => format!(
                "{definition}; count {count}, mean {:.3} us, p50 {} us, p90 {} us, p99 {} us, p99.9 {} us",
                stat["mean_us"].as_f64().unwrap_or(0.0),
                stat["p50_us"],
                stat["p90_us"],
                stat["p99_us"],
                stat["p999_us"]
            ),
        }
    };
    let flag = |name: &str| text(&format!("verification.{name}"));
    let flag = |name: &str| {
        if flag(name) == "true" {
            "true"
        } else {
            "false"
        }
    };
    let mut lines = vec![
        (
            "Units",
            format!(
                "requests={}, objects={}, batches={}",
                text("units.requests"),
                text("units.objects"),
                text("units.batches")
            ),
        ),
        (
            "Requests",
            list(&[
                ("attempted", "requests.attempted"),
                ("full success", "requests.full_success"),
                ("partial", "requests.partial"),
                ("failed", "requests.failed"),
                ("unresolved", "requests.unresolved"),
            ]) + &format!(", {} requests/s", fixed("requests.per_second", 3)),
        ),
        (
            "Objects",
            list(&[
                ("selected", "objects.selected"),
                ("attempted", "objects.attempted"),
                ("accepted", "objects.accepted"),
                ("failed", "objects.failed"),
                ("unattempted", "objects.unattempted"),
                ("unresolved", "objects.unresolved"),
            ]) + &format!(", {} objects/s", fixed("objects.per_second", 3)),
        ),
        (
            "Batches",
            list(&[
                ("configured", "batches.configured_size"),
                ("actual requests", "batches.actual_request_count"),
                ("actual objects", "batches.actual_object_count"),
            ]) + &format!(
                ", mean {} objects/request, full {}, partial {}, full {}%",
                fixed("batches.mean_objects_per_request", 3),
                text("batches.full_batch_count"),
                text("batches.partial_batch_count"),
                fixed("batches.full_batch_percent", 3)
            ),
        ),
        (
            "Versions",
            list(&[
                ("current key", "versions.current_key"),
                ("exact version", "versions.exact_version"),
            ]),
        ),
        (
            "Completion",
            format!(
                "requests {}%, objects {}%, reconciled {}",
                fixed("completion.request_percent", 3),
                fixed("completion.object_percent", 3),
                at(metrics, "terminal_reconciled") == true
            ),
        ),
        (
            "Identity",
            list(&[
                ("mode", "identity.mode"),
                ("configured batch", "identity.configured_batch_size"),
                ("selection", "identity.selection_order"),
            ]),
        ),
        ("Outcome", text("failure_policy.outcome").replace('_', " ")),
        (
            "Failure policy",
            format!(
                "mode {}, max objects {}, max percent {}, grace {}s, operational {}, excluded {}, observed {}%",
                text("failure_policy.mode"),
                text("failure_policy.max_failed_objects"),
                fixed("failure_policy.max_failure_percent", 3),
                text("failure_policy.grace_seconds"),
                text("failure_policy.operational_failed_objects"),
                text("failure_policy.excluded_failed_objects"),
                fixed("failure_policy.observed_failure_percent", 3)
            ),
        ),
        ("Phases", phases.join(", ")),
        ("Request latency", timing("latency")),
        ("Request duration", timing("duration")),
        (
            "Not applicable",
            "object size, data moved, bandwidth, TTFB, object latency".into(),
        ),
        ("Outcome terminology", text("outcome_terminology")),
        (
            "Verification",
            format!(
                "pre-validation {} (complete {}), post-verification {} (complete {}, skipped {}), timeout {}s; {}; {}",
                flag("pre_validation_enabled"),
                flag("pre_validation_complete"),
                flag("post_verification_enabled"),
                flag("post_verification_complete"),
                flag("post_verification_skipped"),
                fixed("verification.timeout_seconds", 3),
                list(&[
                    ("verified absent", "verification.verified_absent"),
                    ("still present", "verification.still_present"),
                    ("unresolved", "verification.unresolved"),
                    ("correctness failures", "verification.correctness_failures"),
                    ("inconclusive", "verification.inconclusive_failures"),
                    ("residual", "verification.residual"),
                ]),
                text("verification.notice")
            ),
        ),
    ];
    if let (Some(record), Some(source)) = (record, source) {
        let number = |value: &Value| value.as_u64().unwrap_or(0);
        let workers = record["contributors"].as_array().map_or(0, Vec::len) as u64;
        lines.push((
            "Recovery inventory",
            format!(
                "{} residual of {} frozen targets (pre-cleanup, conservative, idempotent)",
                number(&record["residual_rows"]),
                number(&source["selected_record_count"])
            ),
        ));
        let name = |key: &str| source[key].as_str().unwrap_or("unknown");
        lines.push((
            "Artifact evidence",
            format!(
                "{} requests, {} targets, {workers} {}; selection {}/{} sha256 {}",
                number(&record["request_rows"]),
                number(&record["target_rows"]),
                plural(workers, "contributor", "contributors"),
                name("producer_kind"),
                name("producer_id"),
                name("manifest_sha256")
            ),
        ));
    }
    let lines = lines
        .into_iter()
        .map(|(label, text)| (label.to_owned(), text));
    let buckets = metrics["buckets"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|bucket| {
            let counts = ["selected", "attempted", "accepted", "failed"];
            let counts = counts.map(|name| format!("{name} {}", bucket[name]));
            let name = bucket["bucket"].as_str().unwrap_or_default();
            (format!("Bucket {name}"), counts.join(", "))
        });
    lines.chain(buckets).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::File;
    use serde_json::json;

    fn step(names: &[&str]) -> StepFiles {
        let files = names.iter().map(|name| File {
            name: format!("log/s/{name}"),
            status: "ok".into(),
            ..File::default()
        });
        StepFiles {
            step_id: "s".into(),
            files: files.collect(),
            ..StepFiles::default()
        }
    }

    #[test]
    fn files_of_workers_come_before_that_of_one_engine() {
        let paths = |names: &[&str], nodes| nic_paths(&step(names), nodes);
        assert_eq!(paths(&["nic.set.json"], 1), None);
        assert_eq!(
            paths(&["nic.paths.csv"], 1).unwrap(),
            "NIC paths: log/s/nic.paths.csv"
        );
        let some = [
            "nic.paths.csv",
            "nic.paths.node-002.csv",
            "nic.paths.node-000.csv",
        ];
        let expected = "NIC paths: log/s/nic.paths.node-NNN.csv (2 of 3 nodes)";
        assert_eq!(paths(&some, 3).unwrap(), expected);
    }

    #[test]
    fn event_loops_have_their_source() {
        let one = |route: &str, source: &str, event_loops: u64| json!({"route": route, "source": source, "event_loops": event_loops});
        for (contexts, expected) in [
            (json!([]), None),
            (
                json!([one("default", "default", 8)]),
                Some("8 (default, 32 hardware threads)"),
            ),
            (
                json!([one("nic_set", "storage.driver.threads", 8)]),
                Some("8 (NIC set, storage.driver.threads)"),
            ),
            (
                json!([one("default", "", 4), one("default", "", 4)]),
                Some("8 (2 drivers × 4, source not reported)"),
            ),
            (
                json!([one("default", "", 5), one("default", "", 3)]),
                Some("8 (2 drivers that differ, see event.loops*.json)"),
            ),
        ] {
            let loops = json!({"event_loops": 8, "hardware_threads": 32, "contexts": contexts});
            assert_eq!(
                Loops::deserialize(loops).unwrap().describe().as_deref(),
                expected
            );
        }
    }
}
