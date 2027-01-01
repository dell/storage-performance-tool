//! Scenarios of old engines in JSON.
use crate::{
    Notes, class,
    convert::{self, Act},
    problem,
    vars::Variables,
};
use serde_json::{Value, json};
use spt_config::{Config, Setting};
use std::collections::BTreeSet;

/// The settings that say what a step does. The others are those of an engine
/// that had other names, values and defaults for them.
const KEPT: [&str; 23] = [
    "item-data-ranges-random",
    "item-data-size",
    "item-data-verify",
    "item-input-file",
    "item-input-path",
    "item-output-file",
    "item-output-path",
    "load-op-limit-count",
    "load-op-limit-fail-count",
    "load-op-limit-rate",
    "load-op-recycle-mode",
    "load-op-shuffle",
    "load-op-type",
    "load-step-id",
    "load-step-limit-size",
    "load-step-limit-time",
    "output-metrics-threshold",
    "storage-driver-limit-concurrency",
    "storage-driver-limit-queue-input",
    "storage-driver-type",
    "storage-net-node-addrs",
    "storage-net-node-port",
    "storage-targetBucket-provision",
];
const KEPT_BELOW: [&str; 5] = [
    "storage-net-endpoint-",
    "storage-net-interfaces",
    "storage-net-nodeInterfaces",
    "storage-net-ssl-",
    "storage-targetBucket-",
];

/// Names that the table of aliases does not have.
const OLD: [(&str, &str); 3] = [
    ("load-generator-recycle-enabled", "load-op-recycle-mode"),
    ("load-limit-count", "load-op-limit-count"),
    ("storage-net-ssl", "storage-net-ssl-enabled"),
];

/// Names that win over others for the same setting, the best one first.
const FIRST: [&str; 7] = [
    "test-step-limit-count",
    "load-op-limit-count",
    "load-limit-concurrency",
    "storage-driver-limit-concurrency",
    "load-op-limit-fail-count",
    "load-op-type",
    "output-metrics-threshold",
];

/// No limit, like a setting that is not there.
const ZERO_IS_NONE: [&str; 5] = [
    "item-data-ranges-random",
    "load-op-limit-count",
    "load-op-limit-fail-count",
    "storage-driver-limit-concurrency",
    "storage-driver-limit-queue-input",
];

/// Without these, a step is another one.
const NEEDED: [&str; 7] = [
    "item-input-file",
    "item-output-file",
    "load-op-limit-count",
    "load-step-id",
    "load-step-limit-time",
    "storage-driver-type",
    "storage-targetBucket-count",
];

/// What the steps of a scenario do.
pub(crate) fn read(
    source: &[u8],
    vars: &Variables,
    config: &Config,
    notes: &mut Notes,
) -> Vec<Act> {
    let scenario: Value = match serde_json::from_slice(source) {
        Ok(scenario) => scenario,
        Err(e) => {
            let text = format!("parse legacy JSON scenario: {e}");
            notes.fail(problem(class::JSON, text));
            return Vec::new();
        }
    };
    let kind = |value: &Value| {
        let kind = value["type"].as_str().unwrap_or_default();
        kind.trim().to_ascii_lowercase()
    };
    let list = |name: &str| scenario[name].as_array().filter(|list| !list.is_empty());
    let Some(steps) = list("steps").or_else(|| list("jobs")) else {
        let text = "scenario contains no steps or jobs";
        notes.fail(problem(class::NO_STEPS, text));
        return Vec::new();
    };
    if [&scenario]
        .into_iter()
        .chain(steps)
        .any(|one| kind(one) == "parallel")
    {
        let text = "parallel scenarios are not implemented for replay";
        notes.fail(problem(class::PARALLEL, text));
        return Vec::new();
    }
    let mut acts = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        match &*kind(step) {
            kind @ ("load" | "precondition") => {
                let mut all = scenario["config"].clone();
                merge(&mut all, &step["config"]);
                let name = format!("archive-step-{:03}", i + 1);
                let (settings, later) = settings(&all, vars, config);
                let id = settings.iter().find(|one| one.path == "load-step-id");
                let name = id.and_then(|id| convert::text(&id.value)).unwrap_or(name);
                later.tell(&name, notes);
                acts.push(Act::Load {
                    class: (kind == "precondition").then(|| "PreconditionLoad".into()),
                    settings,
                    name,
                });
            }
            "command" => {
                let line = step["value"].as_str().unwrap_or_default();
                acts.push(Act::Line(line.to_owned()));
            }
            other => notes.warn(format!("unsupported step type {other:?} skipped")),
        }
    }
    acts
}

/// Put the settings of a step over those of its scenario.
fn merge(base: &mut Value, over: &Value) {
    match (base, over) {
        (_, Value::Null) => {}
        (Value::Object(base), Value::Object(over)) => {
            for (key, value) in over {
                merge(base.entry(key).or_insert(Value::Null), value);
            }
        }
        (base, over) => *base = over.clone(),
    }
}

/// Each setting with its path.
pub(crate) fn flatten(value: &Value, path: &mut Vec<String>, all: &mut Vec<(Vec<String>, Value)>) {
    match value {
        Value::Object(fields) if !fields.is_empty() => {
            for (key, value) in fields {
                path.push(key.clone());
                flatten(value, path, all);
                path.pop();
            }
        }
        Value::Null => {}
        value => all.push((path.clone(), value.clone())),
    }
}

/// What to tell about a step, whose name is among its settings.
#[derive(Default)]
struct Later {
    ignored: BTreeSet<String>,
    /// Settings with a variable that nobody knows.
    unknown: Vec<(String, String)>,
}

impl Later {
    fn tell(self, step: &str, notes: &mut Notes) {
        for path in self.ignored {
            notes.warn(format!(
                "step {step} ignores unmodeled JSON config path {path}"
            ));
        }
        for (path, name) in self.unknown {
            let text = format!("step {step} has unresolved variable {name} in {path}");
            if NEEDED.contains(&&*path) {
                notes.fail(problem(class::VARIABLE, text));
            } else {
                notes.warn(format!("{text}; replay leaves the setting out"));
            }
        }
    }
}

fn settings(given: &Value, vars: &Variables, config: &Config) -> (Vec<Setting>, Later) {
    let mut all = Vec::<Setting>::new();
    let mut later = Later::default();
    let mut leaves = Vec::new();
    flatten(given, &mut Vec::new(), &mut leaves);
    let mut leaves: Vec<_> = leaves
        .into_iter()
        .map(|(path, value)| (path.join("-"), path.join("."), value))
        .collect();
    let rank = |name: &str| FIRST.iter().position(|first| *first == name);
    leaves.sort_by_key(|(name, ..)| rank(name).unwrap_or(FIRST.len()));
    for (name, path, value) in leaves {
        let old = OLD.iter().find(|(old, _)| *old == name);
        let name = old.map_or(&*name, |(_, new)| *new);
        let found = config.settings(&json!({name: value})).unwrap_or_default();
        let [Setting { path: known, .. }] = &found[..] else {
            later.ignore(path);
            continue;
        };
        if !KEPT.contains(&&**known) && !KEPT_BELOW.iter().any(|start| known.starts_with(start)) {
            later.ignore(path);
            continue;
        }
        let same = |one: &Setting| one.path == *known && one.key == found[0].key;
        if all.iter().any(same) {
            continue;
        }
        if let Some(missing) = missing(&value, vars) {
            later.unknown.push((known.clone(), missing));
            continue;
        }
        let value = expand(&found[0].value, vars);
        let zero = |value: &Value| convert::text(value).is_some_and(|text| text.trim() == "0");
        let none = |value: &Value| ZERO_IS_NONE.contains(&&**known) && zero(value);
        if let Some(value) = value.filter(|value| !none(value)) {
            all.push(Setting {
                value,
                ..found[0].clone()
            });
        }
    }
    (all, later)
}

impl Later {
    /// These trees have many settings that no replay needs.
    fn ignore(&mut self, path: String) {
        let trees = ["item.naming", "storage.net.http"];
        let tree = trees.into_iter().find(|tree| path.starts_with(tree));
        self.ignored.insert(tree.map_or(path, str::to_owned));
    }
}

fn missing(value: &Value, vars: &Variables) -> Option<String> {
    match value {
        Value::String(text) => vars.missing(text).map(str::to_owned),
        Value::Array(list) => list.iter().find_map(|one| missing(one, vars)),
        _ => None,
    }
}

/// None if nothing is left.
fn expand(value: &Value, vars: &Variables) -> Option<Value> {
    match value {
        Value::String(text) => {
            let text = vars.expand(text);
            (!text.trim().is_empty()).then(|| text.trim().into())
        }
        Value::Array(list) => {
            let list: Vec<_> = list.iter().filter_map(|one| expand(one, vars)).collect();
            (!list.is_empty()).then(|| list.into())
        }
        value => Some(value.clone()),
    }
}
