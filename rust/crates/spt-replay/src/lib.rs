//! Turn the archived scenario of a run of SPT or Mongoose into one for the
//! storage and the workers of today. Nothing in here starts a command, writes
//! a file or uses the network.
mod archive;
mod convert;
mod legacy;
mod report;
mod script;
mod shell;
mod vars;

pub use archive::{Archive, fetch};
pub use convert::convert;

use serde::Serialize;

/// Where a run has its files, in the paths of an archive and of a report.
const HOME: &str = "${MONGOOSE_DIR}";

/// The names of reasons for which there is no replay. Programs depend on them.
pub mod class {
    pub const AMBIGUOUS_RUN_SCRIPT: &str = "ambiguous_run_script";
    pub const ARTIFACT_TOO_LARGE: &str = "artifact_too_large";
    pub const BAD_LINK: &str = "invalid_artifact_link";
    pub const BUCKETS: &str = "unsupported_bucket_set";
    pub const COMMAND: &str = "unsupported_command_step";
    pub const ENDPOINT_SELECTION: &str = "invalid_endpoint_selection";
    pub const ESCAPED_LINK: &str = "escaped_artifact_link";
    pub const HTTP: &str = "http_fetch_error";
    pub const ITEMS: &str = "unsupported_item_source";
    pub const ITEM_PATH_LABEL: &str = "unknown_item_path_label";
    pub const JS_COMMAND: &str = "unsupported_js_processbuilder";
    pub const JS_LOAD: &str = "unsupported_js_load_factory";
    pub const JSON: &str = "legacy_json_parse_error";
    pub const LOAD_OPERATION: &str = "unsupported_load_operation";
    pub const NO_BUCKET: &str = "missing_bucket";
    pub const NO_ENDPOINTS: &str = "missing_local_endpoints";
    pub const NO_LIMIT: &str = "missing_step_limit";
    pub const NO_LOADS: &str = "scenario_no_load_steps";
    pub const NO_RUN_SCRIPT: &str = "missing_run_script";
    pub const NO_SCENARIO: &str = "scenario_missing";
    pub const NO_SCENARIO_IN_SCRIPT: &str = "run_script_missing_scenario";
    pub const NO_STEPS: &str = "scenario_no_steps_or_jobs";
    pub const PARALLEL: &str = "parallel_unimplemented";
    pub const PROTOCOL: &str = "unsupported_protocol";
    pub const SCENARIO_FORMAT: &str = "unsupported_scenario_format";
    pub const SCENARIO_NOT_FOUND: &str = "scenario_not_found";
    pub const SCRIPT: &str = "scenario_script_error";
    pub const SETTING: &str = "unsupported_setting";
    pub const SOURCE_URL: &str = "invalid_source_url";
    pub const TIMEOUT: &str = "timeout";
    pub const UNKNOWN: &str = "unknown_error";
    pub const VARIABLE: &str = "unresolved_variable";
}

/// Why there is no replay, for a program and for a reader.
#[derive(Clone, Debug, PartialEq)]
pub struct Problem {
    pub class: &'static str,
    pub text: String,
}

pub fn problem(class: &'static str, text: impl Into<String>) -> Problem {
    let text = text.into();
    Problem { class, text }
}

/// Where a replay runs.
#[derive(Clone, Debug, Default)]
pub struct Target {
    pub endpoints: Vec<String>,
    /// The names of the workers, if there are any.
    pub hosts: Vec<String>,
    /// That of the archive is used if it is empty.
    pub bucket: String,
    /// The value of storage.driver.type.
    pub driver: String,
    /// The names of steps begin with the label and end with the operation.
    pub label: String,
    pub stamp: String,
    /// What the user has chosen, which is always right.
    pub selection: Selection,
}

/// How requests get to the endpoints, as far as it is known.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Selection {
    pub mode: Option<String>,
    /// In milliseconds.
    pub dns_timeout: Option<u64>,
    pub connect_timeout: Option<u64>,
}

/// What a reader has to know. An error means that there is no replay.
#[derive(Clone, Debug, Serialize)]
struct Note {
    severity: &'static str,
    #[serde(skip_serializing_if = "str::is_empty")]
    code: &'static str,
    message: String,
}

#[derive(Debug, Default)]
struct Notes(Vec<Note>);

impl Notes {
    fn add(&mut self, severity: &'static str, code: &'static str, message: String) {
        let same = |note: &Note| note.severity == severity && note.message == message;
        if !self.0.iter().any(same) {
            self.0.push(Note {
                severity,
                code,
                message,
            });
        }
    }

    fn warn(&mut self, text: impl Into<String>) {
        self.add(report::WARNING, "", text.into());
    }

    fn fail(&mut self, problem: Problem) {
        self.add(report::ERROR, problem.class, problem.text);
    }
}

/// A step of the replay, as its reader gets it.
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Step {
    archive_id: String,
    step_id: String,
    operation: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    size: String,
    #[serde(skip_serializing_if = "is_zero")]
    concurrency: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    duration: String,
    #[serde(skip_serializing_if = "is_zero")]
    count: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// A file of a step whose path has another ID now.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Rewrite {
    archive_id: String,
    step_id: String,
    from: String,
    to: String,
}

/// What became of an archived command.
#[derive(Clone, Debug, Serialize)]
struct Operation {
    action: &'static str,
    command: String,
    detail: String,
}

/// An archived run that has become a scenario of today.
#[derive(Debug, Default)]
pub struct Replay {
    source: report::Source,
    /// Where new objects go.
    pub bucket: String,
    /// How requests get to the endpoints, if the user has not said it.
    pub selection: Selection,
    /// The scenario. Not there if it cannot be used.
    pub script: Option<String>,
    steps: Vec<Step>,
    rewrites: Vec<Rewrite>,
    operations: Vec<Operation>,
    notes: Notes,
}

impl Replay {
    /// Why it cannot be used. Its class is that of the first reason.
    pub fn problem(&self) -> Option<Problem> {
        let errors = self.notes.0.iter();
        let errors = errors.filter(|note| note.severity == report::ERROR);
        let errors: Vec<_> = errors.collect();
        let texts: Vec<_> = errors.iter().map(|note| &*note.message).collect();
        Some(problem(errors.first()?.code, texts.join("; ")))
    }

    /// Tell its reader more, before the report.
    pub fn warn(&mut self, text: impl Into<String>) {
        self.notes.warn(text);
    }

    pub fn step_ids(&self) -> impl Iterator<Item = &str> {
        self.steps.iter().map(|step| &*step.step_id)
    }

    pub fn shape(&self) -> Shape {
        fn common<T: Clone + Default + PartialEq>(steps: &[Step], of: impl Fn(&Step) -> &T) -> T {
            let mut all = steps.iter().map(of);
            let first = all.next().cloned().unwrap_or_default();
            match all.all(|one| *one == first) {
                true => first,
                false => T::default(),
            }
        }
        let steps = &self.steps[..];
        let (size, concurrency) = (
            common(steps, |step| &step.size),
            common(steps, |step| &step.concurrency),
        );
        let mut shape = Shape {
            size,
            concurrency: u32::try_from(concurrency).unwrap_or(0),
            ..Shape::default()
        };
        // Neither tells how long a step takes that has both.
        if steps.iter().all(|step| step.count == 0) {
            shape.duration = common(steps, |step| &step.duration);
        }
        if steps.iter().all(|step| step.duration.is_empty()) {
            shape.count = common(steps, |step| &step.count);
        }
        shape
    }
}

/// What all steps have in common, as the archive has it. The rest is empty
/// or 0.
#[derive(Debug, Default, PartialEq)]
pub struct Shape {
    pub size: String,
    pub concurrency: u32,
    pub duration: String,
    pub count: u64,
}
