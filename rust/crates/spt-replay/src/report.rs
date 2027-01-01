//! What a user gets to see of a replay: its scenario, and a report about it.
use crate::{
    Archive, HOME, Note, Notes, Operation, Replay, Rewrite, Step, Target,
    archive::Launch,
    convert::{self, Task},
};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fmt::{self, Write},
};

pub(crate) const WARNING: &str = "warning";
pub(crate) const ERROR: &str = "error";

/// Where a replay comes from, and where it goes.
#[derive(Debug, Default)]
pub(crate) struct Source {
    pub folder: String,
    pub script: String,
    pub scenario: String,
    /// The extension of its scenario.
    pub format: String,
    /// How many of them there are today.
    endpoints: usize,
    hosts: usize,
    /// How many there were, or 0 if nobody knows.
    nodes: usize,
    clients: usize,
}

impl Source {
    pub(crate) fn new(archive: &Archive, target: &Target) -> Self {
        let format = archive.scenario.rsplit_once('.');
        Self {
            folder: archive.folder.to_string(),
            script: archive.script.clone(),
            scenario: archive.scenario.clone(),
            format: format.map_or(String::new(), |(_, format)| format.to_ascii_lowercase()),
            endpoints: target.endpoints.len(),
            hosts: target.hosts.len().max(1),
            nodes: archive.launch.nodes.len(),
            clients: archive.launch.clients.len(),
        }
    }
}

/// Tell what differs from the archived run without an effect on the steps.
pub(crate) fn warn(notes: &mut Notes, launch: &Launch, source: &Source) {
    match &*source.format {
        "json" => notes.warn("converted legacy JSON scenario to JS"),
        "js" => notes.warn("adapted legacy JS scenario for replay"),
        _ => {}
    }
    if !launch.ignored.is_empty() {
        let flags = launch.ignored.join(", ");
        notes.warn(format!(
            "replay does not keep these launch-script flags: {flags}"
        ));
    }
    if source.folder.starts_with("http://") {
        notes.warn("source uses unauthenticated HTTP");
    }
    let Source {
        endpoints,
        hosts,
        nodes,
        clients,
        ..
    } = source;
    if *nodes > 0 && *endpoints > 0 && nodes != endpoints {
        notes.warn(format!(
            "local endpoint count ({endpoints}) differs from archived storage node count ({nodes}); \
             concurrency was not rescaled"
        ));
    }
    if *clients > 0 && clients != hosts {
        notes.warn(format!(
            "local test-host count ({hosts}) differs from archived client count ({clients}); \
             workload shape was preserved"
        ));
    }
}

/// Text of an archive that cannot end its line.
fn one_line(text: &str) -> String {
    let text = text.trim().chars();
    text.map(|c| match c {
        '\u{2028}' | '\u{2029}' => ' ',
        c if c.is_control() => ' ',
        c => c,
    })
    .collect()
}

impl Replay {
    /// What its user can check before it starts.
    pub fn preflight(&self) -> String {
        struct Lines(String);
        impl Lines {
            fn add(&mut self, line: fmt::Arguments) {
                let line = one_line(&line.to_string());
                // Writing to a string does not fail.
                let _ = writeln!(self.0, "  {line}");
            }
        }
        let Self { source, .. } = self;
        let mut text = Lines("Replay preflight\n\nSource\n".into());
        text.add(format_args!("Folder: {}", source.folder));
        text.add(format_args!("Run script: {}", source.script));
        text.add(format_args!("Scenario: {}", source.scenario));
        text.add(format_args!("Format: {}", source.format.to_uppercase()));
        text.0 += "\nTarget\n";
        text.add(format_args!("Protocol: S3"));
        text.add(format_args!(
            "Endpoints: {} configured locally",
            source.endpoints
        ));
        if source.nodes > 0 {
            text.add(format_args!("Archived storage nodes: {}", source.nodes));
        }
        text.add(format_args!("Local test hosts: {}", source.hosts));
        if source.clients > 0 {
            text.add(format_args!("Archived clients: {}", source.clients));
        }
        text.add(format_args!("Bucket: {}", self.bucket));
        text.add(format_args!("Auth: local environment"));
        text.0 += "\nWorkload\n";
        for step in &self.steps {
            let mut more = String::new();
            let mut add = |name: &str, value: &str| {
                if !matches!(value, "" | "0") {
                    let _ = write!(more, "  {name}={value}");
                }
            };
            add("size", &step.size);
            add("concurrency", &step.concurrency.to_string());
            add("duration", &step.duration);
            add("count", &step.count.to_string());
            let Step {
                archive_id,
                step_id,
                operation,
                ..
            } = step;
            text.add(format_args!("{archive_id} -> {step_id}  {operation}{more}"));
        }
        if !self.rewrites.is_empty() {
            text.0 += "\nPath rewrites\n";
        }
        for Rewrite { from, to, .. } in &self.rewrites {
            text.add(format_args!("{from} -> {to}"));
        }
        if !self.operations.is_empty() {
            text.0 += "\nCommand operations\n";
        }
        for Operation {
            action,
            command,
            detail,
        } in &self.operations
        {
            let command = match command.trim() {
                "" => "<empty>",
                command => command,
            };
            text.add(format_args!("- {action}: {command} ({detail})"));
        }
        for (severity, title) in [(ERROR, "Errors"), (WARNING, "Warnings")] {
            let notes = self.notes.0.iter();
            let notes: Vec<_> = notes.filter(|note| note.severity == severity).collect();
            if !notes.is_empty() {
                let _ = writeln!(text.0, "\n{title}");
            }
            for note in notes {
                text.add(format_args!("- {}", note.message));
            }
        }
        text.0
    }

    /// The same for a program.
    pub fn metadata(&self, generated_at: &str, run_id: u64) -> String {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Metadata<'a> {
            generated_at: &'a str,
            run_id: u64,
            source_url: &'a str,
            run_script: &'a str,
            scenario: &'a str,
            scenario_format: &'a str,
            effective_bucket: &'a str,
            steps: &'a [Step],
            #[serde(skip_serializing_if = "<[_]>::is_empty")]
            path_rewrites: &'a [Rewrite],
            #[serde(skip_serializing_if = "<[_]>::is_empty")]
            command_operations: &'a [Operation],
            #[serde(skip_serializing_if = "<[_]>::is_empty")]
            diagnostics: &'a [Note],
        }
        let Self { source, .. } = self;
        let all = Metadata {
            generated_at,
            run_id,
            source_url: &source.folder,
            run_script: &source.script,
            scenario: &source.scenario,
            scenario_format: &source.format,
            effective_bucket: &self.bucket,
            steps: &self.steps,
            path_rewrites: &self.rewrites,
            command_operations: &self.operations,
            diagnostics: &self.notes.0,
        };
        serde_json::to_string_pretty(&all).expect("text and numbers") + "\n"
    }
}

/// The scenario that does these tasks.
pub(crate) fn script(tasks: &[Task], source: &Source) -> String {
    let mut text = format!(
        "// Made by spt replay from {}{}\nconst home = spt.homeDir();\n",
        one_line(&source.folder),
        one_line(&source.scenario)
    );
    for dir in directories(tasks) {
        let _ = writeln!(text, "new java.io.File({}).mkdirs();", literal(&dir));
    }
    for task in tasks {
        text.push('\n');
        let _ = match task {
            Task::Load {
                name,
                class,
                settings,
                ..
            } => writeln!(
                text,
                "// {}\n{class}.config({}).run();",
                one_line(name),
                write(&convert::nested(settings), 1)
            ),
            Task::Sleep(millis) => writeln!(text, "spt.sleep({millis});"),
            Task::Command {
                argv,
                cwd,
                output,
                times,
            } => {
                let argv: Vec<_> = argv.iter().map(|arg| literal(arg)).collect();
                let mut options = Vec::new();
                options.extend(cwd.as_ref().map(|cwd| format!("cwd: {}", literal(cwd))));
                options.extend(output.as_ref().map(|(path, append)| {
                    let kind = if *append { "appendTo" } else { "to" };
                    format!("stdout: {{{kind}: {}}}", literal(path))
                }));
                let options = match &options[..] {
                    [] => String::new(),
                    options => format!(", {{{}}}", options.join(", ")),
                };
                let repeat = match times {
                    1 => String::new(),
                    times => format!("for (let i = 0; i < {times}; i++) "),
                };
                writeln!(text, "{repeat}spt.exec([{}]{options});", argv.join(", "))
            }
        };
    }
    text
}

/// The directories that the tasks need and no step makes.
fn directories(tasks: &[Task]) -> BTreeSet<String> {
    let steps = tasks.iter().filter_map(|task| match task {
        Task::Load { id, .. } => Some(format!("{HOME}/log/{id}")),
        _ => None,
    });
    let steps: BTreeSet<_> = steps.collect();
    let mut all = BTreeSet::new();
    for task in tasks {
        if let Task::Command { cwd: Some(cwd), .. } = task {
            all.insert(cwd.clone());
        }
        let files = task.files();
        let parents = files.iter().filter_map(|file| file.rsplit_once('/'));
        all.extend(parents.map(|(dir, _)| dir.to_owned()));
    }
    all.retain(|dir| dir != HOME && dir.starts_with(HOME) && !steps.contains(dir));
    all
}

/// A string of the scenario. Paths of the run begin with its directory.
fn literal(text: &str) -> String {
    let quote = |text: &str| Value::from(text).to_string();
    match text.strip_prefix(HOME) {
        Some("") => "home".into(),
        Some(rest) if rest.starts_with('/') => format!("home + {}", quote(rest)),
        _ => quote(text),
    }
}

/// A value of the scenario in lines of their own.
fn write(value: &Value, depth: usize) -> String {
    let dent = "  ".repeat(depth);
    let end = "  ".repeat(depth - 1);
    let list = |parts: Vec<String>, [open, close]: [char; 2]| {
        let lines: Vec<_> = parts.iter().map(|part| format!("{dent}{part}")).collect();
        format!("{open}\n{}\n{end}{close}", lines.join(",\n"))
    };
    match value {
        Value::Object(fields) if !fields.is_empty() => {
            let pair = |(key, value)| format!("{}: {}", Value::from(key), write(value, depth + 1));
            let pairs = fields.iter().map(|(key, value)| (key.as_str(), value));
            list(pairs.map(pair).collect(), ['{', '}'])
        }
        Value::Array(all) if !all.is_empty() => {
            let all = all.iter().map(|one| write(one, depth + 1));
            list(all.collect(), ['[', ']'])
        }
        Value::String(text) => literal(text),
        plain => plain.to_string(),
    }
}
