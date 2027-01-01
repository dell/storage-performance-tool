//! Put the steps and commands of an archived run into a scenario of today.
use crate::{
    Archive, HOME, Operation, Problem, Replay, Rewrite, Selection, Step, Target, class, legacy,
    problem, report, script,
    shell::{self, Line},
    vars::{self, Variables},
};
use serde_json::{Map, Value, json};
use spt_config::{Config, Setting};
use std::collections::{BTreeMap, BTreeSet};

/// What an archived scenario does next.
pub(crate) enum Act {
    Load {
        /// The name of its class, or none if its operation tells it.
        class: Option<String>,
        /// A later one replaces an earlier one.
        settings: Vec<Setting>,
        /// Its ID, or what its reader can call it.
        name: String,
    },
    /// A line for a shell.
    Line(String),
    Command(spt_js::Command),
    /// In milliseconds.
    Sleep(f64),
}

/// What the new scenario does next. Files of the run have a path below [HOME].
pub(crate) enum Task {
    Load {
        name: String,
        id: String,
        class: String,
        settings: BTreeMap<(String, Option<String>), Value>,
    },
    Command {
        argv: Vec<String>,
        cwd: Option<String>,
        output: Option<(String, bool)>,
        times: u32,
    },
    Sleep(f64),
}

/// Settings of the archived environment. The current options have their own.
const LEFT_OUT: [&str; 5] = [
    "load-step-node-",
    "run-",
    "storage-auth-",
    "storage-net-endpoint-",
    "storage-net-node-",
];

/// Settings that name a list of objects or other data, and the one that gets a list.
const INPUTS: [&str; 3] = [
    "item-data-input-file",
    "item-input-file",
    "load-op-delete-input-file",
];
const OUTPUT: &str = "item-output-file";

const TIME: &str = "load-step-limit-time";
const COUNT: &str = "load-op-limit-count";
const TLS: &str = "storage-net-ssl-enabled";

pub(crate) fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.trim().to_owned()),
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        _ => None,
    }
}

/// The path below the directory of its engine that an archived file had.
fn in_home(path: &str) -> Option<String> {
    let path = path.trim();
    let homes = [HOME, "/opt/mongoose/current", "/opt/mongoose"];
    let below = |home| {
        let rest = path.strip_prefix(home)?;
        (rest.is_empty() || rest.starts_with('/')).then_some(rest)
    };
    let rest = homes.into_iter().find_map(below)?;
    let parts = rest.split('/').filter(|part| !matches!(*part, "" | "."));
    let parts: Vec<_> = parts.collect();
    let plain = !parts.iter().any(|part| *part == ".." || part.contains('$'));
    plain.then(|| parts.join("/"))
}

fn join(dir: &str, name: &str) -> String {
    if name.is_empty() {
        dir.to_owned()
    } else {
        format!("{dir}/{name}")
    }
}

struct Conversion<'a> {
    target: &'a Target,
    vars: Variables,
    replay: Replay,
    /// The archived and the new ID of each step.
    ids: Vec<(String, String)>,
    /// How many of them came before.
    loads: usize,
    tasks: Vec<Task>,
    /// What the steps say about their way to the endpoints.
    selections: Vec<Selection>,
    interfaces: BTreeSet<String>,
}

/// Make a scenario out of an archived run.
pub fn convert(archive: &Archive, target: &Target) -> Replay {
    let launch = &archive.launch;
    let mut replay = Replay {
        source: report::Source::new(archive, target),
        ..Replay::default()
    };
    let exported = launch.exports.get("BUCKET").map_or("", String::as_str);
    let bucket = [&target.bucket, &launch.output_path, exported];
    let mut bucket = bucket.map(|name| name.trim().trim_matches('/')).into_iter();
    let bucket = bucket.find(|name| !name.is_empty() && !vars::has_secret(name));
    replay.bucket = bucket.unwrap_or_default().to_owned();
    if target.endpoints.is_empty() {
        let text = "local endpoints are required for replay";
        replay.notes.fail(problem(class::NO_ENDPOINTS, text));
    }
    if replay.bucket.is_empty() {
        let text = "bucket is required; set --bucket, S3_BUCKET, or archived BUCKET";
        replay.notes.fail(problem(class::NO_BUCKET, text));
    }
    let config = match Config::load() {
        Ok(config) => config,
        Err(e) => {
            replay.notes.fail(problem(class::UNKNOWN, e));
            return replay;
        }
    };
    let notes = &mut replay.notes;
    let vars = Variables::new(launch, target, &replay.bucket, notes);
    let acts = match &*replay.source.format {
        "json" => legacy::read(&archive.source, &vars, &config, notes),
        "js" => script::read(&archive.source, &vars, &config, notes),
        other => {
            let text = format!("scenario format {other:?} is not implemented for replay");
            notes.fail(problem(class::SCENARIO_FORMAT, text));
            Vec::new()
        }
    };
    let mut all = Conversion {
        target,
        vars,
        replay,
        ids: Vec::new(),
        loads: 0,
        tasks: Vec::new(),
        selections: Vec::new(),
        interfaces: BTreeSet::new(),
    };
    all.name_steps(&acts);
    let read = all.replay.problem().is_none();
    for act in acts {
        if let Err(e) = all.add(act) {
            all.replay.notes.fail(e);
        }
    }
    if all.ids.is_empty() && read {
        let text = "scenario contains no load steps";
        all.replay.notes.fail(problem(class::NO_LOADS, text));
    }
    all.finish(&config);
    let mut replay = all.replay;
    report::warn(&mut replay.notes, launch, &replay.source);
    replay
}

/// The class of a step, and its operation.
fn operation(
    class: Option<&str>,
    settings: &[Setting],
    step: &str,
) -> Result<(String, &'static str), Problem> {
    let given = settings.iter().rfind(|one| one.path == "load-op-type");
    let given = given.and_then(|one| text(&one.value)).unwrap_or_default();
    let given = given.to_ascii_lowercase();
    let fixed = match class {
        Some("PreconditionLoad" | "CreateLoad") => "create",
        Some("ReadLoad") => "read",
        Some("UpdateLoad") => "update",
        Some("DeleteLoad") => "delete",
        Some("StatLoad") => "stat",
        Some("Load") | None => match &*given {
            "" | "create" | "write" => "create",
            "read" => "read",
            "update" => "update",
            "delete" => "delete",
            _ => {
                let text = format!("unsupported load operation {given:?} in step {step}");
                return Err(problem(class::LOAD_OPERATION, text));
            }
        },
        Some(other) => {
            let text = format!("unsupported JavaScript load factory {other}");
            return Err(problem(class::JS_LOAD, text));
        }
    };
    let class = class.unwrap_or(match fixed {
        "read" => "ReadLoad",
        "update" => "UpdateLoad",
        "delete" => "DeleteLoad",
        _ => "Load",
    });
    Ok((class.to_owned(), fixed))
}

impl Conversion<'_> {
    fn name_steps(&mut self, acts: &[Act]) {
        let Target { label, stamp, .. } = self.target;
        for act in acts {
            if let Act::Load {
                class,
                settings,
                name,
            } = act
            {
                let end = match operation(class.as_deref(), settings, name) {
                    Ok((class, _)) if class == "PreconditionLoad" => "seed",
                    Ok((_, operation)) => operation,
                    Err(_) => "unknown",
                };
                let id = format!("{label}-{:03}-{stamp}-{end}", self.ids.len() + 1);
                self.ids.push((name.clone(), id));
            }
        }
    }

    fn add(&mut self, act: Act) -> Result<(), Problem> {
        match act {
            Act::Load {
                class,
                settings,
                name,
            } => {
                self.loads += 1;
                self.load(class.as_deref(), settings, name)
            }
            Act::Sleep(millis) => {
                let command = format!("sleep {}", millis / 1000.0);
                self.report(command, Ok("sleep converted to a pause"));
                self.tasks.push(Task::Sleep(millis));
                Ok(())
            }
            Act::Line(line) => self.commands(&line, None, None),
            Act::Command(command) => match &command.argv[..] {
                [shell, option, line]
                    if option == "-c" && matches!(&**shell, "sh" | "/bin/sh" | "/bin/bash") =>
                {
                    self.commands(line, None, Some(&command))
                }
                argv => {
                    let shown = argv.join(" ");
                    let line = Line {
                        argv: argv.to_vec(),
                        cwd: command.cwd.clone(),
                        output: command.output.clone().map(|out| (out.path, out.append)),
                        times: 1,
                    };
                    self.commands(&shown, Some(line), Some(&command))
                }
            },
        }
    }

    fn report(&mut self, command: String, result: Result<&str, &str>) {
        let (action, detail) = match result {
            Ok(detail) => ("converted", detail),
            Err(detail) => ("rejected", detail),
        };
        self.replay.operations.push(Operation {
            action,
            command: command.replace(['\n', '\r'], " "),
            detail: detail.to_owned(),
        });
    }

    /// Commands as a reader knows them, and if it is only one, as it is.
    fn commands(
        &mut self,
        shown: &str,
        one: Option<Line>,
        js: Option<&spt_js::Command>,
    ) -> Result<(), Problem> {
        let what = match js {
            Some(_) => "unsupported JavaScript command",
            None => "unsupported command step",
        };
        let class = js.map_or(class::COMMAND, |_| class::JS_COMMAND);
        let result = self.lines(shown, one, js).and_then(|lines| {
            let tasks = lines.into_iter().map(|line| self.command(line));
            tasks.collect::<Result<Vec<_>, _>>()
        });
        match result {
            Ok(tasks) => {
                let sleeps = tasks.iter().all(|task| matches!(task, Task::Sleep(_)));
                let detail = match sleeps {
                    true => "sleep converted to a pause",
                    false => "safe file command(s) run without a shell",
                };
                self.report(shown.to_owned(), Ok(detail));
                self.tasks.extend(tasks);
                Ok(())
            }
            Err(e) if e.class == class::VARIABLE => {
                self.report(shown.to_owned(), Err(&e.text));
                Err(e)
            }
            Err(e) => {
                self.report(shown.to_owned(), Err(&e.text));
                Err(problem(class, format!("{what}: {shown}; {}", e.text)))
            }
        }
    }

    fn lines(
        &self,
        shown: &str,
        one: Option<Line>,
        js: Option<&spt_js::Command>,
    ) -> Result<Vec<Line>, Problem> {
        if let Some(line) = one {
            return Ok(vec![line]);
        }
        if let Some(name) = self.vars.missing(shown) {
            let text = format!("command step has unresolved variable {name}");
            return Err(problem(class::VARIABLE, text));
        }
        let text = self.vars.expand(shown);
        if vars::has_secret(&text) {
            let text = "it needs an archived credential";
            return Err(problem(class::COMMAND, text));
        }
        let lines = shell::commands(&text);
        let refused = || problem(class::COMMAND, "a replay has no shell for it");
        let mut lines = lines.ok_or_else(refused)?;
        // The script can give the shell a directory and a file for all of it.
        if let Some(js) = js {
            let output = js.output.clone().map(|out| (out.path, out.append));
            if output.is_some() && lines.len() > 1 {
                return Err(refused());
            }
            for line in &mut lines {
                line.cwd = line.cwd.take().or_else(|| js.cwd.clone());
                line.output = line.output.take().or_else(|| output.clone());
            }
        }
        Ok(lines)
    }

    /// The new ID of a step that had `label`. Names can be there twice: a file
    /// is that of the step before, or of the next one if there is none.
    /// `own` is the step that asks, if it can mean itself.
    fn id_of(&self, label: &str, own: bool) -> Option<String> {
        let before = if own { self.loads } else { self.before() };
        let (before, after) = self.ids.split_at(before.min(self.ids.len()));
        let same = |(name, _): &&(String, String)| name == label;
        let mut all = before.iter().rev().chain(after);
        all.find(same).map(|(_, id)| id.clone())
    }

    /// How many steps are over when the current one or a command begins.
    fn before(&self) -> usize {
        let done = self
            .tasks
            .iter()
            .filter(|task| matches!(task, Task::Load { .. }));
        // A step that was refused counts too.
        done.count().max(self.loads.saturating_sub(1))
    }

    /// Where a file of the archived run is now. None if it was elsewhere.
    fn place(&mut self, path: &str, own: bool) -> Result<Option<String>, String> {
        let Some(rest) = in_home(path) else {
            return Ok(None);
        };
        let of_step = rest
            .strip_prefix("log/")
            .and_then(|rest| rest.split_once('/'));
        let Some((label, file)) = of_step.filter(|(_, file)| !file.contains('/')) else {
            return Ok(Some(join(HOME, &rest)));
        };
        let id = self.id_of(label, own).ok_or(label)?;
        let to = format!("{HOME}/log/{id}/{file}");
        self.rewrite(label, &id, path, &to);
        Ok(Some(to))
    }

    fn rewrite(&mut self, label: &str, id: &str, from: &str, to: &str) {
        let one = Rewrite {
            archive_id: label.into(),
            step_id: id.into(),
            from: from.into(),
            to: to.into(),
        };
        if !self.replay.rewrites.contains(&one) {
            self.replay.rewrites.push(one);
        }
    }

    fn command(&mut self, line: Line) -> Result<Task, Problem> {
        let wrong = |text: String| problem(class::COMMAND, text);
        let Line {
            mut argv,
            cwd,
            output,
            times,
        } = line;
        if argv.iter().any(|arg| vars::has_secret(arg)) {
            return Err(wrong("it needs an archived credential".into()));
        }
        if let [sleep, _] = &argv[..]
            && sleep == "sleep"
        {
            spt_js::check_command(&argv).map_err(wrong)?;
            let seconds: f64 = argv[1].trim_end_matches('s').parse().unwrap_or(0.0);
            return Ok(Task::Sleep(seconds * 1000.0 * f64::from(times)));
        }
        let cwd = cwd.map(|dir| self.directory(&dir)).transpose()?.flatten();
        // The expression of sed is no name.
        let first = match argv.first().map(String::as_str) {
            Some("sed") => argv.len() - 1,
            _ => 1,
        };
        for arg in argv.iter_mut().skip(first) {
            *arg = self.argument(arg)?;
        }
        let output = output.map(|(path, append)| {
            let path = self.argument(&path)?;
            let dir = cwd.as_deref().unwrap_or(HOME);
            let whole = path.starts_with(HOME);
            Ok::<_, Problem>((if whole { path } else { join(dir, &path) }, append))
        });
        let output = output.transpose()?;
        let writes = spt_js::check_command(&argv).map_err(wrong)?;
        if writes && output.is_none() {
            return Err(wrong("nobody would get its output".into()));
        }
        Ok(Task::Command {
            argv,
            cwd,
            output,
            times,
        })
    }

    /// The directory of a command. None for that of the run.
    fn directory(&mut self, path: &str) -> Result<Option<String>, Problem> {
        let refuse = |text: String| problem(class::COMMAND, text);
        let rest = in_home(path)
            .ok_or_else(|| refuse(format!("unsupported command working directory: {path}")))?;
        let label = rest
            .strip_prefix("log/")
            .filter(|label| !label.contains('/'));
        let dir = match label {
            Some(label) => {
                let id = self
                    .id_of(label, false)
                    .ok_or_else(|| unknown_label(label))?;
                let dir = format!("{HOME}/log/{id}");
                self.rewrite(label, &id, path, &dir);
                dir
            }
            None => join(HOME, &rest),
        };
        Ok(Some(dir).filter(|dir| dir != HOME))
    }

    fn argument(&mut self, arg: &str) -> Result<String, Problem> {
        let placed = self.place(arg, false);
        if let Some(path) = placed.map_err(|label| unknown_label(&label))? {
            return Ok(path);
        }
        let safe = |c: char| c.is_ascii_alphanumeric() || "._:-".contains(c);
        if arg.is_empty() || arg.contains("..") || !arg.chars().all(safe) {
            let text = format!("unsupported command argument {arg:?}");
            return Err(problem(class::COMMAND, text));
        }
        Ok(arg.to_owned())
    }

    fn load(
        &mut self,
        class: Option<&str>,
        settings: Vec<Setting>,
        name: String,
    ) -> Result<(), Problem> {
        let (class, operation) = operation(class, &settings, &name)?;
        let refuse = |class, text: String| Err(problem(class, format!("step {name} {text}")));
        let mut kept = BTreeMap::new();
        let mut selection = Selection::default();
        let mut finds_objects = false;
        for Setting { path, key, value } in settings {
            let given = text(&value).unwrap_or_default();
            let millis = || given.parse().ok().filter(|n| *n > 0);
            // A later setting can take one away.
            let empty = value.is_null() || value == "" || value == json!([]);
            match &*path {
                "load-step-id"
                | "load-step-idAutoGenerated"
                | "load-op-type"
                | "item-output-path" => {}
                "storage-driver-type" => protocol(&given)?,
                "storage-net-endpoint-selection" => {
                    selection.mode = Some(given).filter(|mode| !matches!(&**mode, "" | "default"));
                }
                "storage-net-endpoint-dns-timeoutMilliSec" => selection.dns_timeout = millis(),
                "storage-net-endpoint-connect-timeoutMilliSec" => {
                    selection.connect_timeout = millis();
                }
                "storage-net-endpoint-hostname" | "storage-net-endpoint-dns-server" if !empty => {
                    self.replay.warn(
                        "replay never reuses the hostname or DNS server of an archived endpoint \
                         selection; set --endpoint-hostname or --dns-server if needed",
                    );
                }
                "storage-net-interfaces" | "storage-net-nodeInterfaces" if !empty => {
                    let host = key.map_or(String::new(), |host| format!(".{host}"));
                    let list = match &value {
                        Value::Array(list) => {
                            list.iter().filter_map(text).collect::<Vec<_>>().join(",")
                        }
                        _ => given,
                    };
                    let path = path.replace('-', ".");
                    self.interfaces.insert(format!("{path}{host}={list}"));
                }
                "item-input-path" => finds_objects = !empty,
                "storage-targetBucket-names" if !empty => {
                    return refuse(
                        class::BUCKETS,
                        "sets a bucket list (storage.targetBucket.names), which replay cannot \
                         keep: it targets every step at one bucket"
                            .into(),
                    );
                }
                "storage-targetBucket-provision" => self.replay.warn(
                    "replay does not keep storage.targetBucket.provision; it creates a missing \
                     bucket for a step that writes",
                ),
                "storage-targetBucket-count" => match given.parse::<u32>() {
                    Ok(1) => drop(kept.remove(&(path, None))),
                    Ok(2..) => {
                        let bucket = &self.replay.bucket;
                        let text = format!(
                            "step {name} uses {given} buckets, whose names begin with {bucket}-"
                        );
                        self.replay.warn(text);
                        kept.insert((path, None), value);
                    }
                    _ => {
                        let text = format!(
                            "sets storage.targetBucket.count to {given:?}, which is not a whole \
                             number of at least 1"
                        );
                        return refuse(class::BUCKETS, text);
                    }
                },
                _ if LEFT_OUT.iter().any(|start| path.starts_with(start)) => {}
                _ => {
                    let last = key
                        .as_deref()
                        .unwrap_or(path.rsplit('-').next().unwrap_or(""));
                    if spt_core::redaction::is_credential(last) {
                        let text = format!("replay does not keep the credential {last}");
                        self.replay.warn(text);
                    } else if empty {
                        kept.remove(&(path, key));
                    } else {
                        kept.insert((path, key), value);
                    }
                }
            }
        }
        for (path, value) in kept.iter_mut().map(|((path, _), value)| (path, value)) {
            if vars::has_secret(&value.to_string()) {
                let text = format!("needs an archived credential for {path}");
                return refuse(class::VARIABLE, text);
            }
            if let Some(raw) = value.as_str().map(str::to_owned)
                && let Some(new) = self.item_path(&name, path, &raw)?
            {
                *value = new.into();
            }
        }
        let mut given = |path: &str| {
            let value = kept.get(&(path.to_owned(), None));
            value.and_then(text).unwrap_or_default()
        };
        let mut duration = given(TIME);
        if duration.parse::<u64>().is_ok() {
            duration.push('s');
        }
        let limits = [&*duration, &given(COUNT), &given("load-step-limit-size")];
        let none = |limit: &&str| {
            let digits = limit.trim_end_matches(|c: char| c.is_ascii_alphabetic());
            matches!(digits.trim(), "" | "0")
        };
        if limits.iter().all(none) && matches!(operation, "create" | "read") {
            return refuse(class::NO_LIMIT, "has no time or count limit".into());
        }
        let list = ["item-input-file", "load-op-delete-input-file"].map(&mut given);
        if finds_objects && list.iter().all(String::is_empty) {
            return refuse(
                class::ITEMS,
                "takes its objects from item.input.path, which replay cannot carry over: the \
                 bucket of today need not have them"
                    .into(),
            );
        }
        if let Ok(given) = given(TLS).to_ascii_lowercase().parse::<bool>()
            && let Some(now) = self.tls()
            && now != given
        {
            self.replay.warn(format!(
                "step {name} archived SSL enabled={given} conflicts with local endpoint scheme \
                 SSL enabled={now}; replay preserved archived SSL setting"
            ));
        }
        let (_, id) = self.ids[self.loads - 1].clone();
        self.replay.steps.push(Step {
            archive_id: name.clone(),
            step_id: id.clone(),
            operation: match &*class {
                "PreconditionLoad" => "seed".into(),
                _ => operation.into(),
            },
            size: given("item-data-size"),
            concurrency: given("storage-driver-limit-concurrency")
                .parse()
                .unwrap_or(0),
            count: given(COUNT).parse().unwrap_or(0),
            duration: duration.clone(),
        });
        if !duration.is_empty() {
            kept.insert((TIME.into(), None), duration.into());
        }
        let bucket = format!("/{}", self.replay.bucket);
        for (path, value) in [
            ("item-output-path", &*bucket),
            ("load-op-type", operation),
            ("load-step-id", &id),
            ("storage-driver-type", &self.target.driver),
        ] {
            kept.insert((path.into(), None), value.into());
        }
        self.selections.push(selection);
        self.tasks.push(Task::Load {
            name,
            id,
            class,
            settings: kept,
        });
        Ok(())
    }

    /// Where the file of a setting is now, if it was one of the run.
    fn item_path(&mut self, step: &str, path: &str, raw: &str) -> Result<Option<String>, Problem> {
        let output = path == OUTPUT;
        let placed = self.place(raw, output).map_err(|label| {
            let text = format!("step {step} references unknown item-file path label {label}");
            problem(class::ITEM_PATH_LABEL, text)
        })?;
        if placed.is_some() || !(output || INPUTS.contains(&path)) {
            return Ok(placed);
        }
        let kind = if output { "output" } else { "input" };
        if raw.contains("${") {
            let text = format!("step {step} has unresolved item {kind} file path {raw:?}");
            return Err(problem(class::VARIABLE, text));
        }
        let absolute = raw.starts_with('/');
        if raw.split('/').any(|part| part == "..") || output && absolute {
            let text = format!(
                "step {step} has the item {kind} file {raw:?}, which is outside of the results of a replay"
            );
            return Err(problem(class::ITEMS, text));
        }
        if absolute {
            self.replay.warn(format!(
                "step {step} uses {raw}, a file of this host that is not in the archive"
            ));
        }
        Ok((!absolute).then(|| join(HOME, raw)))
    }

    /// Whether the endpoints need TLS, if they agree.
    fn tls(&self) -> Option<bool> {
        let schemes = self.target.endpoints.iter().map(|one| {
            let scheme = one.split_once("://").map_or("http", |(scheme, _)| scheme);
            scheme.eq_ignore_ascii_case("https")
        });
        let schemes: BTreeSet<_> = schemes.collect();
        let one = schemes.first().copied();
        one.filter(|_| schemes.len() == 1)
    }

    fn finish(&mut self, config: &Config) {
        if !self.interfaces.is_empty() {
            let list: Vec<_> = self.interfaces.iter().map(String::as_str).collect();
            self.replay.notes.warn(format!(
                "the source run used {}; replay ignores it, pass --interfaces to use NICs",
                list.join(", ")
            ));
        }
        match select(&self.target.selection, &self.selections) {
            Ok((selection, warning)) => {
                self.replay.selection = selection;
                if let Some(warning) = warning {
                    self.replay.notes.warn(warning);
                }
            }
            Err(text) => {
                let error = problem(class::ENDPOINT_SELECTION, text);
                self.replay.notes.fail(error);
            }
        }
        for task in &self.tasks {
            if let Task::Load { name, settings, .. } = task
                && let Err(e) = config.clone().merge(&nested(settings))
            {
                let error = problem(class::SETTING, format!("step {name}: {e}"));
                self.replay.notes.fail(error);
            }
        }
        if self.replay.problem().is_some() {
            return;
        }
        self.list_objects();
        self.move_early_files();
        self.replay.script = Some(report::script(&self.tasks, &self.replay.source));
    }

    /// Engines of those days wrote the objects of each step into items.csv. A
    /// step does so if somebody reads it.
    fn list_objects(&mut self) {
        for i in 0..self.tasks.len() {
            let (before, rest) = self.tasks.split_at_mut(i + 1);
            if let Some(Task::Load { id, settings, .. }) = before.last_mut() {
                let creates = settings.get(&("load-op-type".into(), None));
                let output = (OUTPUT.to_owned(), None);
                let list = format!("{HOME}/log/{id}/items.csv");
                if creates.is_some_and(|op| op == "create")
                    && !settings.contains_key(&output)
                    && rest.iter().any(|task| task.files().contains(&list))
                {
                    settings.insert(output, list.into());
                }
            }
        }
    }

    /// A step makes its own directory and refuses one that is there. So a file
    /// that is there earlier needs another place.
    fn move_early_files(&mut self) {
        let step_of = |path: &str| {
            let rest = path.strip_prefix(HOME)?.strip_prefix("/log/")?;
            let id = rest.split('/').next()?;
            self.ids.iter().find(|(_, new)| new == id)
        };
        let mut over = BTreeSet::new();
        let mut early = BTreeSet::new();
        let mut known = BTreeSet::new();
        let mut warnings = Vec::new();
        for task in &self.tasks {
            let files = task.files();
            for file in &files {
                let Some((label, id)) = step_of(file) else {
                    continue;
                };
                let own = matches!(task, Task::Load { id: own, .. } if own == id);
                if own || over.contains(id) {
                    continue;
                }
                early.insert(id.clone());
                if let Task::Load { name, .. } = task
                    && !known.contains(file)
                {
                    warnings.push(format!(
                        "step {name} reads a file of the later step {label}"
                    ));
                }
            }
            known.extend(files);
            if let Task::Load { id, .. } = task {
                over.insert(id.clone());
            }
        }
        for text in warnings {
            self.replay.notes.warn(text);
        }
        for id in early {
            let (old, new) = (format!("{HOME}/log/{id}"), format!("{HOME}/files/{id}"));
            let to = |text: &mut String| {
                if let Some(rest) = text.strip_prefix(&old)
                    && (rest.is_empty() || rest.starts_with('/'))
                {
                    *text = format!("{new}{rest}");
                }
            };
            for task in &mut self.tasks {
                match task {
                    Task::Load { settings, .. } => {
                        for value in settings.values_mut() {
                            if let Value::String(text) = value {
                                to(text);
                            }
                        }
                    }
                    Task::Command {
                        argv, cwd, output, ..
                    } => {
                        let output = output.as_mut().map(|(path, _)| path);
                        argv.iter_mut().chain(cwd).chain(output).for_each(to);
                    }
                    Task::Sleep(_) => {}
                }
            }
            self.replay
                .rewrites
                .iter_mut()
                .for_each(|one| to(&mut one.to));
        }
    }
}

fn unknown_label(label: &str) -> Problem {
    let text = format!("command step references unknown path label {label}");
    problem(class::COMMAND, text)
}

fn protocol(driver: &str) -> Result<(), Problem> {
    let text = match &*driver.to_ascii_lowercase() {
        "" | "s3" | "emcs3" | "s3-aws" | "s3-rdma" => return Ok(()),
        "fs" => "NFS/FS replay is not implemented for storage.driver.type fs".into(),
        name @ ("atmos" | "cas" | "swift") => {
            format!("{} replay is not implemented", name.to_uppercase())
        }
        name => format!("unsupported storage.driver.type {name:?}"),
    };
    Err(problem(class::PROTOCOL, text))
}

/// The way to the endpoints that the archive adds to what the user has chosen,
/// and what the user should know about it.
fn select(
    chosen: &Selection,
    archived: &[Selection],
) -> Result<(Selection, Option<String>), String> {
    fn several<T: Ord + Clone + ToString>(
        all: impl Iterator<Item = Option<T>>,
    ) -> (Vec<T>, String) {
        let all: BTreeSet<_> = all.flatten().collect();
        let all = Vec::from_iter(all);
        let texts: Vec<_> = all.iter().map(ToString::to_string).collect();
        (all, texts.join(", "))
    }
    let mut added = Selection::default();
    let (modes, names) = several(archived.iter().map(|one| one.mode.clone()));
    let warning = match (&chosen.mode, &modes[..]) {
        (_, []) => None,
        (Some(mode), [one]) if mode == one => None,
        (Some(mode), _) => Some(format!(
            "--endpoint-selection {mode} overrides the archived endpoint selection {names}"
        )),
        (None, [one]) => {
            added.mode = Some(one.clone());
            let text = format!("replay uses the archived endpoint selection {one}");
            Some(text)
        }
        (None, _) => {
            return Err(format!(
                "archived steps use different endpoint selection modes ({names}); choose one with --endpoint-selection"
            ));
        }
    };
    let mode = chosen.mode.clone().or_else(|| added.mode.clone());
    let Some(mode) = mode.filter(|mode| mode != "default") else {
        return Ok((added, warning));
    };
    // Only a step with the same mode tells what that needs.
    let same = || {
        archived
            .iter()
            .filter(|one| one.mode.as_ref() == Some(&mode))
    };
    let one = |all: (Vec<u64>, String), what: &str, flag: &str| match &all.0[..] {
        [] => Ok(None),
        [one] => Ok(Some(*one)),
        _ => Err(format!(
            "archived steps use different {what} ({} ms); set {flag}",
            all.1
        )),
    };
    if chosen.dns_timeout.is_none() && mode == "per-request-dns" {
        let all = several(same().map(|one| one.dns_timeout));
        added.dns_timeout = one(all, "DNS timeouts", "--dns-timeout")?;
    }
    if chosen.connect_timeout.is_none() {
        let all = several(same().map(|one| one.connect_timeout));
        added.connect_timeout = one(all, "connect timeouts", "--endpoint-connect-timeout")?;
    }
    Ok((added, warning))
}

/// The settings of a step as its scenario has them.
pub(crate) fn nested(settings: &BTreeMap<(String, Option<String>), Value>) -> Value {
    let mut all = Map::new();
    for ((path, key), value) in settings {
        let mut place = &mut all;
        let mut names: Vec<_> = path.split('-').chain(key.as_deref()).collect();
        let last = names.pop().unwrap_or_default();
        for name in names {
            let next = place.entry(name).or_insert_with(|| json!({}));
            place = next.as_object_mut().expect("a tree of settings");
        }
        place.insert(last.into(), value.clone());
    }
    Value::Object(all)
}

impl Task {
    /// The files and directories of the run that it names.
    pub(crate) fn files(&self) -> Vec<String> {
        let ours = |path: &&str| path.starts_with(HOME);
        match self {
            Self::Load { settings, .. } => {
                let texts = settings.values().filter_map(Value::as_str);
                texts.filter(ours).map(str::to_owned).collect()
            }
            Self::Command {
                argv, cwd, output, ..
            } => {
                let dir = cwd.as_deref().unwrap_or(HOME);
                let first = match &*argv[0] {
                    "sed" => argv.len() - 1,
                    _ => 1,
                };
                let names = argv.iter().skip(first).filter(|arg| !arg.starts_with('-'));
                let names = names.map(|arg| match arg.starts_with(HOME) {
                    true => arg.clone(),
                    false => join(dir, arg),
                });
                let output = output.iter().map(|(path, _)| path.clone());
                names.chain(cwd.clone()).chain(output).collect()
            }
            Self::Sleep(_) => Vec::new(),
        }
    }
}
