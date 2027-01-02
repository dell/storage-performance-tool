//! What scripts can do besides their steps. `spt.exec` is a small set of tools for
//! item files, without a shell or any program of the host. Only trusted scripts
//! have them, and only these can start programs.

use super::Budget;

mod files;
#[cfg(unix)]
mod processes;
mod tools;
use rquickjs::{Ctx, Exception, Function, Object};
use serde::Deserialize;
use serde_json::Value;
use spt_core::redaction::{MASK, is_credential};
use std::{
    cell::Cell,
    io::{self, Write},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{OnceLock, mpsc},
    time::{Duration, Instant},
};
use tools::{Outputs, Tool};

/// The variables whose values no script prints by accident.
const SECRETS: [&str; 7] = [
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "S3_SESSION_TOKEN",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "SPT_API_TOKEN",
];

// Protect against accidental printing of credentials available to a
// trusted script. A script that deliberately transforms a secret is still
// trusted code. Remote scripts never receive these values.
#[derive(Clone, Default)]
pub(super) struct Secrets(Vec<String>);

impl Secrets {
    pub(super) fn new(config: &Value, trusted: bool) -> Self {
        let mut values = Self::default();
        if trusted {
            values.collect(config, false);
            for key in SECRETS {
                if let Ok(value) = std::env::var(key)
                    && !value.is_empty()
                {
                    values.0.push(value);
                }
            }
            values.0.sort_unstable();
            values.0.dedup();
        }
        values
    }

    fn collect(&mut self, value: &Value, sensitive: bool) {
        match value {
            Value::Object(fields) => {
                for (key, child) in fields {
                    self.collect(child, sensitive || is_credential(key));
                }
            }
            Value::Array(list) => {
                for child in list {
                    self.collect(child, sensitive);
                }
            }
            Value::String(text) if sensitive && !text.is_empty() => self.0.push(text.clone()),
            Value::Bool(_) | Value::Number(_) if sensitive => self.0.push(value.to_string()),
            _ => {}
        }
    }

    // Match on the original text. Replacing one credential first can expose
    // the tail of another when one contains the other or they overlap.
    pub(super) fn scrub(&self, text: String, limit: usize) -> String {
        let mut out = String::new();
        let mut hidden_until = 0;
        for (i, c) in text.char_indices() {
            // Check complete matches starting in the visible input, but
            // never scan a huge exception past its diagnostic budget.
            if i >= limit || out.len() >= limit {
                break;
            }
            let already_hidden = i < hidden_until;
            for secret in &self.0 {
                if text[i..].starts_with(secret) {
                    hidden_until = hidden_until.max(i + secret.len());
                }
            }
            if i >= hidden_until {
                out.push(c);
            } else if !already_hidden {
                out.push_str(MASK);
            }
        }
        out.truncate(out.floor_char_boundary(limit.min(out.len())));
        out
    }
}

pub(super) fn install<'js>(
    ctx: &Ctx<'js>,
    host: &Object<'js>,
    budget: Rc<Budget>,
    home: &Path,
    config: &Value,
) -> rquickjs::Result<()> {
    let trusted = budget.trusted;
    let environment = Object::new(ctx.clone())?;
    if trusted {
        for (name, value) in std::env::vars_os() {
            if let (Some(name), Some(value)) = (name.to_str(), value.to_str()) {
                environment.set(name, value)?;
            }
        }
    }
    host.set("env", environment)?;
    // Relative names of steps, files and programs begin at the last one.
    let here = || std::env::current_dir().unwrap_or_default();
    let (home_name, directory) = match trusted {
        true => (
            home.to_string_lossy().into(),
            here().to_string_lossy().into(),
        ),
        false => (".".to_owned(), ".".to_owned()),
    };
    host.set("home", home_name)?;
    host.set("directory", directory)?;

    // Do not inject the engine's configuration object into JavaScript. Node
    // scenarios may only query non-sensitive scalar workload settings.
    let defaults = config.clone();
    host.set(
        "lookup",
        Function::new(ctx.clone(), move |name: String| {
            if !trusted
                && !matches!(
                    name.as_str(),
                    "storage-driver-type"
                        | "storage-driver-limit-concurrency"
                        | "load-op-type"
                        | "load-op-limit-count"
                        | "load-step-id"
                        | "item-data-size"
                        | "item-type"
                )
            {
                return None;
            }
            let value = name.split('-').try_fold(&defaults, |v, key| v.get(key))?;
            match value {
                Value::String(s) => Some(s.clone()),
                Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
                _ => None,
            }
        })?,
    )?;
    let start = Instant::now();
    host.set(
        "nanoTime",
        Function::new(ctx.clone(), move || start.elapsed().as_nanos() as f64)?,
    )?;
    let control = budget.clone();
    host.set(
        "sleep",
        Function::new(ctx.clone(), move |ctx: Ctx<'_>, ms: f64| {
            control
                .sleep(ms)
                .map_err(|e| Exception::throw_type(&ctx, e))
        })?,
    )?;
    let most = if trusted { usize::MAX } else { 64 * 1024 };
    let output = Rc::new(Cell::new(most));
    let remaining = output.clone();
    let secrets = Rc::new(Secrets::new(config, trusted));
    let credentials = secrets.clone();
    host.set(
        "print",
        Function::new(ctx.clone(), move |ctx: Ctx<'_>, message: String| {
            charge(&remaining, message.len() + 1).map_err(|e| Exception::throw_type(&ctx, e))?;
            let message = credentials.scrub(message, usize::MAX);
            diagnostic(format!("[scenario] {}\n", message.escape_debug()))
                .map_err(|reason| Exception::throw_type(&ctx, reason))
        })?,
    )?;
    let mkdirs = move |ctx: Ctx<'_>, path: String| {
        let new = match trusted {
            true => mkdirs(Path::new(&path)),
            false => Err(UNTRUSTED.into()),
        };
        new.map_err(|e| Exception::throw_type(&ctx, &e))
    };
    host.set("mkdirs", Function::new(ctx.clone(), mkdirs)?)?;
    #[cfg(unix)]
    programs(ctx, host, &budget, &secrets)?;
    let home = home.to_owned();
    host.set(
        "exec",
        Function::new(ctx.clone(), move |ctx: Ctx<'_>, json: String| {
            if !trusted {
                return Err(Exception::throw_type(&ctx, UNTRUSTED));
            }
            command(&budget, &home, &json, &output, &secrets)
                .map_err(|e| Exception::throw_type(&ctx, &e))
        })?,
    )?;
    Ok(())
}

const UNTRUSTED: &str = "process and file helpers require a trusted local scenario";

/// Whether the directory is new.
fn mkdirs(path: &Path) -> Result<bool, String> {
    let new = !path.is_dir();
    std::fs::create_dir_all(path)
        .map(|()| new)
        .map_err(|e| format!("cannot make the directory {}: {e}", path.display()))
}

/// The programs that a script has started.
#[derive(Default)]
pub(super) struct Programs {
    #[cfg(unix)]
    all: std::cell::RefCell<processes::Processes>,
}

impl Programs {
    pub(super) fn end_all(&self) {
        #[cfg(unix)]
        self.all.borrow_mut().end_all();
    }
}

#[cfg(unix)]
fn programs<'js>(
    ctx: &Ctx<'js>,
    host: &Object<'js>,
    budget: &Rc<Budget>,
    secrets: &Rc<Secrets>,
) -> rquickjs::Result<()> {
    let throw = |ctx: &Ctx<'_>, e: String| Exception::throw_type(ctx, &e);
    let (own, hidden) = (budget.clone(), secrets.clone());
    let spawn = move |ctx: Ctx<'_>, json: String| {
        let start = || {
            own.check()?;
            if !own.trusted {
                return Err(UNTRUSTED.into());
            }
            let given = serde_json::from_str(&json).map_err(|_| "invalid program or options")?;
            let start = Instant::now();
            let started = (own.programs.all.borrow_mut()).start(&own, &given, &hidden);
            own.excuse(start);
            started
        };
        start().map_err(|e| throw(&ctx, e))
    };
    host.set("spawn", Function::new(ctx.clone(), spawn)?)?;
    let own = budget.clone();
    let line = move |ctx: Ctx<'_>, process: usize, place: usize| {
        let start = Instant::now();
        let line = (own.programs.all.borrow_mut()).line(&own, process, place);
        own.excuse(start);
        line.map_err(|e| throw(&ctx, e))
    };
    host.set("line", Function::new(ctx.clone(), line)?)?;
    let own = budget.clone();
    let exited = move |ctx: Ctx<'_>, process: usize, millis: f64| {
        let start = Instant::now();
        let most = super::limit(millis);
        let code = (own.programs.all.borrow_mut()).wait(&own, process, most);
        own.excuse(start);
        code.map_err(|e| throw(&ctx, e))
    };
    host.set("exited", Function::new(ctx.clone(), exited)?)?;
    let own = budget.clone();
    let end = move |ctx: Ctx<'_>, process: usize, force: bool| {
        let start = Instant::now();
        let ended = (own.programs.all.borrow_mut()).end(process, force);
        own.excuse(start);
        ended.map_err(|e| throw(&ctx, e))
    };
    host.set("end", Function::new(ctx.clone(), end)?)
}

fn charge(remaining: &Cell<usize>, n: usize) -> Result<(), &'static str> {
    remaining.set(
        remaining
            .get()
            .checked_sub(n)
            .ok_or("scenario output limit exceeded")?,
    );
    Ok(())
}

/// What a script gives its helpers.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Command {
    #[serde(default)]
    pub argv: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub stdout: Option<Redirect>,
    pub stderr: Option<Redirect>,
    #[serde(default)]
    pub merge: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Redirect {
    Inherit,
    To(PathBuf),
    AppendTo(PathBuf),
}

impl Redirect {
    /// The file, and whether it keeps what it has.
    fn file(&self) -> Option<(&Path, bool)> {
        match self {
            Self::Inherit => None,
            Self::To(path) => Some((path, false)),
            Self::AppendTo(path) => Some((path, true)),
        }
    }
}

// One writer per process, even if successive node requests encounter a full
// stderr pipe. A slow consumer may miss diagnostics, never file redirects.
fn diagnostic(text: String) -> Result<(), &'static str> {
    type Message = (String, mpsc::Sender<bool>);
    static WRITER: OnceLock<mpsc::SyncSender<Message>> = OnceLock::new();
    let writer = WRITER.get_or_init(|| {
        let (tx, rx) = mpsc::sync_channel::<Message>(1);
        let _ = std::thread::Builder::new()
            .name("spt-script-log".into())
            .spawn(move || {
                for (line, ack) in rx {
                    if let Some(copy) = crate::COPY.get() {
                        copy(&line);
                    }
                    let _ = ack.send(io::stderr().lock().write_all(line.as_bytes()).is_ok());
                }
            });
        tx
    });
    const PATIENCE: Duration = Duration::from_millis(100);
    let (ack, status) = mpsc::channel();
    let until = Instant::now() + PATIENCE;
    let mut message = (text, ack);
    loop {
        match writer.try_send(message) {
            Ok(()) => break,
            // Programs write beside the script.
            Err(mpsc::TrySendError::Full(again)) if Instant::now() < until => {
                std::thread::sleep(Duration::from_millis(1));
                message = again;
            }
            Err(mpsc::TrySendError::Full(_)) => return Ok(()),
            Err(mpsc::TrySendError::Disconnected(_)) => return Err("scenario output failed"),
        }
    }
    match status.recv_timeout(PATIENCE) {
        Ok(true) | Err(mpsc::RecvTimeoutError::Timeout) => Ok(()),
        _ => Err("scenario output failed"),
    }
}

fn redirect(home: &Path, target: Redirect, text: &str) -> Result<(), String> {
    let Some((path, append)) = target.file() else {
        return diagnostic(text.to_owned()).map_err(Into::into);
    };
    let mut file = files::create(home, path)?.begin(append)?;
    let written = file.write_all(text.as_bytes());
    written.map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// Whether the command helper knows a command and its arguments. It may still
/// fail on the files that they name. True if it does nothing but write its output.
pub fn check_command(argv: &[String]) -> Result<bool, String> {
    let args: Vec<&str> = argv.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["sleep", seconds] => seconds_of(seconds).map(|_| false),
        ["echo", ..] => Ok(true),
        _ => Ok(Tool::parse(&args)?.writes()),
    }
}

fn seconds_of(text: &str) -> Result<f64, String> {
    let seconds = text.strip_suffix('s').unwrap_or(text).parse::<f64>();
    let seconds = seconds.map_err(|_| "invalid sleep duration")?;
    super::pause(seconds * 1000.)?;
    Ok(seconds)
}

fn command(
    budget: &Budget,
    home: &Path,
    json: &str,
    output: &Cell<usize>,
    secrets: &Secrets,
) -> Result<String, String> {
    budget.check()?;
    if json.len() > 16 * 1024 {
        return Err("scenario command too long".into());
    }
    let mut cmd: Command =
        serde_json::from_str(json).map_err(|_| "invalid scenario command or options")?;
    // Accept only the simple shell spelling used by generated scenarios.
    // Never pass interpolated paths to a shell.
    let mut args: Vec<&str> = cmd.argv.iter().map(String::as_str).collect();
    if let ["sh" | "/bin/sh", "-c", line] = args.as_slice() {
        if line.contains([
            ';', '|', '&', '$', '`', '<', '>', '\n', '\r', '*', '?', '\\', '"', '\'',
        ]) {
            return Err("unsupported shell syntax in scenario command".into());
        }
        args = line.split_whitespace().collect();
    }
    if let Some(cwd) = &cmd.cwd {
        files::directory(home, cwd)?;
    }
    let work = match args.as_slice() {
        ["sleep", seconds] => Work::Sleep(seconds_of(seconds)?),
        ["echo", words @ ..] => Work::Echo(words.join(" ") + "\n"),
        _ => Work::Tool(Tool::parse(&args)?),
    };
    let writes = match &work {
        Work::Sleep(_) => false,
        Work::Echo(_) => true,
        Work::Tool(tool) => tool.writes(),
    };
    // No command has anything for these. As in a shell, they are empty before
    // it starts, so they can be the file that it writes.
    let silent = [
        cmd.stderr.filter(|_| !cmd.merge),
        if writes { None } else { cmd.stdout.take() },
    ];
    let mut outputs = Outputs::new(home);
    for (path, append) in silent.iter().flatten().filter_map(Redirect::file) {
        outputs.add(path, append)?;
    }
    match work {
        Work::Sleep(seconds) => {
            outputs.begin(&[])?;
            budget.sleep(seconds * 1000.)?;
        }
        Work::Echo(text) => {
            charge(output, text.len())?;
            outputs.begin(&[])?;
            let Some(target) = cmd.stdout else {
                return Ok(text);
            };
            redirect(home, target, &secrets.scrub(text, usize::MAX))?;
        }
        Work::Tool(tool) => {
            let cwd = cmd.cwd.as_deref().unwrap_or(Path::new(""));
            let start = Instant::now();
            let output = cmd.stdout.as_ref().and_then(Redirect::file);
            tool.run(cwd, output, outputs, &budget.cancel)?;
            budget.excuse(start);
        }
    }
    Ok(String::new())
}

enum Work<'a> {
    Sleep(f64),
    Echo(String),
    Tool(Tool<'a>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn masks_the_union_of_overlapping_values_before_truncation() {
        let mut secrets = Secrets::default();
        secrets.collect(
            &json!({
                "uid":"abc",
                "nested":[{"X-API-Key":"abcXYZ","password":"XYZmore","cookie":null}],
                "token":"",
                "visible":"keep"
            }),
            false,
        );
        assert_eq!(
            secrets.scrub("keep abcXYZmore!".into(), usize::MAX),
            "keep ***!"
        );
        assert_eq!(secrets.scrub("keep abcXYZmore!".into(), 9), "keep ***");
        assert_eq!(secrets.scrub("keep abcXYZmore!".into(), 7), "keep **");
        assert_eq!(secrets.scrub("éé".into(), 3), "é");
    }
}
