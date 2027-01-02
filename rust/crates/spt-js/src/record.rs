//! Find out what a script does without doing any of it.
use super::*;
use helpers::Redirect;
use std::{cell::RefCell, collections::BTreeMap};

/// More than this has no scenario that somebody wrote or generated.
const MAX_RECORD: usize = 16 * MAX_SOURCE;

#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    Load(Load),
    Command(Command),
    /// A pause in milliseconds.
    Sleep(f64),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Command {
    pub argv: Vec<String>,
    pub cwd: Option<String>,
    pub output: Option<Output>,
}

/// Where a command writes.
#[derive(Clone, Debug, PartialEq)]
pub struct Output {
    pub path: String,
    pub append: bool,
}

/// Run a script with these `variables` and `home`, and return its steps and
/// commands. None of them has run, so each has succeeded without any output. A
/// script that needs more of its engine fails.
pub fn record(
    source: &str,
    variables: &BTreeMap<String, String>,
    home: &str,
) -> Result<Vec<Event>, String> {
    let (context, budget) = runtime(source, Arc::default(), SCRIPT_TIME, false)?;
    let log = Rc::new(Log::default());
    let result = context.with(|ctx| {
        install(&ctx, &log, variables, home)
            .and_then(|host| evaluate(&ctx, host, source))
            .map_err(|e| diagnostic(&ctx, e))
    });
    finish(&context, &budget, result)?;
    Ok(log.events.take())
}

#[derive(Default)]
struct Log {
    events: RefCell<Vec<Event>>,
    size: Cell<usize>,
}

impl Log {
    fn add(&self, event: Event, size: usize) -> Result<(), &'static str> {
        let mut events = self.events.borrow_mut();
        self.size.set(self.size.get() + size);
        if events.len() == MAX_STEPS || self.size.get() > MAX_RECORD {
            return Err("scenario step limit exceeded");
        }
        events.push(event);
        Ok(())
    }

    fn load(&self, class: String, json: &str) -> Result<(), &'static str> {
        let (config, appended) =
            serde_json::from_str(json).map_err(|_| "invalid scenario configuration")?;
        let load = Load {
            class,
            config,
            appended,
        };
        self.add(Event::Load(load), json.len())
    }

    fn command(&self, json: &str) -> Result<(), &'static str> {
        let given: helpers::Command =
            serde_json::from_str(json).map_err(|_| "invalid scenario command or options")?;
        let text = |path: std::path::PathBuf| path.to_string_lossy().into_owned();
        let output = given.stdout.and_then(|target| match target {
            Redirect::Inherit => None,
            Redirect::To(path) => Some((path, false)),
            Redirect::AppendTo(path) => Some((path, true)),
        });
        let command = Command {
            argv: given.argv,
            cwd: given.cwd.map(text),
            output: output.map(|(path, append)| Output {
                path: text(path),
                append,
            }),
        };
        self.add(Event::Command(command), json.len())
    }
}

fn install<'js>(
    ctx: &Ctx<'js>,
    log: &Rc<Log>,
    variables: &BTreeMap<String, String>,
    home: &str,
) -> rquickjs::Result<Object<'js>> {
    let host = Object::new(ctx.clone())?;
    host.set("recording", true)?;
    host.set("home", home)?;
    host.set("directory", home)?;
    // A replay makes the directories that it needs.
    host.set("mkdirs", Function::new(ctx.clone(), |_: String| true)?)?;
    let environment = Object::new(ctx.clone())?;
    for (name, value) in variables {
        environment.set(name.as_str(), value.as_str())?;
    }
    host.set("env", environment)?;
    let start = Instant::now();
    let elapsed = move || start.elapsed().as_nanos() as f64;
    host.set("nanoTime", Function::new(ctx.clone(), elapsed)?)?;
    host.set("print", Function::new(ctx.clone(), |_: String| ())?)?;
    let lookup = |ctx: Ctx<'_>, name: String| -> rquickjs::Result<()> {
        let text = format!("the scenario needs the setting {name} of its engine");
        Err(Exception::throw_type(&ctx, &text))
    };
    host.set("lookup", Function::new(ctx.clone(), lookup)?)?;
    let steps = log.clone();
    let step = move |ctx: Ctx<'_>, class: String, json: String| {
        let added = steps.load(class, &json);
        added.map_err(|e| Exception::throw_type(&ctx, e))
    };
    host.set("step", Function::new(ctx.clone(), step)?)?;
    let pauses = log.clone();
    let sleep = move |ctx: Ctx<'_>, millis: f64| {
        let added = pause(millis).and_then(|_| pauses.add(Event::Sleep(millis), 0));
        added.map_err(|e| Exception::throw_type(&ctx, e))
    };
    host.set("sleep", Function::new(ctx.clone(), sleep)?)?;
    let commands = log.clone();
    let exec = move |ctx: Ctx<'_>, json: String| {
        let added = commands.command(&json);
        added
            .map(|()| String::new())
            .map_err(|e| Exception::throw_type(&ctx, e))
    };
    host.set("exec", Function::new(ctx.clone(), exec)?)?;
    Ok(host)
}
