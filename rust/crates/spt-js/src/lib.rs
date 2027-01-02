//! SPT scenarios. Each execution owns one QuickJS runtime. A script runs on one
//! thread, and only its steps can run at the same time. Only the engine behind
//! [Steps] can perform storage work. It must validate the merged
//! configuration (including file paths, credentials and endpoints) at its trust
//! boundary and observe the same cancellation flag during long-running steps.

mod helpers;
mod record;

pub use helpers::check_command;
pub use record::{Command, Event, Output, record};

use rquickjs::{
    CaughtError, Context, Ctx, Exception, Function, Object, Runtime, context::EvalOptions, qjs,
};
use serde_json::Value;
use std::{
    cell::Cell,
    path::Path,
    rc::Rc,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

/// Takes a copy of what scripts print, if somebody has set it.
pub static COPY: OnceLock<fn(&str)> = OnceLock::new();

const MAX_SOURCE: usize = 1024 * 1024;
const SCRIPT_TIME: Duration = Duration::from_secs(5);
const MAX_STEPS: usize = 10_000;
const MAX_DIAGNOSTIC: usize = 2048;

/// What runs the steps of a script. It is called on the thread that executes
/// the script. A failure ends the scenario, even if JavaScript catches it.
pub trait Steps {
    /// Run a step to its end.
    fn run(&mut self, load: Load) -> Result<(), String>;
    /// Start a step beside the others, and return its number.
    fn start(&mut self, load: Load) -> Result<usize, String>;
    /// Wait for the end of a started step, but not longer than `most`. False if
    /// it had to be stopped then.
    fn wait(&mut self, step: usize, most: Option<Duration>) -> Result<bool, String>;
    /// The script is over, and `good` if nothing has failed. Steps that still
    /// run have to end, while its programs may take a while to do so.
    fn over(&mut self, _good: bool) {}
}

/// It can only run one step after the other.
impl<F: FnMut(Load) -> Result<(), String>> Steps for F {
    fn run(&mut self, load: Load) -> Result<(), String> {
        self(load)
    }

    fn start(&mut self, _: Load) -> Result<usize, String> {
        Err("steps cannot run at the same time here".into())
    }

    fn wait(&mut self, _: usize, _: Option<Duration>) -> Result<bool, String> {
        Ok(true)
    }
}

/// A step as a script has put it together.
#[derive(Clone, Debug, PartialEq)]
pub struct Load {
    pub class: String,
    /// The settings of each config(), in order. A later one wins, in whatever
    /// form it names a setting.
    pub config: Vec<Value>,
    /// What it appended, in order. Each stands on its own over `config`.
    pub appended: Vec<Value>,
}

pub trait ScenarioRuntime {
    fn validate(&self, source: &str) -> Result<(), String>;

    fn execute(
        &self,
        source: &str,
        config: &Value,
        home: &Path,
        trusted: bool,
        cancel: Arc<AtomicBool>,
        steps: &mut dyn Steps,
    ) -> Result<(), String>;
}

pub struct QuickJs;

/// Call before reading a named scenario. Inline source has no filename.
pub fn validate_path(path: &Path) -> Result<(), String> {
    if let Some(ext) = path.extension().and_then(|s| s.to_str())
        && matches!(ext.to_ascii_lowercase().as_str(), "groovy" | "py")
    {
        return Err(format!(
            "Unsupported .{ext} scenario. SPT v6 requires JavaScript (.js) and does not load JSR-223 engines."
        ));
    }
    Ok(())
}

/// Compile as a global script without evaluating expressions or invoking helpers.
pub fn validate(source: &str) -> Result<(), String> {
    QuickJs.validate(source)
}

/// Runs a script and its `steps`. The engine applies class defaults before the
/// configuration of a step. It ends the steps that are left at the end.
///
/// Set `trusted` only for explicitly trusted local scripts with a dedicated
/// scenario home. It enables the environment, the helpers for files
/// and programs of the host, and has no limits for long scenarios.
/// Node requests must always pass false, even on loopback.
pub fn execute(
    source: &str,
    config: &Value,
    home: &Path,
    trusted: bool,
    cancel: Arc<AtomicBool>,
    mut steps: impl Steps,
) -> Result<(), String> {
    QuickJs.execute(source, config, home, trusted, cancel, &mut steps)
}

/// The error of a script that its caller has cancelled between two steps.
pub const CANCELLED: &str = "scenario cancelled";

struct Budget {
    cancel: Arc<AtomicBool>,
    trusted: bool,
    /// Until then the script has to end or to call the host.
    deadline: Cell<Instant>,
    stopped: Cell<bool>,
    asynchronous: Cell<bool>,
    steps: Cell<usize>,
    sleep_left: Cell<Duration>,
    programs: helpers::Programs,
}

impl Budget {
    fn check(&self) -> Result<(), &'static str> {
        if self.cancel.load(Ordering::Acquire) {
            Err(CANCELLED)
        } else if Instant::now() >= self.deadline.get() {
            Err("JavaScript execution time limit exceeded")
        } else if self.asynchronous.get() {
            Err(ASYNCHRONOUS)
        } else if self.stopped.get() {
            Err("scenario stopped")
        } else {
            Ok(())
        }
    }

    /// The time of a helper is not that of the script. A local one only has to
    /// show that it goes on.
    fn excuse(&self, since: Instant) {
        self.deadline.set(match self.trusted {
            true => Instant::now() + SCRIPT_TIME,
            false => self.deadline.get() + since.elapsed(),
        });
    }

    /// A trusted script waits for something else than itself.
    #[cfg(unix)]
    fn idle(&self) -> Result<(), &'static str> {
        self.check()?;
        self.excuse(Instant::now());
        Ok(())
    }

    fn sleep(&self, millis: f64) -> Result<(), &'static str> {
        self.check()?;
        let duration = pause(millis)?;
        self.sleep_left.set(
            self.sleep_left
                .get()
                .checked_sub(duration)
                .ok_or("scenario sleep limit exceeded")?,
        );
        let start = Instant::now();
        self.deadline.set(self.deadline.get() + duration);
        let until = start + duration;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            self.check()?;
            thread::sleep(left.min(Duration::from_millis(10)));
        }
        if self.trusted {
            self.excuse(start);
        }
        self.check()
    }
}

fn pause(millis: f64) -> Result<Duration, &'static str> {
    Duration::try_from_secs_f64(millis / 1000.).map_err(|_| "invalid sleep duration")
}

/// A node request may sleep only so long. Nobody limits a local script.
const REMOTE_SLEEP: Duration = Duration::from_secs(120);

const ASYNCHRONOUS: &str = "asynchronous scenarios are unsupported. \
                            Use start() and await() of a step";

fn runtime(
    source: &str,
    cancel: Arc<AtomicBool>,
    script_time: Duration,
    trusted: bool,
) -> Result<(Context, Rc<Budget>), String> {
    if source.len() > MAX_SOURCE {
        return Err("JavaScript scenario exceeds 1 MiB".into());
    }
    let budget = Rc::new(Budget {
        cancel,
        trusted,
        deadline: Cell::new(Instant::now() + script_time),
        stopped: Cell::new(false),
        asynchronous: Cell::new(false),
        steps: Cell::new(0),
        sleep_left: Cell::new(if trusted { Duration::MAX } else { REMOTE_SLEEP }),
        programs: Default::default(),
    });
    budget.check()?;
    let rt = Runtime::new().map_err(|e| e.to_string())?;
    rt.set_memory_limit(32 * 1024 * 1024);
    rt.set_max_stack_size(512 * 1024);
    let interrupt = budget.clone();
    rt.set_interrupt_handler(Some(Box::new(move || interrupt.check().is_err())));
    // Even an ignored promise can swallow a failed step or defer it until
    // after the synchronous script has returned.
    let promises = budget.clone();
    rt.set_promise_hook(Some(Box::new(move |_, _, _, _| {
        promises.asynchronous.set(true)
    })));
    let context = Context::full(&rt).map_err(|e| e.to_string())?;
    Ok((context, budget))
}

impl ScenarioRuntime for QuickJs {
    fn validate(&self, source: &str) -> Result<(), String> {
        let (context, _) = runtime(source, Arc::default(), SCRIPT_TIME, false)?;
        context.with(|ctx| {
            let mut input = source.as_bytes().to_vec();
            input.push(0);
            // SAFETY: rquickjs has no compile-only global EvalOptions flag.
            // The context is locked for this call, both strings are terminated,
            // and we release the bytecode exactly once without evaluating it.
            unsafe {
                let raw = ctx.as_raw().as_ptr();
                let compiled = qjs::JS_Eval(
                    raw,
                    input.as_ptr().cast(),
                    source.len() as _,
                    c"scenario.js".as_ptr(),
                    (qjs::JS_EVAL_TYPE_GLOBAL | qjs::JS_EVAL_FLAG_COMPILE_ONLY) as _,
                );
                if qjs::JS_IsException(compiled) {
                    let mut error = diagnostic(&ctx, rquickjs::Error::Exception);
                    error.truncate(error.floor_char_boundary(MAX_DIAGNOSTIC));
                    return Err(error);
                }
                qjs::JS_FreeValue(raw, compiled);
            }
            Ok(())
        })
    }

    fn execute(
        &self,
        source: &str,
        config: &Value,
        home: &Path,
        trusted: bool,
        cancel: Arc<AtomicBool>,
        steps: &mut dyn Steps,
    ) -> Result<(), String> {
        // Its files can be named from any directory.
        let home = match trusted {
            true => &std::path::absolute(home).map_err(|_| "cannot find the scenario home")?,
            false => home,
        };
        // QuickJS owns its host functions for the runtime lifetime. Rendezvous
        // with the caller so the engine can borrow local state without unsafe
        // lifetime extension, Send bounds or queuing steps ahead of execution.
        thread::scope(|scope| {
            let (engine, requests) = mpsc::sync_channel::<Request>(0);
            let worker = thread::Builder::new()
                .name("spt-js".into())
                .spawn_scoped(scope, move || {
                    let (context, budget) = runtime(source, cancel, SCRIPT_TIME, trusted)?;
                    run(&context, budget, source, config, home, engine)
                })
                .map_err(|e| format!("cannot start scenario runtime: {e}"))?;
            let mut result = Ok(());
            for Request { ask, reply } in requests {
                let good = result.is_ok();
                let done = match ask {
                    Ask::Over(script) => {
                        steps.over(good && script);
                        let _ = reply.send(None);
                        continue;
                    }
                    _ if !good => {
                        let _ = reply.send(None);
                        continue;
                    }
                    Ask::Run(load) => steps.run(load).map(|()| 0),
                    Ask::Start(load) => steps.start(load),
                    Ask::Wait(step, most) => steps.wait(step, most).map(usize::from),
                };
                let mut answer = None;
                result = done.map(|number| answer = Some(number));
                let _ = reply.send(answer);
            }
            let script = worker.join().map_err(|_| "JavaScript runtime failed")?;
            // Mask before truncating so a credential spanning the cut cannot
            // leak a prefix. Host errors never flow back to JavaScript.
            result.and(script).map_err(|error| match &*error {
                // Its caller looks for this one, whatever the credentials are.
                CANCELLED => error,
                _ => helpers::Secrets::new(config, trusted).scrub(error, MAX_DIAGNOSTIC),
            })
        })
    }
}

enum Ask {
    Run(Load),
    Start(Load),
    Wait(usize, Option<Duration>),
    /// Whether the script was good. The answer comes once its steps know that
    /// they have to end.
    Over(bool),
}

struct Request {
    ask: Ask,
    /// A number, unless something has failed.
    reply: mpsc::SyncSender<Option<usize>>,
}

/// What a script can do with its steps.
struct Engine {
    budget: Rc<Budget>,
    asks: mpsc::SyncSender<Request>,
}

impl Engine {
    fn load(&self, class: String, json: String) -> Result<Load, &'static str> {
        self.budget.check()?;
        if json.len() > MAX_SOURCE {
            return Err("scenario configuration exceeds 1 MiB");
        }
        let (config, appended): (Vec<Value>, Vec<Value>) =
            serde_json::from_str(&json).map_err(|_| "invalid scenario configuration")?;
        if !config.iter().chain(&appended).all(Value::is_object) {
            return Err("expected a configuration object");
        }
        let steps = &self.budget.steps;
        if steps.get() >= MAX_STEPS && !self.budget.trusted {
            self.budget.stopped.set(true);
            return Err("scenario step limit exceeded");
        }
        steps.set(steps.get() + 1);
        Ok(Load {
            class,
            config,
            appended,
        })
    }

    fn ask(&self, ask: Ask) -> Result<usize, &'static str> {
        self.budget.check()?;
        let (reply, answer) = mpsc::sync_channel(0);
        let start = Instant::now();
        let sent = self.asks.send(Request { ask, reply });
        let Some(number) = sent.ok().and_then(|()| answer.recv().ok().flatten()) else {
            self.budget.stopped.set(true);
            return Err("load step failed");
        };
        self.budget.excuse(start);
        self.budget.check()?;
        Ok(number)
    }
}

/// A time of a script in milliseconds. A negative one is no limit.
fn limit(millis: f64) -> Option<Duration> {
    // It can be more than a duration holds.
    (millis >= 0.).then(|| pause(millis).unwrap_or(Duration::MAX))
}

fn run(
    context: &Context,
    budget: Rc<Budget>,
    source: &str,
    config: &Value,
    home: &Path,
    asks: mpsc::SyncSender<Request>,
) -> Result<(), String> {
    let engine = Rc::new(Engine {
        budget: budget.clone(),
        asks: asks.clone(),
    });
    let result = context.with(|ctx| {
        let eval = || -> rquickjs::Result<()> {
            let host = Object::new(ctx.clone())?;
            for (name, ask) in [("step", Ask::Run as fn(Load) -> Ask), ("start", Ask::Start)] {
                let engine = engine.clone();
                let step = move |ctx: Ctx<'_>, class: String, json: String| {
                    let load = engine.load(class, json);
                    let done = load.and_then(|load| engine.ask(ask(load)));
                    done.map_err(|e| Exception::throw_type(&ctx, e))
                };
                host.set(name, Function::new(ctx.clone(), step)?)?;
            }
            let engine = engine.clone();
            let wait = move |ctx: Ctx<'_>, step: usize, millis: f64| {
                let ended = engine.ask(Ask::Wait(step, limit(millis)));
                ended
                    .map(|ended| ended != 0)
                    .map_err(|e| Exception::throw_type(&ctx, e))
            };
            host.set("wait", Function::new(ctx.clone(), wait)?)?;
            helpers::install(&ctx, &host, budget.clone(), home, config)?;
            evaluate(&ctx, host, source)
        };
        eval().map_err(|e| {
            // Error.message and .stack may themselves be user-defined getters.
            budget.stopped.set(true);
            diagnostic(&ctx, e)
        })
    });
    // The time that its programs take to end is not that of the script, and
    // whatever happens in it changes no result.
    let result = finish(context, &budget, result);
    let (reply, over) = mpsc::sync_channel(0);
    let ask = Ask::Over(result.is_ok());
    if asks.send(Request { ask, reply }).is_ok() {
        let _ = over.recv();
    }
    budget.programs.end_all();
    result
}

/// Run a script with the scenario API on top of these host functions.
fn evaluate<'js>(ctx: &Ctx<'js>, host: Object<'js>, source: &str) -> rquickjs::Result<()> {
    let init: Function = ctx.eval(include_str!("scenario.js.in"))?;
    init.call::<_, ()>((host,))?;
    let mut options = EvalOptions::default();
    options.strict = false; // shipped Nashorn scripts assign undeclared globals
    options.filename = Some("scenario.js".into());
    ctx.eval_with_options(source, options)
}

fn finish(context: &Context, budget: &Budget, result: Result<(), String>) -> Result<(), String> {
    if budget.cancel.load(Ordering::Acquire) {
        return Err(CANCELLED.into());
    }
    if Instant::now() >= budget.deadline.get() {
        return Err("JavaScript execution time limit exceeded".into());
    }
    if budget.asynchronous.get() || context.runtime().is_job_pending() {
        return Err(ASYNCHRONOUS.into());
    }
    result?;
    budget.check().map_err(String::from)
}

fn diagnostic(ctx: &Ctx<'_>, error: rquickjs::Error) -> String {
    // Debug formatting an arbitrary thrown object includes its native address.
    let detail = match CaughtError::from_error(ctx, error) {
        CaughtError::Value(value) => value
            .as_string()
            .and_then(|s| s.to_string_lossy().ok())
            .unwrap_or_else(|| "uncaught JavaScript value".into()),
        error => error.to_string(),
    };
    format!("JavaScript scenario failed: {detail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupts_without_cancellation() {
        let source = "while (true) {}";
        let (context, budget) =
            runtime(source, Arc::default(), Duration::from_millis(50), false).unwrap();
        let (tx, _) = mpsc::sync_channel(0);
        let result = run(&context, budget, source, &Value::Null, Path::new("."), tx);
        assert!(result.unwrap_err().contains("time limit"));
    }
}
