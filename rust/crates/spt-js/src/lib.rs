//! Synchronous SPT scenarios. Each execution owns one bounded QuickJS runtime.
//! Only the engine callback can perform storage work. It must validate the merged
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
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

const MAX_SOURCE: usize = 1024 * 1024;
const SCRIPT_TIME: Duration = Duration::from_secs(5);
const MAX_STEPS: usize = 10_000;
const MAX_DIAGNOSTIC: usize = 2048;

type Step<'a> = dyn FnMut(Load) -> Result<(), String> + 'a;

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
        on_step: &mut Step<'_>,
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

/// Calls `on_step` on the caller's thread with each load. The engine applies
/// class defaults before its configuration. A callback failure terminates the
/// scenario even if JavaScript catches the exception.
///
/// Set `trusted` only for explicitly trusted local scripts with a dedicated
/// scenario home. It enables the environment allowlist and local command helpers.
/// Node requests must always pass false, even on loopback.
pub fn execute(
    source: &str,
    config: &Value,
    home: &Path,
    trusted: bool,
    cancel: Arc<AtomicBool>,
    mut on_step: impl FnMut(Load) -> Result<(), String>,
) -> Result<(), String> {
    QuickJs.execute(source, config, home, trusted, cancel, &mut on_step)
}

/// The error of a script that its caller has cancelled between two steps.
pub const CANCELLED: &str = "scenario cancelled";

struct Budget {
    cancel: Arc<AtomicBool>,
    deadline: Cell<Instant>,
    stopped: Cell<bool>,
    asynchronous: Cell<bool>,
    steps: Cell<usize>,
    sleep_left: Cell<Duration>,
}

impl Budget {
    fn check(&self) -> Result<(), &'static str> {
        if self.cancel.load(Ordering::Acquire) {
            Err(CANCELLED)
        } else if Instant::now() >= self.deadline.get() {
            Err("JavaScript execution time limit exceeded")
        } else if self.asynchronous.get() {
            Err("asynchronous scenarios are unsupported")
        } else if self.stopped.get() {
            Err("scenario stopped")
        } else {
            Ok(())
        }
    }

    /// The time of a helper is not that of the script.
    fn excuse(&self, since: Instant) {
        self.deadline.set(self.deadline.get() + since.elapsed());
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
        self.deadline.set(self.deadline.get() + duration);
        let until = Instant::now() + duration;
        while let Some(left) = until.checked_duration_since(Instant::now()) {
            self.check()?;
            thread::sleep(left.min(Duration::from_millis(10)));
        }
        self.check()
    }
}

fn pause(millis: f64) -> Result<Duration, &'static str> {
    Duration::try_from_secs_f64(millis / 1000.).map_err(|_| "invalid sleep duration")
}

/// A node request may sleep only so long. Nobody limits a local script.
const REMOTE_SLEEP: Duration = Duration::from_secs(120);

fn runtime(
    source: &str,
    cancel: Arc<AtomicBool>,
    script_time: Duration,
    sleep: Duration,
) -> Result<(Context, Rc<Budget>), String> {
    if source.len() > MAX_SOURCE {
        return Err("JavaScript scenario exceeds 1 MiB".into());
    }
    let budget = Rc::new(Budget {
        cancel,
        deadline: Cell::new(Instant::now() + script_time),
        stopped: Cell::new(false),
        asynchronous: Cell::new(false),
        steps: Cell::new(0),
        sleep_left: Cell::new(sleep),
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
        let (context, _) = runtime(source, Arc::default(), SCRIPT_TIME, REMOTE_SLEEP)?;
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
        on_step: &mut Step<'_>,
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
            let (steps, requests) = mpsc::sync_channel::<Request>(0);
            let worker = thread::Builder::new()
                .name("spt-js".into())
                .spawn_scoped(scope, move || {
                    let sleep = if trusted { Duration::MAX } else { REMOTE_SLEEP };
                    let (context, budget) = runtime(source, cancel, SCRIPT_TIME, sleep)?;
                    run(&context, budget, source, config, home, trusted, steps)
                })
                .map_err(|e| format!("cannot start scenario runtime: {e}"))?;
            let mut result = Ok(());
            for request in requests {
                if result.is_ok() {
                    result = on_step(request.load);
                }
                let _ = request.reply.send(result.is_ok());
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

struct Request {
    load: Load,
    reply: mpsc::SyncSender<bool>,
}

fn dispatch(
    budget: &Budget,
    steps: &mpsc::SyncSender<Request>,
    class: String,
    json: String,
) -> Result<(), &'static str> {
    budget.check()?;
    if !matches!(
        class.as_str(),
        "Load"
            | "CreateLoad"
            | "PreconditionLoad"
            | "ReadLoad"
            | "UpdateLoad"
            | "StatLoad"
            | "DeleteLoad"
            | "ListLoad"
            | "NoopLoad"
            | "MixedLoad"
            | "PipelineLoad"
            | "WeightedLoad"
    ) {
        return Err("unsupported load class in the linear runtime");
    }
    if json.len() > MAX_SOURCE {
        return Err("scenario configuration exceeds 1 MiB");
    }
    let (config, appended): (Vec<Value>, Vec<Value>) =
        serde_json::from_str(&json).map_err(|_| "invalid scenario configuration")?;
    if !config.iter().chain(&appended).all(Value::is_object) {
        return Err("expected a configuration object");
    }
    if budget.steps.get() >= MAX_STEPS {
        budget.stopped.set(true);
        return Err("scenario step limit exceeded");
    }
    budget.steps.set(budget.steps.get() + 1);
    let (reply, result) = mpsc::sync_channel(0);
    budget.check()?;
    let start = Instant::now();
    if steps
        .send(Request {
            load: Load {
                class,
                config,
                appended,
            },
            reply,
        })
        .is_err()
        || result.recv() != Ok(true)
    {
        budget.stopped.set(true);
        return Err("load step failed");
    }
    budget.excuse(start);
    budget.check()
}

fn run(
    context: &Context,
    budget: Rc<Budget>,
    source: &str,
    config: &Value,
    home: &Path,
    trusted: bool,
    steps: mpsc::SyncSender<Request>,
) -> Result<(), String> {
    let result = context.with(|ctx| {
        let eval = || -> rquickjs::Result<()> {
            let host = Object::new(ctx.clone())?;
            let control = budget.clone();
            host.set(
                "step",
                Function::new(
                    ctx.clone(),
                    move |ctx: Ctx<'_>, class: String, json: String| {
                        dispatch(&control, &steps, class, json)
                            .map_err(|e| Exception::throw_type(&ctx, e))
                    },
                )?,
            )?;
            helpers::install(&ctx, &host, budget.clone(), home, trusted, config)?;
            evaluate(&ctx, host, source)
        };
        eval().map_err(|e| {
            // Error.message and .stack may themselves be user-defined getters.
            budget.stopped.set(true);
            diagnostic(&ctx, e)
        })
    });
    finish(context, &budget, result)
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
        return Err("asynchronous scenarios are unsupported".into());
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
        let (context, budget) = runtime(
            source,
            Arc::default(),
            Duration::from_millis(50),
            REMOTE_SLEEP,
        )
        .unwrap();
        let (tx, _rx) = mpsc::sync_channel(0);
        let result = run(
            &context,
            budget,
            source,
            &Value::Null,
            Path::new("."),
            false,
            tx,
        );
        assert!(result.unwrap_err().contains("time limit"));
    }
}
