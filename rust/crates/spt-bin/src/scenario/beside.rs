//! Runs the steps of a script, and several of them at the same time if it
//! starts them so.
use super::*;
use spt_core::{Leave, Signals};
use spt_js::{Load, Steps};
use std::{
    collections::BTreeMap,
    panic::resume_unwind,
    sync::atomic::AtomicUsize,
    thread::{self, Scope, ScopedJoinHandle},
    time::Duration,
};

const POLL: Duration = Duration::from_millis(5);
/// How many steps of a node request can run at the same time. Each of them can
/// have as much as a request with a single one.
const MOST_OF_REQUEST: usize = 4;

/// Where the steps of a script run.
pub trait Runner: Sync {
    type Step: Send;
    /// Check a step. Nothing is used or created yet.
    fn check(&self, load: &Load) -> Result<Self::Step, StepError>;
    fn id(step: &Self::Step) -> &str;
    /// How many threads it has on each host.
    fn threads(step: &Self::Step) -> usize;
    fn run(&self, step: Self::Step, control: Control, publish: &Publisher)
    -> Result<(), StepError>;
}

impl Runner for Scenario {
    type Step = ValidatedStep;

    fn check(&self, load: &Load) -> Result<ValidatedStep, StepError> {
        self.validated(&self.resolve(&load.class, &load.config, &load.appended)?)
    }

    fn id(step: &ValidatedStep) -> &str {
        &step.id
    }

    fn threads(step: &ValidatedStep) -> usize {
        step.loads.iter().map(|load| load.limits.shards).sum()
    }

    fn run(
        &self,
        step: ValidatedStep,
        control: Control,
        publish: &Publisher,
    ) -> Result<(), StepError> {
        let step = step.prepare_until(control.cancel)?;
        step.execute(control, publish).map_err(StepError::Execution)
    }
}

/// Whether nothing follows this row of a step.
pub fn is_last(row: &Value) -> bool {
    // A step that has lost a worker never has a terminal row.
    let lost = row["partial"] == true && (row["state"] == "FAILED" || row["state"] == "STOPPED");
    row["terminal"] == true || lost
}

/// The last rows of each step that runs now. Somebody who sees only the
/// newest publication sees all of them.
struct Board {
    publish: Publisher,
    rows: Mutex<BTreeMap<usize, Value>>,
    steps: AtomicUsize,
}

/// That of one step.
struct Place {
    board: Arc<Board>,
    step: usize,
}

impl Board {
    fn place(self: &Arc<Self>) -> (Place, Publisher) {
        let step = self.steps.fetch_add(1, Relaxed);
        let board = self.clone();
        let publish = Arc::new(move |rows| board.publish(step, rows));
        let board = self.clone();
        (Place { board, step }, publish)
    }

    fn publish(&self, step: usize, value: Value) {
        let mut all = self.rows.lock().unwrap();
        let last = rows(&value).iter().all(is_last);
        all.insert(step, value);
        (self.publish)(match all.len() {
            1 => all[&step].clone(),
            _ => all.values().flat_map(rows).cloned().collect(),
        });
        // Nobody has to see the result of a step twice.
        if last {
            all.remove(&step);
        }
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut rows = self.board.rows.lock().unwrap_or_else(|e| e.into_inner());
        rows.remove(&self.step);
    }
}

/// A step that the script has started.
struct Started<'scope> {
    id: String,
    signals: Arc<Signals>,
    /// None once somebody has seen its end.
    thread: Option<ScopedJoinHandle<'scope, Result<(), StepError>>>,
    /// Its processors.
    first: usize,
    threads: usize,
}

impl Started<'_> {
    fn runs(&self) -> bool {
        let thread = self.thread.as_ref();
        thread.is_some_and(|thread| !thread.is_finished())
    }

    fn join(&mut self, cancel: &AtomicBool) -> Result<(), String> {
        let Some(thread) = self.thread.take() else {
            return Ok(());
        };
        let result = thread.join().unwrap_or_else(|panic| resume_unwind(panic));
        result.map_err(|e| crate::to_script(e, cancel))
    }
}

/// The steps of one script.
struct Together<'scope, 'env, R> {
    scope: &'scope Scope<'scope, 'env>,
    runner: &'env R,
    cancel: &'env AtomicBool,
    board: Arc<Board>,
    most: usize,
    all: Vec<Started<'scope>>,
    /// The script has come to its end.
    over: bool,
}

impl<R: Runner> Together<'_, '_, R> {
    fn check(&self, load: &Load) -> Result<R::Step, String> {
        if self.all.iter().filter(|one| one.runs()).count() >= self.most {
            let most = self.most;
            return Err(format!("more than {most} steps at the same time"));
        }
        let step = self.runner.check(load);
        step.map_err(|e| crate::to_script(e, self.cancel))
    }

    /// The first processor that has as many free ones after it.
    fn place(&self, threads: usize) -> usize {
        let running = self.all.iter().filter(|one| one.runs());
        let mut taken: Vec<_> = running.map(|one| (one.first, one.threads)).collect();
        taken.sort_unstable();
        taken.into_iter().fold(0, |first, (other, n)| {
            if first + threads <= other {
                first
            } else {
                first.max(other + n)
            }
        })
    }

    /// The script has come to its end, a good one or not, and so do its steps.
    fn leave(&mut self, good: bool) {
        if std::mem::replace(&mut self.over, true) {
            return;
        }
        let left = self.all.iter().filter(|one| good && one.runs());
        let left: Vec<_> = left.map(|one| format!(
            "Warning: {}: the scenario is over and did not wait for this step, which stops now. Use its await() or close()",
            one.id
        )).collect();
        let all = self.all.iter();
        all.for_each(|one| one.signals.end(Leave::Forgotten));
        // Only now, as somebody can keep SPT waiting who does not read this.
        if !left.is_empty() {
            spt_tui::diagnostic(left.join("\n"));
        }
    }

    /// The script has come to this `end`.
    fn finish(mut self, end: Result<(), String>) -> Result<(), String> {
        self.leave(end.is_ok());
        let mut result = end;
        for one in &mut self.all {
            let Err(reason) = one.join(self.cancel) else {
                continue;
            };
            match &result {
                // What goes wrong at a cancellation is worth more than that.
                Err(known) if known != spt_js::CANCELLED => {
                    if reason != spt_js::CANCELLED {
                        spt_tui::diagnostic(format!("{}: {reason}", one.id));
                    }
                }
                _ => result = Err(reason),
            }
        }
        result
    }
}

/// Nobody can wait for a step after a panic, unless it ends.
impl<R> Drop for Together<'_, '_, R> {
    fn drop(&mut self) {
        for one in &self.all {
            one.signals.end(Leave::Forgotten);
        }
    }
}

impl<R: Runner> Steps for &mut Together<'_, '_, R> {
    fn run(&mut self, load: Load) -> Result<(), String> {
        let step = self.check(&load)?;
        let control = Control::from(self.cancel).beside(self.place(R::threads(&step)));
        let (_place, publish) = self.board.place();
        let result = self.runner.run(step, control, &publish);
        result.map_err(|e| crate::to_script(e, self.cancel))
    }

    fn start(&mut self, load: Load) -> Result<usize, String> {
        let step = self.check(&load)?;
        let threads = R::threads(&step);
        let (id, first) = (R::id(&step).to_owned(), self.place(threads));
        let signals = Arc::new(Signals::default());
        let (runner, cancel, board) = (self.runner, self.cancel, self.board.clone());
        let told = signals.clone();
        let run = move || {
            let (_place, publish) = board.place();
            let control = Control {
                cancel,
                signals: &told,
                taken: first,
            };
            runner.run(step, control, &publish)
        };
        let name = thread::Builder::new().name("spt-step".into());
        let thread = name.spawn_scoped(self.scope, run);
        let thread = thread.map_err(|e| format!("cannot start a thread for a step: {e}"))?;
        while !(signals.has_begun() || thread.is_finished()) {
            thread::sleep(Duration::from_millis(1));
        }
        let begun = signals.has_begun();
        self.all.push(Started {
            id,
            signals,
            thread: Some(thread),
            first,
            threads,
        });
        let last = self.all.len() - 1;
        if !begun {
            // It has failed, or there was nothing to do.
            self.all[last].join(self.cancel)?;
        }
        Ok(last)
    }

    fn wait(&mut self, step: usize, most: Option<Duration>) -> Result<bool, String> {
        let until = most.and_then(|most| Instant::now().checked_add(most));
        let one = self.all.get_mut(step).ok_or("there is no such step")?;
        let Some(thread) = &one.thread else {
            return Ok(true);
        };
        let mut ended = true;
        while !thread.is_finished() {
            let left = until.map(|until| until.saturating_duration_since(Instant::now()));
            if left.is_some_and(|left| left.is_zero()) {
                one.signals.end(Leave::Stopped);
                ended = false;
                break;
            }
            thread::sleep(left.map_or(POLL, |left| left.min(POLL)));
        }
        one.join(self.cancel)?;
        Ok(ended)
    }

    fn over(&mut self, good: bool) {
        self.leave(good);
    }
}

/// Execute the script `source` of a scenario, whose steps are for `runner`.
pub fn script(scenario: &Scenario, runner: &impl Runner, source: &str) -> Result<(), String> {
    let redacted;
    let config = if scenario.trusted {
        scenario.base.values()
    } else {
        redacted = scenario.base.redacted();
        &redacted
    };
    let board = Arc::new(Board {
        publish: scenario.publish.clone(),
        rows: Mutex::default(),
        steps: AtomicUsize::new(0),
    });
    thread::scope(|scope| {
        let mut together = Together {
            scope,
            runner,
            cancel: &scenario.cancel,
            board,
            most: match scenario.trusted {
                true => MOST_LOADS,
                false => MOST_OF_REQUEST,
            },
            all: Vec::new(),
            over: false,
        };
        let (home, cancel) = (&scenario.home, scenario.cancel.clone());
        let end = spt_js::execute(
            source,
            config,
            home,
            scenario.trusted,
            cancel,
            &mut together,
        );
        together.finish(end)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A step says how it runs, and ends when `n` says so or with an error.
    #[derive(Default)]
    struct Fake {
        log: Mutex<Vec<String>>,
        running: AtomicUsize,
    }

    impl Fake {
        fn say(&self, text: String) {
            self.log.lock().unwrap().push(text);
        }
    }

    impl Runner for Fake {
        type Step = Value;

        fn check(&self, load: &Load) -> Result<Value, StepError> {
            let step = load.config[0].clone();
            match step["refused"].as_str() {
                Some(reason) => Err(reason.into()),
                None => Ok(step),
            }
        }

        fn id(step: &Value) -> &str {
            step["id"].as_str().unwrap()
        }

        fn threads(step: &Value) -> usize {
            step["threads"].as_u64().unwrap_or(1) as usize
        }

        fn run(&self, step: Value, control: Control, publish: &Publisher) -> Result<(), StepError> {
            let id = Self::id(&step);
            self.running.fetch_add(1, Relaxed);
            if step["early"].is_null() {
                control.signals.begin();
            }
            self.say(format!("{id} on {}", control.taken));
            publish(json!({"step_id": id}));
            let until = Instant::now() + Duration::from_millis(step["ms"].as_u64().unwrap_or(0));
            let cancelled = || control.cancel.load(Relaxed);
            while Instant::now() < until && control.signals.leave().is_none() && !cancelled() {
                thread::sleep(Duration::from_millis(1));
            }
            publish(json!({"step_id": id, "terminal": true}));
            self.say(format!("{id} ends: {:?}", control.signals.leave()));
            self.running.fetch_sub(1, Relaxed);
            match step["error"].as_str() {
                Some(reason) => Err(StepError::Execution(reason.into())),
                None if cancelled() => Err(StepError::Execution(CANCELLED.into())),
                None => Ok(()),
            }
        }
    }

    type Told = (Result<(), String>, Vec<String>, Vec<Value>);

    fn told(source: &str, trusted: bool) -> Told {
        let published = Arc::new(Mutex::new(Vec::new()));
        let all = published.clone();
        let scenario = Scenario {
            base: Config::load().unwrap(),
            home: ".".into(),
            trusted,
            cancel: Arc::default(),
            publish: Arc::new(move |row| all.lock().unwrap().push(row)),
            allowed: None,
        };
        let fake = Fake::default();
        let source = format!(
            "const step = (id, more) => Load.config({{id, ms: 60000, ...more}});
             const {{ MILLISECONDS }} = java.util.concurrent.TimeUnit;
             {source}"
        );
        let result = script(&scenario, &fake, &source);
        let rows = std::mem::take(&mut *published.lock().unwrap());
        (result, fake.log.into_inner().unwrap(), rows)
    }

    #[test]
    fn steps_have_their_own_processors_and_rows() {
        let (result, log, published) = told(
            "const a = step('a', {threads: 4}).start(), b = step('b', {threads: 2}).start();
             const c = step('c', {threads: 1}).start();
             b.stop();
             step('d', {threads: 3, ms: 0}).run();
             const e = step('e', {threads: 2}).start();
             if (a.await(1, MILLISECONDS) || e.stop() !== e || !b.await(0, MILLISECONDS)) throw Error('wrong');
             c.close();",
            true,
        );
        assert_eq!(result, Ok(()));
        let expected = [
            "a on 0",
            "b on 4",
            "c on 6",
            "b ends: Some(Stopped)",
            "d on 7",
            "d ends: None",
            "e on 4",
            "a ends: Some(Stopped)",
            "e ends: Some(Stopped)",
            "c ends: Some(Stopped)",
        ];
        assert_eq!(log, expected);
        let shown = |value: &Value| -> String {
            let row = |row: &Value| {
                let end = if is_last(row) { "." } else { "" };
                format!("{}{end}", row["step_id"].as_str().unwrap())
            };
            rows(value).iter().map(row).collect::<Vec<_>>().join(" ")
        };
        let shown: Vec<_> = published.iter().map(shown).collect();
        let expected = [
            "a", "a b", "a b c", "a b. c", "a c d", "a c d.", "a c e", "a. c e", "c e.", "c.",
        ];
        assert_eq!(shown, expected);
    }

    #[test]
    fn a_script_ends_with_its_steps() {
        let (result, log, _) = told("step('a').start(); step('b').start();", true);
        assert_eq!(result, Ok(()));
        assert!(log.contains(&"a ends: Some(Forgotten)".into()), "{log:?}");
        assert!(log.contains(&"b ends: Some(Forgotten)".into()), "{log:?}");
        for (source, expected) in [
            // It is seen as soon as somebody looks, or at the end.
            (
                "step('a', {ms: 0, error: 'bad'}).start().await(); while (true) {}",
                "bad",
            ),
            ("step('a', {ms: 0, error: 'bad'}).start()", "bad"),
            (
                "step('a', {early: 1, ms: 0, error: 'bad'}).start(); while (true) {}",
                "bad",
            ),
            (
                "step('a', {error: 'bad'}).start().stop(); while (true) {}",
                "bad",
            ),
            (
                "step('a', {error: 'bad'}).start(); step('b', {refused: 'not so'}).start()",
                "not so",
            ),
            ("step('a').start(); throw Error('wrong')", "wrong"),
        ] {
            let (result, ..) = told(source, true);
            let reason = result.unwrap_err();
            assert!(reason.contains(expected), "{source}: {reason}");
        }
    }

    #[test]
    fn only_so_many_steps_run_at_once() {
        for (trusted, most) in [(true, MOST_LOADS), (false, MOST_OF_REQUEST)] {
            let all = format!("for (let i = 0; i < {most}; i++) step('s' + i).start();");
            assert_eq!(told(&all, trusted).0, Ok(()));
            for how in ["start", "run"] {
                let more = format!("{all} step('more').{how}()");
                let reason = told(&more, trusted).0.unwrap_err();
                assert_eq!(reason, format!("more than {most} steps at the same time"));
            }
        }
    }

    #[test]
    fn a_cancellation_ends_all_steps() {
        let scenario = Scenario {
            base: Config::load().unwrap(),
            home: ".".into(),
            trusted: true,
            cancel: Arc::default(),
            publish: Arc::new(|_| {}),
            allowed: None,
        };
        for (error, expected) in [(None, spt_js::CANCELLED), (Some("bad"), "bad")] {
            scenario.cancel.store(false, Relaxed);
            let more = json!({"id": "a", "ms": 60000, "error": error});
            let source =
                format!("Load.config({more}).start(); Load.config({more}).start().await()");
            let fake = Fake::default();
            let result = thread::scope(|scope| {
                scope.spawn(|| {
                    while fake.running.load(Relaxed) < 2 {
                        thread::sleep(Duration::from_millis(1));
                    }
                    scenario.cancel.store(true, Relaxed);
                });
                script(&scenario, &fake, &source)
            });
            assert_eq!(result, Err(expected.to_owned()));
        }
    }
}
