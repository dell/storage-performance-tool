//! The phases of a generated run, one after the other. One host and a fleet
//! differ only in how they execute a phase.
use super::*;
use serde_json::Value;

/// `execute` gets the place of a phase, and its settings if they are complete
/// only now.
pub fn run(
    run: &spt_cli::Run,
    cancel: &AtomicBool,
    mut execute: impl FnMut(usize, Option<Value>) -> Outcome,
) -> Outcome {
    let (began, started) = (Instant::now(), SystemTime::now());
    let mut result = Ok(());
    // Whether a list for the cleanup can only be what this run has left.
    let mut own = false;
    for (i, phase) in run.steps.iter().enumerate() {
        if phase.best_effort {
            let clean_up = deletion::clean_up(run, phase, own, cancel, || execute(i, None));
            result = result.and(clean_up);
        } else if result.is_ok() {
            result = due(cancel, phase).and_then(|due| match &run.deletion {
                _ if !due => Ok(()),
                Some(deletion) if deletion.step == i => {
                    let mut settings = phase.overlay.clone();
                    let delete = &mut settings["load"]["op"]["delete"];
                    if let Some(name) = deletion.setup {
                        delete[name] = json!(began.elapsed().as_millis() as u64);
                    }
                    let started = started.duration_since(UNIX_EPOCH).unwrap_or_default();
                    delete["workflowStartedEpochNanos"] = json!(started.as_nanos() as u64);
                    own = deletion::is_clear(run);
                    execute(i, Some(settings))
                }
                _ => execute(i, None),
            });
        }
    }
    result
}

/// Wait until a phase may start. False if it has nothing to do.
fn due(cancel: &AtomicBool, phase: &spt_cli::Step) -> Result<bool, (u8, String)> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(phase.pause_seconds) {
        if cancel.load(Relaxed) {
            return Err(failure("run cancelled".into()));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    // A list that is gone is an error of the phase.
    let empty = |list: &PathBuf| list.metadata().is_ok_and(|file| file.len() == 0);
    Ok(!phase.optional.as_ref().is_some_and(empty))
}
