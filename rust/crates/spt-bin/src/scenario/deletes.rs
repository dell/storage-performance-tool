//! Run a step that deletes what a manifest lists. It has its own evidence, and
//! its verdict is about objects and not about requests.
use super::*;
use crate::driver::{
    deletes::{
        Deletes, Deleting, Findings, Outcome, Summary, Tally,
        evidence::{self, Part},
        presence::{self, Marks, Phase},
    },
    paths::Bound,
};
use spt_integrity::publish::unnamed;
use std::time::Duration;

/// The part of the engine that v5 names in the messages about such a step.
const SOURCE: &str = "LinearLoadStepClient";

const EXHAUSTED: &str = "Standalone DELETE inventory slice exhausted before the requested duration; increase --seed-objects for a seeded run or provide/select a larger frozen inventory";

/// What the engine reports if no request can start.
fn nothing(reason: String) -> spt_engine::Report {
    spt_engine::Report {
        stop: Stop::Error,
        totals: Default::default(),
        error: Some(reason),
    }
}

/// Since the command line began to work on this delete, if it says when.
fn wall(deletes: &Deletes, began: Instant) -> Duration {
    let since = deletes.settings.started.and_then(|started| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
        now.checked_sub(Duration::from_nanos(started))
    });
    since.unwrap_or_default().max(began.elapsed())
}

impl PreparedStep {
    pub(super) fn run_deletes(
        mut self,
        directory: PathBuf,
        cancel: &AtomicBool,
        publish: &Publisher,
    ) -> Result<(), String> {
        let began = Instant::now();
        let PreparedLoad {
            id,
            redacted,
            plan,
            target,
            limits,
            metrics,
            ..
        } = self.loads.pop().expect("a step has a load");
        let selected = plan.items.retain(&directory.join(evidence::SELECTION))?;
        let paths = target.as_ref().and_then(|target| target.paths.clone());
        let client = target
            .ok_or("a delete step without a target")?
            .connect(cancel)?;
        let plan = Arc::new(plan);
        let deletes = plan.deletes.as_ref().expect("a step that deletes");
        let settings = &deletes.settings;
        let rows = deletes.selection.rows;
        let marks = Arc::new(Marks::new(rows));
        let say = |lines: Vec<(&'static str, String)>| {
            artifacts::log(&directory, "messages.log", SOURCE, lines)
                .map_err(|_| "cannot write the notes of the step")
        };
        let look = |phase: Phase| {
            let looked = presence::look(
                &client,
                &plan,
                &marks,
                phase,
                limits.concurrency,
                settings.timeout,
                cancel,
            )?;
            say(looked
                .warning
                .map(|text| ("WARN", text))
                .into_iter()
                .collect())?;
            let _ = deletes.looked[phase as usize].set(looked.took);
            Ok::<_, String>(())
        };
        if settings.before {
            look(Phase::Before)?;
        }
        let missing = Findings::of(&marks, settings.before).missing;
        let step = Arc::new(Step {
            client: Some(client.clone()),
            byte_limit: None,
            paths: paths.clone(),
            metrics: metrics.start(&id, plan.op, limits.concurrency, limits.shards),
            directory: directory.clone(),
            publish: publish.clone(),
            progress: None,
            last_publish: Mutex::new(Instant::now()),
            kind: self.kind,
            plan: plan.clone(),
        });
        let mut report = if missing > 0 {
            nothing(format!(
                "Standalone DELETE strict pre-validation failed for {missing} selected identity/identities before timing"
            ))
        } else {
            let journal = unnamed(&directory);
            deletes.start(journal.map_err(|e| format!("cannot keep a delete journal: {e}"))?);
            if let Some(paths) = paths.clone() {
                let work = Bound {
                    step: step.clone(),
                    paths,
                    shards: limits.shards,
                    evidence: None,
                };
                let work = Deleting(Arc::new(work), step.clone());
                spt_engine::run(Arc::new(work), limits, cancel)?
            } else {
                let work = Deleting(step.clone(), step.clone());
                spt_engine::run(Arc::new(work), limits, cancel)?
            }
        };
        // The measured time is over before anything looks at the result.
        deletes.end();
        step.metrics.finish();
        if let Some(paths) = &paths
            && let Err(reason) = paths.release()
        {
            report.error.get_or_insert(reason);
        }
        let load = artifacts::Finished {
            step: &step,
            redacted: &redacted,
            shards: limits.shards,
            report: &report,
        };
        artifacts::finish(&directory, &id, &[load], &report, None)
            .map_err(|_| "cannot write terminal evidence")?;
        if missing == 0 {
            step.metrics
                .write_artifacts(&directory)
                .map_err(|_| "cannot write step results")?;
        }

        // What the lanes counted has to be what they wrote down.
        let tally = deletes.tally();
        let journal = (missing == 0).then(|| {
            let file = deletes.journal().map_err(|e| e.kind().to_string());
            file.map_err(|reason| format!("cannot complete the delete journal ({reason})"))
        });
        let journal = journal.transpose()?;
        let settled = match &journal {
            Some(file) => evidence::settle(file, deletes.batches(), settings.batch, &marks)?,
            None => Tally::default(),
        };
        let totals = report.totals;
        let (ok, failed, _) = step.metrics.totals();
        let known = settled == tally
            && tally.attempted() <= rows
            && (missing > 0 || totals.is_losslessly_accounted())
            && (totals.accepted, totals.failed) == (ok, failed)
            && (tally.full, tally.partial + tally.failed, tally.cut)
                == (ok, failed, totals.unresolved);
        // A stop can also end the looks. What the step did still counts.
        let cancelled = || report.stop == Stop::Cancelled || cancel.load(Relaxed);
        let looked = if settings.after && missing == 0 && !cancelled() {
            look(Phase::After)
        } else {
            Ok(())
        };
        let cancelled = cancelled();
        if let Err(reason) = looked
            && !cancelled
        {
            report.error.get_or_insert(reason);
        }
        let findings = Findings::of(&marks, settings.before);
        let judged = settings.policy.judge(&tally, known, findings.is_good());
        let part = Part {
            node: "local",
            items: &plan.items,
            batches: deletes.batches(),
            marks: &marks,
            journal: journal.as_ref(),
            tally,
        };
        evidence::write(&directory, deletes, &selected, &[part], known)?;

        let explained = settings.policy.explain(&tally, judged);
        let early = settings.timed && missing == 0 && report.stop == Stop::Exhausted;
        let mut lines = Vec::new();
        if settings.timed
            && let [Some(scheduled), Some(drain)] = deletes.times()
        {
            let (scheduled, drain) = (scheduled.as_millis(), drain.as_millis());
            lines.push(("INFO", format!("{id}: standalone DELETE phase timing: scheduled={scheduled} ms, drain={drain} ms")));
        }
        let (level, how) = match judged.0 {
            _ if early => (
                "ERROR",
                "overall run already failed duration validity; failure-budget status only",
            ),
            _ if cancelled => ("WARN", "was cancelled; failure-budget status only"),
            Outcome::Clean => ("INFO", "completed cleanly"),
            Outcome::WithinBudget => ("WARN", "completed within failure budget"),
            Outcome::Failed => ("ERROR", "failed"),
        };
        if missing == 0 {
            lines.push((level, format!("{id}: Standalone DELETE {how}: {explained}")));
        }
        say(lines)?;
        if let Some(reason) = plan.storage_error.get() {
            let lost = tally.partial + tally.failed;
            let text = format!("{lost} storage operations failed. First error: {reason}");
            artifacts::complain(&directory, &text)
                .map_err(|_| "cannot write storage failure evidence")?;
        }
        let error = report.error.take().or_else(|| {
            if cancelled {
                None
            } else if early {
                Some(EXHAUSTED.into())
            } else if judged.0 != Outcome::Failed {
                None
            } else if !findings.is_good() {
                Some("Standalone DELETE post-verification reported correctness or inconclusive failures".into())
            } else if tally.unresolved > 0 {
                Some(format!(
                    "Standalone DELETE has {} unresolved object identity/identities after the configured {}-second drain bound",
                    tally.unresolved,
                    limits.drain.as_secs()
                ))
            } else if !known {
                Some("Standalone DELETE terminal object lifecycle does not reconcile".into())
            } else {
                Some(format!("Standalone DELETE failed-object budget: {explained}"))
            }
        });
        let _ = deletes.summary.set(Summary {
            findings,
            outcome: judged.0,
            reconciled: known,
            wall: wall(deletes, began),
        });
        let mut final_row = step.row();
        let verdict = Verdict {
            cancelled,
            stalled: false,
            reconciled: known,
            succeeded: ok,
            failed,
            nothing: false,
            error,
        };
        set_state(&mut final_row, verdict.state());
        publish(final_row);
        verdict.result()
    }
}
