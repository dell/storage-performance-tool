//! Run a step that deletes what a manifest lists. It has its own evidence, and
//! its verdict is about objects and not about requests.
use super::*;
use crate::driver::{
    Plan,
    deletes::{
        Deleting, Findings, MAX_TURNS, Outcome, Summary, Tally, Times, Watch,
        evidence::{self, Evidence, Part},
        presence::{self, Phase},
        share::export,
    },
    paths::Bound,
};
use spt_cluster::{fleet::UNSEARCHED, session::Progress};
use spt_integrity::{Completion, publish::unnamed};
use std::{path::Path, time::Duration};

/// The part of the engine that v5 names in the messages about such a step.
const SOURCE: &str = "LinearLoadStepClient";

const EXHAUSTED: &str = "Standalone DELETE inventory slice exhausted before the requested duration; increase --seed-objects for a seeded run or provide/select a larger frozen inventory";

const UNCONFIRMED: &str =
    "Standalone DELETE post-verification reported correctness or inconclusive failures";

const UNSETTLED: &str = "Standalone DELETE terminal object lifecycle does not reconcile";

/// What the engine reports if no request can start.
fn nothing() -> spt_engine::Report {
    spt_engine::Report {
        stop: Stop::Error,
        ..spt_engine::Report::idle()
    }
}

/// Since the command line began to work on this delete, if it says when.
pub(super) fn wall(settings: &removal::Settings, began: Instant) -> Duration {
    let since = settings.started.and_then(|started| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()?;
        now.checked_sub(Duration::from_nanos(started))
    });
    since.unwrap_or_default().max(began.elapsed())
}

fn say(directory: &Path, lines: Vec<(&'static str, String)>) -> Result<(), String> {
    artifacts::log(directory, "messages.log", SOURCE, lines)
        .map_err(|_| "cannot write the notes of the step".into())
}

/// Tells the controller what a worker has done, and at the end for the last
/// time. It has to know of every failure, also if the step is over by then.
struct Told(Progress, Arc<Plan>);

impl Told {
    fn new(progress: &Progress, plan: &Arc<Plan>) -> Self {
        // The plan has the progress too, so that may not own the plan.
        let current = Arc::downgrade(plan);
        progress.explain(move || {
            current
                .upgrade()
                .map(|plan| done(&plan))
                .unwrap_or_default()
        });
        Self(progress.clone(), plan.clone())
    }
}

impl Drop for Told {
    fn drop(&mut self) {
        let last = done(&self.1);
        self.0.explain(move || last.clone());
    }
}

fn done(plan: &Plan) -> Vec<u8> {
    let deletes = plan.deletes.as_ref();
    deletes
        .map(|deletes| deletes.done().encode())
        .unwrap_or_default()
}

/// A step whose last request is over, and what its engines did.
pub(super) struct Ending<'a> {
    pub directory: &'a Path,
    pub id: &'a str,
    pub settings: &'a removal::Settings,
    pub selected: &'a Completion,
    pub rows: u64,
    pub parts: &'a [Option<Part<'a>>],
    pub times: Times,
    /// Every object is accounted for.
    pub known: bool,
    pub cancelled: bool,
    /// More had failed than the step may fail.
    pub exceeded: bool,
    /// How long requests could take after a stop.
    pub drain: Duration,
    /// How long it should have objects.
    pub duration: Option<Duration>,
    /// When the step began.
    pub began: Instant,
}

impl Ending<'_> {
    /// Judge the step and write its evidence. Also returns why it has failed.
    pub fn conclude(&self) -> Result<(Summary, Option<String>), String> {
        let (settings, id) = (self.settings, self.id);
        let parts = || self.parts.iter().flatten();
        let findings = parts().map(|part| Findings::of(part.marks, settings.before));
        let findings = Findings::sum(findings);
        let tally = Tally::sum(parts().map(|part| part.tally)).ok_or("impossible delete counts")?;
        let good = findings.is_good();
        let stopped = || parts().any(|part| part.stop == Some(Stop::Script));
        let judged = if tally.attempted() == 0 && self.known && good && stopped() {
            // Nothing has failed.
            let reason = "the scenario stopped it before its first request";
            (Outcome::Clean, reason)
        } else {
            (settings.policy).judge(&tally, self.known, good, self.exceeded)
        };
        Evidence {
            dir: self.directory,
            settings,
            selected: self.selected,
            rows: self.rows,
            parts: self.parts,
            reconciled: self.known,
        }
        .write()?;

        let explained = settings.policy.explain(&tally, judged);
        let dry = || parts().any(|part| part.ran_dry(self.cancelled, self.duration));
        let early = settings.timed && findings.missing == 0 && dry();
        let mut lines = Vec::new();
        if settings.timed
            && let Some((scheduled, drain)) = self.times.scheduled.zip(self.times.drain)
        {
            let (scheduled, drain) = (scheduled.as_millis(), drain.as_millis());
            lines.push(("INFO", format!("{id}: standalone DELETE phase timing: scheduled={scheduled} ms, drain={drain} ms")));
        }
        let (level, how) = match judged.0 {
            _ if early => (
                "ERROR",
                "overall run already failed duration validity; failure-budget status only",
            ),
            _ if self.cancelled => ("WARN", "was cancelled; failure-budget status only"),
            Outcome::Clean => ("INFO", "completed cleanly"),
            Outcome::WithinBudget => ("WARN", "completed within failure budget"),
            Outcome::Failed => ("ERROR", "failed"),
        };
        if findings.missing == 0 {
            lines.push((level, format!("{id}: Standalone DELETE {how}: {explained}")));
        }
        say(self.directory, lines)?;

        let error = if findings.missing > 0 {
            Some(format!(
                "Standalone DELETE strict pre-validation failed for {} selected identity/identities before timing",
                findings.missing
            ))
        } else if self.cancelled {
            // The end of a run that was planned hides no breach of the budget,
            // and nothing that an engine has found out before it. An object
            // may not be gone at the first look, but then nobody knows better.
            let kept: u64 = parts().map(|part| part.marks.kept()).sum();
            let broken =
                self.exceeded || tally.broken > 0 || settings.policy.is_exceeded(&tally, None);
            let wrong = |part: &Part| !Findings::of(part.marks, settings.before).is_good();
            if kept > 0 || parts().any(|part| part.looked && wrong(part)) {
                Some(format!("{CANCELLED}: {UNCONFIRMED}"))
            } else if broken {
                Some(format!(
                    "{CANCELLED}: Standalone DELETE failed-object budget: {explained}"
                ))
            } else if early {
                Some(format!("{CANCELLED}: {EXHAUSTED}"))
            } else if !self.known {
                Some(format!("{CANCELLED}: {UNSETTLED}"))
            } else {
                None
            }
        } else if early {
            Some(EXHAUSTED.into())
        } else if judged.0 != Outcome::Failed {
            None
        } else if !findings.is_good() {
            Some(UNCONFIRMED.into())
        } else if tally.unresolved > 0 {
            Some(format!(
                "Standalone DELETE has {} unresolved object identity/identities after the configured {}-second drain bound",
                tally.unresolved,
                self.drain.as_secs()
            ))
        } else if !self.known {
            Some(UNSETTLED.into())
        } else {
            Some(format!(
                "Standalone DELETE failed-object budget: {explained}"
            ))
        };
        let summary = Summary {
            findings,
            outcome: judged.0,
            began: findings.missing == 0,
            reconciled: self.known,
            wall: wall(settings, self.began),
            lost: self.rows - parts().map(|part| part.marks.len()).sum::<u64>(),
        };
        Ok((summary, error))
    }
}

/// Look for all objects of a step, and keep what there is to say about that.
fn look(
    client: &spt_driver_s3::ClientConfig,
    plan: &Arc<Plan>,
    phase: Phase,
    lanes: usize,
    cancel: &AtomicBool,
) -> Result<(), String> {
    let deletes = plan.deletes.as_ref().expect("a step that deletes");
    let looked = presence::look(client, plan, phase, lanes, cancel);
    let looked = looked.map_err(|reason| match phase {
        // Some may be missing, and nobody has judged that yet.
        Phase::Before if cancel.load(Relaxed) => UNSEARCHED.into(),
        _ => reason,
    });
    if let Some(warning) = looked? {
        deletes.warnings.lock().unwrap().push(warning);
    }
    Ok(())
}

impl PreparedStep {
    /// Look for the objects that the step deletes, if it has to do that before
    /// its first request.
    pub(super) fn validate(&mut self, cancel: &AtomicBool) -> Result<(), String> {
        let deletes = |load: &PreparedLoad| load.plan.deletes.as_ref().map(|d| d.settings.before);
        let Some(mut load) = self.loads.pop_if(|load| deletes(load) == Some(true)) else {
            return Ok(());
        };
        let target = load.target.as_ref();
        let client = target.ok_or("a delete step without a target")?.client();
        let plan = Arc::new(load.plan);
        look(
            &client,
            &plan,
            Phase::Before,
            load.limits.concurrency,
            cancel,
        )?;
        load.plan = Arc::into_inner(plan).ok_or("the objects of the step are still in use")?;
        self.loads.push(load);
        Ok(())
    }

    /// How many objects were not there.
    pub(super) fn missing(&self) -> u64 {
        let deletes = self
            .loads
            .iter()
            .filter_map(|load| load.plan.deletes.as_ref());
        deletes
            .filter(|deletes| deletes.looked[Phase::Before as usize].get().is_some())
            .map(|deletes| Findings::of(&deletes.marks, true).missing)
            .sum()
    }

    /// With a `share` this is one of several engines. It leaves the judgement
    /// and the evidence to the controller.
    pub(super) fn run_deletes(
        mut self,
        directory: PathBuf,
        control: Control,
        publish: &Publisher,
        share: Option<Share<'_>>,
    ) -> Result<(), String> {
        let cancel = control.cancel;
        let began = Instant::now();
        let PreparedLoad {
            id,
            redacted,
            mut plan,
            target,
            limits,
            metrics,
            ..
        } = self.loads.pop().expect("a step has a load");
        let selected = match share {
            None => Some(plan.items.retain(&directory.join(evidence::SELECTION))?),
            Some(_) => None,
        };
        let paths = target.as_ref().and_then(|target| target.paths.clone());
        let mut target = target.ok_or("a delete step without a target")?;
        driver::settle(vec![&mut target], &directory, &id, &redacted, cancel)?;
        let client = target.connect();
        let note = |notes: &[artifacts::Note]| {
            artifacts::note(&directory, &id, notes)
                .map_err(|_| "cannot write the notes of the step".to_owned())
        };
        note(&client.introduction())?;
        driver::note(
            &directory,
            &id,
            &redacted,
            plan.op,
            StepKind::Ordinary,
            false,
        )?;
        if let (Some(share), Some(deletes)) = (&share, &mut plan.deletes) {
            deletes.controller = Some(share.progress.clone());
        }
        let plan = Arc::new(plan);
        let deletes = plan.deletes.as_ref().expect("a step that deletes");
        let settings = &deletes.settings;
        let warn = || {
            let warnings = std::mem::take(&mut *deletes.warnings.lock().unwrap());
            let warnings = warnings.into_iter().map(|text| ("WARN", text));
            say(&directory, warnings.collect())
        };
        if settings.batch == 1 && deletes.selection.keeps_order() {
            let list = settings.list.as_deref().unwrap_or("its list");
            let text = format!(
                "DELETE keeps the order of {list}: its rows change bucket more than {MAX_TURNS} times"
            );
            say(&directory, vec![("INFO", text)])?;
        }
        if settings.before && deletes.looked[Phase::Before as usize].get().is_none() {
            let client = client.apart();
            look(&client, &plan, Phase::Before, limits.concurrency, cancel)?;
        }
        warn()?;
        let missing = Findings::of(&deletes.marks, settings.before).missing;
        let idle = missing > 0 || share.as_ref().is_some_and(|share| share.withheld);
        let step = Arc::new(Step {
            client: Some(client.clone()),
            byte_limit: None,
            paths: paths.clone(),
            metrics: metrics.start(&id, plan.op, limits.concurrency, limits.shards),
            directory: directory.clone(),
            publish: publish.clone(),
            progress: share.as_ref().map(|share| share.progress.clone()),
            last_publish: Mutex::new(Instant::now()),
            kind: self.kind,
            plan: plan.clone(),
        });
        let _told = (share.as_ref()).map(|share| Told::new(&share.progress, &plan));
        let mut report = if idle {
            nothing()
        } else {
            let journal = unnamed(&directory);
            deletes.start(journal.map_err(|e| format!("cannot keep a delete journal: {e}"))?);
            let _watch = Watch::new(&plan).map_err(|e| format!("cannot start a thread: {e}"))?;
            if let Some(paths) = paths.clone() {
                let work = Bound {
                    step: step.clone(),
                    paths,
                    shards: limits.shards,
                    evidence: None,
                };
                let work = Deleting(Arc::new(work), step.clone());
                spt_engine::run(Arc::new(work), limits, control)?
            } else if step.selects() {
                let work = Arc::new(Selecting(step.clone()));
                let work = Deleting(work, step.clone());
                spt_engine::run(Arc::new(work), limits, control)?
            } else {
                let work = Deleting(step.clone(), step.clone());
                spt_engine::run(Arc::new(work), limits, control)?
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
        if let Some(share) = &share
            && let Some(cut) = step.metrics.progress()
        {
            share.progress.publish(cut);
        }
        let load = artifacts::Finished {
            step: &step,
            redacted: &redacted,
            shards: limits.shards,
            report: &report,
        };
        artifacts::finish(&directory, &id, &[load], &report, None)
            .map_err(|_| "cannot write terminal evidence")?;
        if !idle {
            step.metrics
                .write_artifacts(&directory)
                .map_err(|_| "cannot write step results")?;
            if share.is_none() {
                artifacts::write_buckets(&directory, &[], &id, &step.metrics.together())
                    .map_err(|_| "cannot write the notes of the step")?;
            }
        }

        let journal = (!idle).then(|| {
            let file = deletes.journal().map_err(|e| e.kind().to_string());
            file.map_err(|reason| format!("cannot complete the delete journal ({reason})"))
        });
        let journal = journal.transpose()?;
        // What the lanes counted has to be what they wrote down.
        let tally = deletes.tally();
        let settled = match &journal {
            Some(file) => {
                evidence::settle(file, deletes.batches(), settings.batch, &deletes.marks)?
            }
            None => Tally::default(),
        };
        let totals = report.totals;
        let (ok, failed, _) = step.metrics.totals();
        let known = settled == tally
            && tally.attempted() <= deletes.selection.rows
            && (idle || totals.is_losslessly_accounted())
            && (totals.accepted, totals.failed) == (ok, failed)
            && (tally.full, tally.partial + tally.failed, tally.cut)
                == (ok, failed, totals.unresolved);
        // A stop can also end the looks. What the step did still counts.
        let cancelled = || report.stop == Stop::Cancelled || cancel.load(Relaxed);
        let looked = if settings.after && !idle && !cancelled() {
            let client = client.apart();
            look(&client, &plan, Phase::After, limits.concurrency, cancel).and_then(|()| warn())
        } else {
            Ok(())
        };
        note(&client.summary())?;
        let cancelled = cancelled();
        if let Err(reason) = looked
            && !cancelled
        {
            report.error.get_or_insert(reason);
        }
        if let Some(reason) = plan.storage_error.get() {
            let lost = tally.partial + tally.failed;
            let text = format!("{lost} storage operations failed. First error: {reason}");
            artifacts::complain(&directory, &text)
                .map_err(|_| "cannot write storage failure evidence")?;
        }
        let mut error = report.error.take();
        if let Some(selected) = selected {
            let part = Part {
                node: "local",
                items: Some(&plan.items),
                batches: deletes.batches(),
                marks: &deletes.marks,
                journal: journal.as_ref(),
                tally,
                stop: Some(report.stop),
                worked: deletes.done().times.worked(),
                looked: deletes.looked[Phase::After as usize].get().is_some(),
            };
            let ending = Ending {
                directory: &directory,
                id: &id,
                settings,
                selected: &selected,
                rows: deletes.selection.rows,
                parts: &[Some(part)],
                times: deletes.done().times,
                known,
                cancelled,
                exceeded: deletes.is_exceeded(),
                drain: limits.drain,
                duration: limits.duration,
                began,
            };
            let (summary, reason) = ending.conclude()?;
            let _ = deletes.summary.set(summary);
            error = error.or(reason);
        } else if let Some(share) = share {
            step.metrics.export(share.statistics)?;
            artifacts::share_buckets(&step.metrics.together(), share.buckets);
            let looks = export(deletes.done(), &deletes.marks);
            let journal = journal.map_or_else(tempfile::tempfile, Ok);
            let files = looks.and_then(|looks| Ok([journal?, looks]));
            *share.deletes = Some(files.map_err(|_| "cannot write the delete evidence")?);
        }
        let mut final_row = step.row();
        let verdict = Verdict {
            cancelled,
            stalled: false,
            reconciled: known && tally.unresolved == 0,
            succeeded: ok,
            failed,
            nothing: !idle && (deletes.controller.is_some() || report.is_cut_short()),
            lost: false,
            error,
        };
        set_state(&mut final_row, verdict.state());
        counted::add(&mut final_row, std::iter::once((paths.as_deref(), 1)));
        publish(final_row);
        verdict.result()
    }
}
