//! A step with several loads, which all run at the same time.
use super::*;
use crate::driver::{
    carrier::Carrier,
    cells::Parted,
    paths::Bound,
    ranges::Ranged,
    retry::{Repeating, Retrying},
    stages::{Stage, Staged, Weights},
};
use spt_engine::{Control, Limits, Report};
use spt_metrics::native::{Rows, StepMetrics};
use std::{collections::HashSet, path::Path, thread, time::Duration};

/// What only all loads together can get wrong.
pub(super) fn check(loads: &[ValidatedLoad]) -> Result<(), StepError> {
    let weighted = |load: &ValidatedLoad| load.place.kind == StepKind::Weighted;
    if loads.iter().all(weighted) {
        let has_weight = |load: &ValidatedLoad| load.stage.is_some_and(|s| s.has_weight());
        if !loads.iter().any(has_weight) {
            return Err("no load of the step has a load.op.weight above 0".into());
        }
    }
    // They share the objects, whose list names the versions or does not.
    if loads[0].place.hands_over() && loads.iter().any(|load| load.versions != loads[0].versions) {
        return Err("every load of a pipeline needs the same storage.object.versioning".into());
    }
    // Only the first one has been checked for names that are no files.
    if loads[0].place.hands_over() && !loads[0].files && loads.iter().any(|load| load.files) {
        return Err("a pipeline with files needs storage.driver.type=fs in its first load, which names them".into());
    }
    let mut files = HashSet::new();
    for file in loads.iter().filter_map(|load| load.output.as_ref()) {
        if !files.insert(file) {
            return Err("every load of a step needs an item.output.file of its own".into());
        }
    }
    // The last load of a pipeline lists the names that the first one uses.
    if let [first, .., last] = loads
        && last.place.handed()
        && last.output.is_some()
        && let longest = first.items.longest_path(first.limits.count)
        && let Some(name) = longest.or_else(|| first.items.base_path())
    {
        check_listed(&name, first.op).map_err(|reason| first.place.explain(reason.into()))?;
    }
    Ok(())
}

/// Tell the metrics of each load of a step how many objects it works on, if
/// that is known, and whether it repeats them.
pub(super) fn bound<'a>(
    kind: StepKind,
    loads: impl Iterator<Item = (&'a mut MetricsConfig, Option<u64>, bool)>,
) {
    if !kind.several() {
        return;
    }
    let mut handed = None;
    for (n, (metrics, objects, repeats)) in loads.enumerate() {
        // A later load of a pipeline has those that the one before finishes.
        let objects = if kind == StepKind::Pipeline && n > 0 {
            handed
        } else {
            objects
        };
        handed = metrics.bound(objects, repeats);
    }
}

struct Load {
    id: String,
    redacted: Value,
    limits: Limits,
    step: Arc<Step>,
}

impl Load {
    fn stage(&self) -> &Stage {
        self.step.plan.stage.as_ref().expect("one of several loads")
    }

    fn run(&self, control: Control) -> Result<Report, String> {
        let step = self.step.clone();
        let result = match step.paths.clone() {
            _ if step.plan.items.is_empty() => {
                self.stage().stopped(Stop::Exhausted);
                Ok(Report::idle())
            }
            Some(paths) => {
                let work = Bound {
                    step,
                    paths,
                    shards: self.limits.shards,
                    evidence: None,
                };
                self.engage(Arc::new(work), control)
            }
            None if step.selects() => self.engage(Arc::new(Selecting(step)), control),
            None => self.engage(step, control),
        };
        result.map(|mut report| {
            report.stop = self.stage().reason(report.stop);
            report
        })
    }

    fn engage<W>(&self, work: Arc<W>, control: Control) -> Result<Report, String>
    where
        W: Workload<Client: Carrier + Located>,
    {
        let limits = self.limits;
        // The step tells all its loads if the run is cancelled.
        let cancel = self.stage().stop();
        let control = Control { cancel, ..control };
        let plan = self.step.plan.clone();
        if plan.split.is_some() {
            return split::run(&self.step, work, &self.id, None, limits, control);
        }
        if plan.ranges.is_some() {
            let work = Arc::new(Ranged(work, plan.clone()));
            let work = Arc::new(Staged(work, plan));
            return by_bucket::run(&self.step, work, limits, control);
        }
        if plan.cells.is_some() {
            return self.single(Arc::new(Parted(work, plan)), control);
        }
        self.single(work, control)
    }

    /// Run `work`, which does one thing with each object.
    fn single<W>(&self, work: Arc<W>, control: Control) -> Result<Report, String>
    where
        W: Workload<Client: Repeating>,
    {
        let plan = self.step.plan.clone();
        if plan.retry.is_some() {
            let work = Arc::new(Retrying(work, plan.clone()));
            let work = Arc::new(Staged(work, plan));
            return by_bucket::run(&self.step, work, self.limits, control);
        }
        let work = Arc::new(Staged(work, plan));
        by_bucket::run(&self.step, work, self.limits, control)
    }
}

struct Loads<'a> {
    all: Vec<Load>,
    /// Of the step.
    dir: &'a Path,
    /// The directories of the loads with IDs of their own.
    beside: &'a [(String, PathBuf)],
}

impl Loads<'_> {
    fn rows(&self) -> Rows<'_> {
        Rows::of(self.metrics())
    }

    fn metrics(&self) -> impl Iterator<Item = &StepMetrics> {
        self.all.iter().map(|load| &load.step.metrics)
    }

    fn stop_all(&self) {
        self.all[0].stage().stop_all();
    }

    /// Run the load at `i`, which tells the others when it stops.
    fn run_one(&self, i: usize, control: Control) -> Result<Report, String> {
        /// Nothing may wait for a load that has ended, however it did.
        struct End<'a>(&'a Loads<'a>, usize);
        impl Drop for End<'_> {
            fn drop(&mut self) {
                let Self(loads, i) = *self;
                loads.all[i].stage().end();
                // The others can need much longer.
                driver::files::give_up(&loads.all[i].step.plan);
                if thread::panicking() {
                    loads.stop_all();
                }
            }
        }
        let _end = End(self, i);
        let result = self.all[i].run(control);
        // Without it, the step cannot succeed any more.
        if !matches!(&result, Ok(report) if report.error.is_none()) {
            self.stop_all();
        }
        result
    }

    /// Run all of them until the last one has ended.
    fn run(
        &self,
        control: Control,
        mut observe: impl FnMut(Rows<'_>),
    ) -> Vec<Result<Report, String>> {
        thread::scope(|scope| {
            let mut taken = 0;
            let mut runs = Vec::with_capacity(self.all.len());
            for (i, load) in self.all.iter().enumerate() {
                let control = control.beside(taken);
                runs.push(scope.spawn(move || self.run_one(i, control)));
                taken += load.limits.shards;
            }
            let mut failure = None;
            let mut observed = Instant::now();
            while !runs.iter().all(|run| run.is_finished()) {
                if control.cancel.load(Relaxed) {
                    self.stop_all();
                }
                for (load, run) in self.all.iter().zip(&runs) {
                    // Nobody else tells its rows that time goes on.
                    if run.is_finished() {
                        load.step.metrics.mark_scheduling_ended();
                        load.step.metrics.tick(0, 0);
                    }
                }
                if failure.is_none() && self.rows().write_periodic(self.dir, self.beside).is_err() {
                    failure = Some("cannot write periodic metrics");
                    self.stop_all();
                }
                if observed.elapsed() >= Duration::from_millis(500) {
                    observe(self.rows());
                    observed = Instant::now();
                }
                thread::sleep(Duration::from_millis(10));
            }
            let mut results: Vec<_> = runs
                .into_iter()
                .map(|run| run.join().unwrap_or_else(|_| Err("a load panicked".into())))
                .collect();
            if let (Some(reason), Some(Ok(first))) = (failure, results.first_mut()) {
                first.stop = Stop::Error;
                first.error.get_or_insert(reason.into());
            }
            results
        })
    }
}

/// Why a step has stopped whose loads stopped for these reasons.
pub(super) fn worst(stops: impl Iterator<Item = Stop>) -> Stop {
    stops
        .max_by_key(|stop| match stop {
            Stop::Error => 7,
            Stop::Cancelled => 6,
            Stop::Script => 5,
            Stop::Deadline => 4,
            Stop::FailureLimit => 3,
            Stop::NoByteProgress => 2,
            Stop::ByteLimit => 1,
            Stop::Exhausted => 0,
        })
        .unwrap_or(Stop::Exhausted)
}

/// Create a directory for each of `ids` that is not the one of the step, which
/// a weighted load can have. None of the item `lists` can be a result file in
/// any of them, and neither can the record of one that has a record.
pub(super) fn open_beside<'a>(
    dir: &Path,
    step: &str,
    ids: impl Iterator<Item = &'a String>,
    lists: impl Iterator<Item = (&'a Path, bool)>,
    documents: &[Value],
) -> Result<Vec<(String, PathBuf)>, String> {
    let mut beside: Vec<(String, PathBuf)> = Vec::new();
    for id in ids.filter(|id| *id != step) {
        if beside.iter().all(|(other, _)| other != id) {
            beside.push((id.clone(), artifacts::open_beside(dir, id, documents)?));
        }
    }
    // It is <home>/log/<id>.
    let home = dir.ancestors().nth(2).unwrap_or(dir);
    artifacts::check_outputs(home, lists)?;
    Ok(beside)
}

/// Say how the loads of a step share its operations if their settings do not.
pub(super) fn note_weights(dir: &Path, note: Option<String>) -> Result<(), &'static str> {
    artifacts::log(
        dir,
        "messages.log",
        stages::WEIGHTED,
        note.map(|note| ("INFO", note)),
    )
    .map_err(|_| "cannot write the notes of the step")
}

/// The same before the workers share the objects of the loads.
pub(super) fn explain_weights(kind: StepKind, loads: &[ValidatedLoad]) -> Option<String> {
    if kind != StepKind::Weighted {
        return None;
    }
    let shares = loads.iter().map(|load| {
        let settings = load.stage.expect("one of several loads");
        (settings, None, None, load.limits.concurrency)
    });
    Weights::new(&shares.collect::<Vec<_>>()).note()
}

/// How a step has ended whose loads ended like this. What went wrong in one
/// of them went wrong in the step.
fn together(reports: &[Report]) -> Report {
    let mut all = Report {
        stop: worst(reports.iter().map(|report| report.stop)),
        totals: Default::default(),
        cut: reports.iter().map(|report| report.cut).sum(),
        error: reports.iter().find_map(|report| report.error.clone()),
    };
    for report in reports {
        all.totals.add_assign(report.totals);
    }
    all
}

impl PreparedStep {
    /// Run all loads of a step at the same time. Those in `beside` have IDs of
    /// their own, and so directories.
    pub(super) fn run_several(
        self,
        dir: &Path,
        beside: &[(String, PathBuf)],
        control: Control,
        publish: &Publisher,
        mut share: Option<Share<'_>>,
    ) -> Result<(), String> {
        let cancel = control.cancel;
        let Self {
            id,
            kind,
            mut loads,
            ..
        } = self;
        let mut received = share.as_mut().map(|share| std::mem::take(&mut share.items));
        for (i, load) in loads.iter_mut().enumerate() {
            let file = match &mut received {
                Some(files) => files[i].take(),
                None => (load.output.as_ref())
                    .map(|path| {
                        File::create_new(path).map_err(|_| "cannot create fresh item output")
                    })
                    .transpose()?,
            };
            if let Some(file) = file {
                load.plan.list(file, load.once);
            }
        }
        let paths: Vec<_> = (loads.iter())
            .map(|load| load.target.as_ref().and_then(|target| target.paths.clone()))
            .collect();
        let run = loads[0].redacted.clone();
        let targets = loads.iter_mut().filter_map(|load| load.target.as_mut());
        driver::settle(targets.collect(), dir, &id, &run, cancel)?;
        let clients: Vec<_> = (loads.iter_mut())
            .map(|load| load.target.take().map(driver::Target::connect))
            .collect();
        for (i, (load, client)) in loads.iter().zip(&clients).enumerate() {
            if let Some(client) = client {
                artifacts::note(dir, &load.id, &client.introduction())
                    .map_err(|_| "cannot write the notes of the step")?;
            }
            let hands_over = kind == StepKind::Pipeline && i + 1 < loads.len();
            let (settings, op) = (&load.redacted, load.plan.op);
            driver::note(dir, &load.id, settings, op, kind, hands_over)?;
        }
        let settings: Vec<_> = (loads.iter())
            .map(|load| {
                load.stage
                    .expect("one of several loads")
                    .repeating(load.repeats && !load.random)
            })
            .collect();
        let mut stages = if kind == StepKind::Pipeline {
            Stage::pipeline(&settings)
        } else {
            let weights = Arc::new(weights(&loads));
            note_weights(dir, weights.note().filter(|_| share.is_none()))?;
            Stage::weighted(&weights, loads.len())
        };
        for (stage, load) in stages.iter_mut().zip(&loads) {
            if load.repeats
                && !load.random
                && let Some(rows) = load.plan.items.len()
            {
                stage.repeat(rows);
            }
        }
        let metrics = MetricsConfig::start_loads(loads.iter().map(|load| {
            let PreparedLoad { limits, plan, .. } = load;
            (
                load.metrics.clone(),
                &*load.id,
                plan.op,
                limits.concurrency,
                limits.shards,
            )
        }));
        let parts = loads
            .into_iter()
            .zip(stages)
            .zip(clients)
            .zip(paths)
            .zip(metrics);
        let all = parts.map(|((((mut load, stage), client), paths), metrics)| {
            load.plan.stage = Some(stage);
            Load {
                id: load.id,
                redacted: load.redacted,
                limits: load.limits,
                step: Arc::new(Step {
                    plan: Arc::new(load.plan),
                    client,
                    paths,
                    metrics,
                    byte_limit: load.byte_limit,
                    directory: dir.to_owned(),
                    publish: publish.clone(),
                    progress: None,
                    last_publish: Mutex::new(Instant::now()),
                    kind,
                }),
            }
        });
        let loads = Loads {
            all: all.collect(),
            dir,
            beside,
        };
        let observe = |rows: Rows<'_>| match &share {
            Some(share) => {
                if let Some(cut) = rows.progress() {
                    share.progress.publish(cut);
                }
            }
            None => publish(rows.json()),
        };
        let reports: Result<Vec<_>, _> = loads.run(control, observe).into_iter().collect();
        let mut reports = reports?;
        // The measured time ends before the devices are released.
        loads.rows().finish();
        let plans = loads.all.iter().map(|load| &*load.step.plan);
        let late = driver::files::settle(plans);
        for (load, report) in loads.all.iter().zip(&mut reports) {
            if let Some(paths) = &load.step.paths
                && let Err(reason) = paths.release()
            {
                report.error.get_or_insert(reason);
            }
        }
        if share.is_some() {
            observe(loads.rows());
        }
        let mut flushed = Ok(());
        for load in &loads.all {
            flushed = flushed.and(load.step.plan.conclude());
        }
        let total = together(&reports);
        let finished: Vec<_> = loads
            .all
            .iter()
            .zip(&reports)
            .map(|(load, report)| artifacts::Finished {
                step: &load.step,
                redacted: &load.redacted,
                shards: load.limits.shards,
                report,
            })
            .collect();
        artifacts::finish(dir, &id, &finished, &total, None)
            .map_err(|_| "cannot write terminal evidence")?;
        flushed.map_err(|_| "cannot flush item handoff")?;
        artifacts::note(dir, &id, late.as_slice())
            .map_err(|_| "cannot write the notes of the step")?;
        loads
            .explain(&id, &reports)
            .map_err(|_| "cannot write the notes of the step")?;
        loads
            .write_rows(&id)
            .map_err(|_| "cannot write step results")?;
        if let Some(share) = share {
            loads.rows().export(share.statistics)?;
            artifacts::share_buckets(&loads.rows(), share.buckets);
        } else {
            artifacts::write_buckets(dir, beside, &id, &loads.rows())
                .map_err(|_| "cannot write the notes of the step")?;
        }
        let counted = loads.metrics().map(StepMetrics::totals);
        let reconciled = counted.zip(&reports).all(|((ok, failed, _), report)| {
            let totals = report.totals;
            report.is_reconciled() && (ok, failed) == (totals.accepted, totals.failed)
        });
        let verdict = Verdict {
            cancelled: total.stop == Stop::Cancelled || cancel.load(Relaxed),
            stalled: reports.iter().any(|r| r.stop == Stop::NoByteProgress),
            reconciled,
            succeeded: total.totals.accepted,
            failed: total.totals.failed,
            nothing: total.is_cut_short(),
            lost: (loads.all.iter()).any(|load| load.step.plan.traces.have_lost()),
            error: total.error,
        };
        if verdict.stalled {
            artifacts::complain(dir, NO_PROGRESS)
                .map_err(|_| "cannot write byte progress failure evidence")?;
        }
        let mut row = loads.rows().json();
        set_state(&mut row, verdict.state());
        let paths = loads.all.iter().map(|load| load.step.paths.as_deref());
        counted::add(&mut row, paths.zip(std::iter::repeat(1)));
        publish(row);
        verdict.result()
    }
}

fn weights(loads: &[PreparedLoad]) -> Weights {
    let shares: Vec<_> = loads
        .iter()
        .map(|load| {
            let items = load.plan.items.len();
            let count = if items == Some(0) {
                items
            } else {
                load.limits.count
            };
            let settings = load.stage.expect("one of several loads");
            (settings, count, items, load.limits.concurrency)
        })
        .collect();
    Weights::new(&shares)
}

impl Loads<'_> {
    /// Say what each load got from the one before it, and what went wrong.
    fn explain(&self, id: &str, reports: &[Report]) -> std::io::Result<()> {
        for (i, (load, report)) in self.all.iter().zip(reports).enumerate() {
            let n = i + 1;
            if let Some(given) = load.stage().given() {
                let tried = report.totals.attempted();
                let note = format!(
                    "{id}: load {n} got {given} objects from load {i} and attempted {tried} operations"
                );
                artifacts::log(self.dir, "messages.log", stages::PIPELINE, [("INFO", note)])?;
            }
            if let Some(client) = &load.step.client {
                artifacts::note(self.dir, &load.id, &client.summary())?;
            }
            let notes = load.step.plan.explain(report, load.limits.fail_limit);
            artifacts::note(self.dir, &load.id, &notes)?;
            if let Some(reason) = load.step.plan.first_error() {
                let failed = report.totals.failed;
                let text =
                    format!("Load {n}: {failed} storage operations failed. First error: {reason}");
                artifacts::complain(self.dir, &text)?;
            }
        }
        Ok(())
    }

    /// Each row goes to the directory with its ID.
    fn write_rows(&self, id: &str) -> std::io::Result<()> {
        self.rows().write_periodic(self.dir, self.beside)?;
        let of = |wanted: &str| {
            let loads = self.all.iter().filter(move |load| load.id == wanted);
            Rows::of(loads.map(|load| &load.step.metrics))
        };
        if self.beside.is_empty() {
            return self.rows().write_summary(self.dir, 1);
        }
        of(id).write_summary(self.dir, 1)?;
        self.beside
            .iter()
            .try_for_each(|(id, dir)| of(id).write_summary(dir, 1))
    }
}
