//! Delete what a manifest lists with several workers. Each takes its objects
//! in turn and keeps a journal. The failure budget and the evidence are about
//! all of them, and so are up to the controller.
use super::{Expected, custody::Counts, objects::Objects};
use crate::{
    driver::deletes::{
        Batches, Done, Findings, Outcome, Selection, Settings, Summary, Tally, Times, describe,
        evidence::{self, Part},
        presence::Marks,
        share::Share,
    },
    scenario::deletes::Ending,
};
use serde_json::Value;
use spt_cluster::{LinearPlan, fleet::Sample, inventory::Inventory};
use spt_config::Config;
use spt_core::Stop;
use spt_data::{ItemPlan, Items};
use spt_integrity::Completion;
use std::{
    fs::File,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

const INVALID: &str = "inconsistent worker delete evidence";

/// What a worker has to delete.
struct Given {
    share: Share,
    /// The same list that it gets.
    list: File,
}

/// A delete step as its controller sees it.
pub(super) struct Deletion {
    settings: Settings,
    /// Of a worker, to read the lists in the same way.
    config: Config,
    drain: Duration,
    began: Instant,
    selection: Selection,
    given: Vec<Given>,
    /// Keeps the whole list for the evidence.
    list: Option<Items>,
    selected: Option<Completion>,
    /// More has failed than the step may fail. Later successes do not count.
    exceeded: AtomicBool,
    /// Or so it seems, if a percentage counts.
    suspicion: Mutex<Option<Suspicion>>,
}

/// The last numbers of the workers are not about the same moment. Together
/// they can show a percentage that there never was.
struct Suspicion {
    /// So much had failed for certain.
    refused: u64,
    /// How often each worker had been heard until then.
    heard: Vec<u64>,
}

impl Deletion {
    pub fn new(settings: Settings, config: Config, drain: Duration) -> Self {
        Self {
            settings,
            config,
            drain,
            began: Instant::now(),
            selection: Selection::default(),
            given: Vec::new(),
            list: None,
            selected: None,
            exceeded: AtomicBool::new(false),
            suspicion: Mutex::new(None),
        }
    }

    /// Split the list over the participants of `plan`.
    pub fn scatter(
        &mut self,
        objects: &mut Objects,
        plan: &LinearPlan<'_>,
        cancel: &AtomicBool,
        check: &dyn Fn() -> Result<(), String>,
    ) -> Result<Vec<Inventory>, String> {
        let list = objects.open(&|| cancel.load(Relaxed));
        let list = list.map_err(|reason| match check() {
            Err(stopped) => stopped,
            Ok(()) => reason,
        })?;
        let n = plan.participants().len();
        let (mut next, mut exact) = (0, vec![0; n]);
        let lists = plan.scatter_records(&list, |record| {
            check()?;
            self.selection.add(record);
            exact[next] += u64::from(!record.version.is_empty());
            next = (next + 1) % n;
            Ok(())
        })?;
        let given = lists
            .iter()
            .zip(exact)
            .enumerate()
            .map(|(i, (list, exact))| {
                let share = Share::new(&self.selection, i as u64, n as u64, exact);
                Ok::<_, String>(Given {
                    share,
                    list: list.copy()?,
                })
            });
        self.given = given.collect::<Result<_, _>>()?;
        self.list = Some(list);
        Ok(lists)
    }

    /// Keep the whole list among the results.
    pub fn retain(&mut self, directory: &Path) -> Result<(), String> {
        let list = self.list.take().ok_or("a delete step without a list")?;
        self.selected = Some(list.retain(&directory.join(evidence::SELECTION))?);
        Ok(())
    }

    /// What the workers say while the step runs.
    pub fn live(&self, details: &[Sample]) -> Vec<Done> {
        let all = self.given.iter().zip(details);
        let all = all.filter_map(|(given, details)| {
            let done = given.share.read(details.as_ref()?)?;
            Some(given.share.place(&done, &self.selection))
        });
        all.collect()
    }

    /// Whether more has failed than the step may fail, `elapsed` after its
    /// start, or an answer could not be right. The workers have been `heard` so
    /// often, last with these `details`.
    pub fn is_over(&self, (heard, details): (&[u64], &[Sample]), elapsed: Duration) -> bool {
        let policy = &self.settings.policy;
        let all = self.live(details);
        let tally = Tally::sum(all.iter().map(|done| done.tally)).unwrap_or_default();
        let exceeded = policy.is_exceeded(&tally, Some(elapsed));
        // What has failed stays so, but a percentage can become smaller.
        if !policy.percentage || policy.max_percent == 0. {
            if exceeded {
                self.exceeded.store(true, Relaxed);
            }
            return tally.broken > 0 || self.exceeded.load(Relaxed);
        }
        let mut suspicion = self.suspicion.lock().unwrap();
        let later = |suspicion: &Suspicion| {
            let mut all = self.given.iter().zip(suspicion.heard.iter().zip(heard));
            all.all(|(given, (then, now))| {
                given.share.selection.rows == 0 || *now >= then.saturating_add(2)
            })
        };
        if let Some(Suspicion { refused, .. }) = suspicion.take_if(|s| later(s)) {
            // No more objects had an end then than now.
            let then = Tally {
                refused,
                accepted: (tally.accepted + tally.refused).saturating_sub(refused),
                ..Tally::default()
            };
            if policy.is_exceeded(&then, Some(elapsed)) {
                self.exceeded.store(true, Relaxed);
            }
        }
        if exceeded && suspicion.is_none() {
            *suspicion = Some(Suspicion {
                refused: tally.refused,
                heard: heard.to_vec(),
            });
        }
        tally.broken > 0 || self.exceeded.load(Relaxed)
    }

    /// Whether a worker has no object left. A timed step has failed then, and
    /// the others need not go on.
    pub fn is_dry(&self, details: &[Sample]) -> bool {
        let dry = |(given, details): (&Given, &Sample)| {
            let done = || given.share.read(details.as_ref()?);
            let rows = given.share.selection.rows;
            rows == 0 || done().is_some_and(|done| done.tally.attempted() == rows)
        };
        self.settings.timed && self.given.iter().zip(details).any(dry)
    }

    /// Add the block `delete` to the row of all workers.
    pub fn describe(&self, row: &mut Value, all: &[Done], end: Option<&Summary>) {
        describe(row, &self.settings, &self.selection, all, end);
    }

    /// And to that of the worker on this node alone.
    pub fn describe_entry(&self, row: &mut Value, done: Done) {
        let selection = &self.given[0].share.selection;
        describe(row, &self.settings, selection, &[done], None);
    }

    /// The same once the step has come to its `end`.
    pub fn conclude_entry(&self, row: &mut Value, removed: &Removed, end: &Summary) {
        let selection = &self.given[0].share.selection;
        let own = Summary {
            findings: Findings::of(&removed.marks, self.settings.before),
            lost: 0,
            ..*end
        };
        let done = removed.done.clone();
        describe(row, &self.settings, selection, &[done], Some(&own));
    }

    pub fn entry(&self, details: &[Sample]) -> Option<Done> {
        self.given[0].share.read(details[0].as_ref()?)
    }

    /// Judge the step by what all workers `removed`, as far as they came back,
    /// and write its evidence. Also returns what the metrics say then, for the
    /// step and for this node, and why it has failed.
    pub fn conclude(
        &self,
        (directory, id): (&Path, &str),
        names: &[String],
        removed: &[Option<Removed>],
        cancelled: bool,
    ) -> Result<End, String> {
        let all = names.iter().zip(&self.given).zip(removed);
        let items = all.clone().map(|((_, given), removed)| {
            let rows = given.share.selection.rows;
            if rows == 0 || removed.is_none() {
                return Ok(None);
            }
            let list = given
                .list
                .try_clone()
                .map_err(|_| "cannot read a worker's list")?;
            let plan =
                ItemPlan::from_manifest(self.config.values(), "DELETE", list, rows, &|| false);
            let items = plan.and_then(|plan| plan.open_until(&|| false));
            items.map(Some).map_err(|e| e.to_string())
        });
        let items = items.collect::<Result<Vec<_>, _>>()?;
        let parts = all.zip(&items).map(|(((node, _), removed), items)| {
            let removed = removed.as_ref()?;
            Some(Part {
                node,
                items: items.as_ref(),
                batches: &removed.batches,
                marks: &removed.marks,
                journal: removed.journal.as_ref(),
                tally: removed.tally,
            })
        });
        let parts: Vec<_> = parts.collect();
        // Nothing is known of a lost worker, and so nothing is over for all.
        let done: Vec<_> = (self.given.iter().zip(removed))
            .map(|(given, removed)| match removed {
                Some(removed) => given.share.place(&removed.done, &self.selection),
                None => Done::default(),
            })
            .collect();
        let here = || removed.iter().flatten();
        let ending = Ending {
            directory,
            id,
            settings: &self.settings,
            selected: self
                .selected
                .as_ref()
                .ok_or("a delete step without a list")?,
            rows: self.selection.rows,
            times: Times::longest(done.iter().map(|done| done.times)),
            known: here().count() == removed.len() && here().all(|removed| removed.known),
            cancelled,
            exceeded: self.exceeded.load(Relaxed),
            exhausted: here().any(|removed| removed.exhausted),
            drain: self.drain,
            began: self.began,
            parts: &parts,
        };
        let (summary, error) = ending.conclude()?;
        Ok(End {
            done,
            summary,
            error,
        })
    }
}

pub(super) struct End {
    pub done: Vec<Done>,
    pub summary: Summary,
    pub error: Option<String>,
}

impl End {
    pub fn is_good(&self) -> bool {
        self.summary.outcome != Outcome::Failed && self.error.is_none()
    }
}

/// What a worker did with its objects.
pub(super) struct Removed {
    pub done: Done,
    /// The same by its journal.
    tally: Tally,
    batches: Batches,
    marks: Marks,
    journal: Option<File>,
    /// Its numbers agree.
    known: bool,
    /// It had requested all its objects.
    exhausted: bool,
}

impl Removed {
    /// Of a worker for which no object was left.
    pub fn idle(expected: &Expected<'_>) -> Option<Self> {
        let deletion = expected.deletes?;
        let Settings { before, after, .. } = deletion.settings;
        let batches = Selection::default().batches(deletion.settings.batch);
        Some(Self {
            done: Done {
                times: Times {
                    // It is ready with looks at nothing.
                    looked: [before, after].map(|look| look.then_some(Duration::ZERO)),
                    ..Times::default()
                },
                ..Done::default()
            },
            tally: Tally::default(),
            batches,
            marks: Marks::new(0),
            journal: None,
            known: true,
            exhausted: true,
        })
    }

    /// Check what a worker says with the `counts` of its requests.
    pub fn check(
        expected: &Expected<'_>,
        [journal, looks]: [Option<File>; 2],
        counts: &Counts,
        stop: &Value,
    ) -> Result<Option<Self>, &'static str> {
        let Some(deletion) = expected.deletes else {
            let none = journal.is_none() && looks.is_none();
            return if none { Ok(None) } else { Err(INVALID) };
        };
        let (share, settings) = (&deletion.given[expected.index].share, &deletion.settings);
        let journal = journal.ok_or(INVALID)?;
        let (done, marks) = (share.import(settings, looks.ok_or(INVALID)?)).map_err(|_| INVALID)?;
        let batches = share.selection.batches(settings.batch);
        let tally = evidence::settle(&journal, &batches, settings.batch, &marks);
        let tally = tally.map_err(|_| INVALID)?;
        if expected.withheld && tally != Tally::default() {
            return Err(INVALID);
        }
        let requests = (tally.full, tally.partial + tally.failed, tally.cut);
        Ok(Some(Self {
            known: tally == done.tally
                && requests == (counts.accepted, counts.failed, counts.unresolved),
            done,
            tally,
            batches,
            marks,
            journal: (!expected.withheld).then_some(journal),
            exhausted: stop == Stop::Exhausted.name(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::deletes::presence::{Fate, Phase, Presence};
    use serde_json::json;

    #[test]
    fn all_workers_together_have_one_budget() {
        let config = Config::load().unwrap();
        let mut settings = Settings::simple();
        settings.policy.max_failed = 5;
        let mut step = Deletion::new(settings, config, Duration::ZERO);
        for i in 0..21 {
            step.selection.add(&spt_integrity::Record {
                bucket: if i < 1 { "a" } else { "b" }.into(),
                key: i.to_string(),
                size: 1,
                version: String::new(),
            });
        }
        step.given = (0..2)
            .map(|i| Given {
                share: Share::new(&step.selection, i, 2, 0),
                list: tempfile::tempfile().unwrap(),
            })
            .collect();
        let done = |accepted, refused, broken, buckets| Done {
            tally: Tally {
                full: accepted,
                failed: refused + broken,
                whole: accepted + refused + broken,
                accepted,
                refused,
                broken,
                ..Tally::default()
            },
            times: Times {
                elapsed: Some(Duration::from_secs(2)),
                ..Times::default()
            },
            buckets,
            attempts: 0,
        };
        let sample = |done: &Done| Some(done.encode().into());
        // The second worker has no object of the first bucket.
        let one = done(3, 3, 0, vec![[1, 1, 0], [5, 2, 3]]);
        let two = |refused, broken| {
            let lost = refused + broken;
            done(4, refused, broken, vec![[4 + lost, 4, lost]])
        };
        let over = |last: &Done| {
            let details = [sample(&one), sample(last)];
            assert_eq!(step.live(&details).len(), 2);
            step.is_over((&[1, 1], &details), Duration::from_secs(1))
        };
        assert!(!over(&two(2, 0)) && over(&two(0, 1)));
        assert!(!step.exceeded.load(Relaxed) && over(&two(3, 0)));
        // It stays so, whatever the last requests do.
        assert!(step.exceeded.load(Relaxed) && over(&two(2, 0)));

        let mut row = json!({"timing": {"latency": {}, "duration": {}}});
        let all = step.live(&[sample(&one), sample(&two(2, 0))]);
        step.describe(&mut row, &all, None);
        let objects = &row["delete"]["objects"];
        assert_eq!(
            (&objects["selected"], &objects["attempted"]),
            (&json!(21), &json!(12))
        );
        assert_eq!(
            (&objects["failed"], &objects["per_second"]),
            (&json!(5), &json!(6.0))
        );
        let buckets = row["delete"]["buckets"].as_array().unwrap();
        let attempted: Vec<_> = buckets.iter().map(|b| &b["attempted"]).collect();
        assert_eq!(attempted, [1, 11]);
        let entry = step.entry(&[sample(&one), None]).unwrap();
        step.describe_entry(&mut row, entry);
        assert_eq!(row["delete"]["objects"]["selected"], 11);

        // At the end it also has what was found of its objects, and no others.
        let removed = Removed {
            done: one.clone(),
            tally: one.tally,
            batches: step.given[0].share.selection.batches(1),
            marks: Marks::new(11),
            journal: None,
            known: true,
            exhausted: false,
        };
        let all = Marks::new(21);
        for (marks, row) in [(&removed.marks, 0), (&all, 0), (&all, 1)] {
            marks.settle(row, Fate::Accepted);
            marks.see(row, Phase::After, Presence::Absent);
        }
        let mut end = Summary {
            findings: Findings::of(&all, false),
            outcome: Outcome::WithinBudget,
            began: true,
            reconciled: true,
            wall: Duration::from_secs(3),
            lost: 10,
        };
        step.conclude_entry(&mut row, &removed, &end);
        let verification = &row["delete"]["verification"];
        assert_eq!(verification["verified_absent"], 1);
        assert_eq!(verification["post_verification_skipped"], false);
        assert_eq!(row["delete"]["objects"]["unattempted"], 5);
        // Nobody knows what became of the objects of a lost worker.
        step.describe(&mut row, std::slice::from_ref(&one), Some(&end));
        let delete = &row["delete"];
        assert_eq!(delete["objects"]["unattempted"], 5);
        assert_eq!(delete["completion"]["object_percent"], 100. * 11. / 21.);
        // It has to say that it did nothing if only others miss an object.
        end.began = false;
        step.settings.after = true;
        step.conclude_entry(&mut row, &removed, &end);
        let verification = &row["delete"]["verification"];
        assert_eq!(verification["pre_validation_failures"], 0);
        assert_eq!(verification["post_verification_skipped"], true);

        // The second worker has 10 objects.
        let (some, all) = (sample(&two(2, 0)), sample(&two(6, 0)));
        assert!(!step.is_dry(&[None, all.clone()]));
        step.settings.timed = true;
        assert!(!step.is_dry(&[None, some]) && step.is_dry(&[None, all]));

        // Nothing is known of a worker that has not begun, or talks nonsense.
        let nonsense = Some(vec![1; 9].into());
        assert_eq!(step.live(&[None, nonsense]), []);
        step.exceeded = AtomicBool::new(false);
        let time = Duration::from_secs(1);
        assert!(!step.is_over((&[0, 0], &[None, None]), time));
        // Half of what the first one requested has failed. That is too much
        // only if the second one had not done more at that time.
        step.settings.policy.percentage = true;
        step.settings.policy.max_percent = 40.;
        step.settings.policy.grace = time;
        let none = done(0, 0, 0, vec![[0; 3]]);
        for (heard, last, time, over) in [
            ([7, 0], None, time / 2, false),
            ([8, 0], None, time, false),
            ([9, 1], sample(&none), time, false),
            // It said this later, but may have begun it before.
            ([10, 2], sample(&two(0, 0)), time, false),
            ([11, 3], sample(&none), time, false),
            ([12, u64::MAX], sample(&none), time, false),
            ([13, u64::MAX], sample(&none), time, true),
            ([14, u64::MAX], sample(&two(0, 0)), time, true),
        ] {
            let details = [sample(&one), last];
            assert_eq!(step.is_over((&heard, &details), time), over, "{heard:?}");
        }
        step.given[1].share = Share::new(&Selection::default(), 1, 2, 0);
        assert!(step.is_dry(&[None, None]));
    }
}
