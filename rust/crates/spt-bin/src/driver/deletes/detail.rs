//! The block `delete` in the metrics of a step that deletes, as in v5.
use super::{
    Bucket, Done, MAX_BUCKETS, Outcome, Selection, Settings, Tally, Times,
    presence::{Fate, Marks, Phase, Presence},
};
use serde_json::{Value, json};
use std::time::Duration;

/// The notes about what the numbers mean.
const UNVERIFIED: &str = "Verification disabled; results describe logical DELETE API outcomes, not confirmed object removal.";
const ONLY_AFTER: &str = "Post-run absence does not prove this run removed a previously existing object because pre-validation was disabled.";
const SKIPPED: &str = "Post-verification was skipped because strict pre-validation failed before timed DELETE admission.";
const VERIFIED: &str = "Full inventory validation and verification classifications are reported.";

/// The place of all buckets that have none of their own.
const OTHER: &str = "__other__";

/// What the looks before and after the deletes found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Findings {
    /// Objects that were not there before.
    pub missing: u64,
    /// By [Fate] and [Presence] after the deletes.
    after: [[u64; 4]; 4],
}

impl Findings {
    pub fn of(marks: &Marks, before: bool) -> Self {
        Self {
            missing: if before {
                let found = marks.found(Phase::Before, Presence::Present);
                marks.len() - found
            } else {
                0
            },
            after: marks.outcomes(),
        }
    }

    /// Of all engines of a step.
    pub fn sum(all: impl IntoIterator<Item = Self>) -> Self {
        all.into_iter().fold(Self::default(), |mut sum, other| {
            sum.missing += other.missing;
            for (sum, other) in sum.after.iter_mut().zip(&other.after) {
                (0..4).for_each(|i| sum[i] += other[i]);
            }
            sum
        })
    }

    fn after(&self, fate: Fate, presence: Presence) -> u64 {
        self.after[fate as usize][presence as usize]
    }

    fn found(&self, presence: Presence) -> u64 {
        self.after
            .iter()
            .map(|found| found[presence as usize])
            .sum()
    }

    /// Objects that the service said are gone, and a later look found.
    pub fn kept(&self) -> u64 {
        self.after(Fate::Accepted, Presence::Present)
    }

    /// Those, and the ones that nobody has confirmed to be gone.
    fn wrong(&self) -> u64 {
        self.kept() + self.after(Fate::Accepted, Presence::Unresolved)
    }

    /// Requested objects without a clear answer.
    fn unclear(&self) -> u64 {
        self.found(Presence::Unresolved) - self.after(Fate::Unattempted, Presence::Unresolved)
    }

    pub fn is_good(&self) -> bool {
        self.missing + self.wrong() + self.unclear() == 0
    }
}

/// How the step ended.
pub(crate) struct Summary {
    pub findings: Findings,
    pub outcome: Outcome,
    /// No object of the step was missing, so that it could begin.
    pub began: bool,
    pub reconciled: bool,
    /// Since everything began that belongs to this delete.
    pub wall: Duration,
    /// So many objects had an engine that is lost. They have no outcome.
    pub lost: u64,
}

/// Add the block to a row with the other metrics. All `engines` of the step
/// have the buckets in the order of its `selection`. At the `end` its summary
/// says more.
pub(crate) fn describe(
    row: &mut Value,
    s: &Settings,
    selection: &Selection,
    engines: &[Done],
    end: Option<&Summary>,
) {
    let tally = Tally::sum(engines.iter().map(|done| done.tally)).unwrap_or_default();
    // A step that could not begin took no time.
    let times = Times::longest(engines.iter().map(|done| done.times));
    let [scheduled, drain] =
        [times.scheduled, times.drain].map(|time| time.or(end.map(|_| Duration::ZERO)));
    let seconds = |time: Option<Duration>| time.map(|time| time.as_secs_f64());
    let [before, after] = times.looked;
    let rate = |count: fn(&Tally) -> u64| -> f64 {
        let rates = engines.iter().map(|done| {
            let time = done.times.scheduled.or(done.times.elapsed);
            match time.filter(|time| !time.is_zero()) {
                Some(time) => count(&done.tally) as f64 / time.as_secs_f64(),
                None => 0.,
            }
        });
        rates.sum()
    };
    let part = |n: u64, all: u64| if all == 0 { 0. } else { n as f64 / all as f64 };
    let (selected, attempted) = (selection.rows, tally.attempted());
    let (requests, reconciled) = (tally.requests(), end.is_some_and(|end| end.reconciled));
    let known = selected - end.map_or(0, |end| end.lost);
    let findings = end.map_or_else(Findings::default, |end| end.findings);
    let skipped = s.after && end.is_some_and(|end| !end.began);
    let outcome = end.map(|end| end.outcome);
    let removed = outcome == Some(Outcome::Clean)
        && before.and(after).is_some()
        && findings.is_good()
        && tally.accepted == selected;
    let notice = match (s.before, s.after) {
        (false, false) => UNVERIFIED,
        _ if skipped => SKIPPED,
        (false, true) => ONLY_AFTER,
        _ => VERIFIED,
    };
    let policy = &s.policy;
    row["delete_detail_expected"] = json!(true);
    row["delete"] = json!({
        "units": {
            "requests": "logical_api_requests", "objects": "object_identities",
            "batches": "logical_api_requests",
        },
        "requests": {
            "attempted": requests, "full_success": tally.full, "partial": tally.partial,
            "failed": tally.failed, "unresolved": tally.cut, "per_second": rate(Tally::requests),
        },
        "objects": {
            "selected": selected, "attempted": attempted, "accepted": tally.accepted,
            "failed": tally.refused + tally.broken, "unattempted": known - attempted,
            "unresolved": tally.unresolved, "per_second": rate(Tally::attempted),
        },
        "batches": {
            "configured_size": s.batch, "actual_request_count": requests,
            "actual_object_count": attempted, "mean_objects_per_request": part(attempted, requests),
            "full_batch_count": tally.whole, "partial_batch_count": requests - tally.whole,
            "full_batch_percent": part(tally.whole * 100, requests),
        },
        "completion": {
            "request_percent": if requests > 0 || reconciled { 100. } else { 0. },
            "object_percent": part(known * 100, selected),
            "terminal_reconciled": reconciled,
        },
        "versions": {
            "current_key": selected - selection.exact, "exact_version": selection.exact,
        },
        "buckets": bucket_rows(selection, engines),
        "phases": {
            "seed": seconds(s.seed), "discovery": seconds(s.discovery),
            "pre_validation": seconds(before), "scheduled_delete_seconds": seconds(scheduled),
            "drain_seconds": seconds(drain), "post_verification": seconds(after),
            "cleanup": null, "total_wall_seconds": seconds(end.map(|end| end.wall)),
        },
        "identity": {
            "mode": s.mode(), "configured_batch_size": s.batch, "selection_order": "canonical",
        },
        "failure_policy": {
            "mode": if policy.percentage { "percentage" } else { "fixed" },
            "outcome": outcome.map_or("running", Outcome::name),
            "max_failed_objects": policy.max_failed, "max_failure_percent": policy.max_percent,
            "grace_seconds": policy.grace.as_secs(), "operational_failed_objects": tally.refused,
            "excluded_failed_objects": tally.broken, "observed_failure_percent": tally.percent(),
        },
        "timing": {
            "latency_definition": "first_request_byte_sent_to_first_response_byte_received",
            "duration_definition": "request_formulation_to_last_response_byte_received",
            "latency": row["timing"]["latency"], "duration": row["timing"]["duration"],
            "object_latency": null,
        },
        "performance": {
            "object_size": "not_applicable", "data_moved": "not_applicable",
            "bandwidth": "not_applicable", "ttfb": "not_applicable",
        },
        "outcome_terminology": "accepted",
        "terminal_reconciled": reconciled,
    });
    // One literal with all of it is too much for the macro.
    row["delete"]["verification"] = json!({
        "enabled": s.before || s.after,
        "pre_validation_enabled": s.before, "post_verification_enabled": s.after,
        "pre_validation_complete": before.is_some(), "post_verification_complete": after.is_some(),
        "post_verification_skipped": skipped, "timeout_seconds": s.timeout.as_secs_f64(),
        "pre_validation_failures": findings.missing,
        "verified_absent": findings.found(Presence::Absent),
        "still_present": findings.found(Presence::Present),
        "unresolved": findings.found(Presence::Unresolved),
        "correctness_failures": findings.wrong(), "inconclusive_failures": findings.unclear(),
        "residual": findings.found(Presence::Present) + findings.found(Presence::Unresolved),
        "removal_confirmed": removed, "notice": notice,
    });
    let verification = &mut row["delete"]["verification"];
    for (name, fate) in [
        ("accepted", Fate::Accepted),
        ("failed", Fate::Failed),
        ("operational_unresolved", Fate::Unresolved),
        ("unattempted", Fate::Unattempted),
    ] {
        for (found, presence) in [
            ("absent", Presence::Absent),
            ("present", Presence::Present),
            ("unresolved", Presence::Unresolved),
        ] {
            verification[format!("{name}_{found}")] = json!(findings.after(fate, presence));
        }
    }
}

fn bucket_rows(selection: &Selection, engines: &[Done]) -> Vec<Value> {
    let mut buckets = vec![Bucket::default(); selection.places()];
    for done in engines {
        for (sum, bucket) in buckets.iter_mut().zip(&done.buckets) {
            (0..3).for_each(|i| sum[i] += bucket[i]);
        }
    }
    let (named, others) = (selection.runs).split_at(selection.runs.len().min(MAX_BUCKETS));
    let named = named.iter().map(|run| (run.bucket.as_str(), run.rows));
    let others = (!others.is_empty()).then(|| (OTHER, others.iter().map(|run| run.rows).sum()));
    let rows = named.chain(others).zip(buckets);
    rows.map(|((bucket, selected), [attempted, accepted, failed])| {
        json!({"bucket": bucket, "selected": selected, "attempted": attempted,
                "accepted": accepted, "failed": failed})
    })
    .collect()
}

impl Settings {
    /// The only row of `delete.metrics.total.csv`.
    pub fn totals_row(&self, tally: &Tally, selected: u64, reconciled: bool) -> String {
        let (requests, attempted) = (tally.requests(), tally.attempted());
        format!(
            "1,logical_api_requests,object_identities,logical_api_requests,{},{},canonical,{requests},{},{},{},{},{selected},{attempted},{},{},{},{},{requests},{attempted},{},{},{reconciled}\n",
            self.mode(),
            self.batch,
            tally.full,
            tally.partial,
            tally.failed,
            tally.cut,
            tally.accepted,
            tally.refused + tally.broken,
            selected - attempted,
            tally.unresolved,
            tally.whole,
            requests - tally.whole,
        )
    }
}
