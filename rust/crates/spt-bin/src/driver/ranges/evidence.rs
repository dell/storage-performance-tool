//! `range.read.csv`, which has a row for each load that reads ranges.
use super::{Counts, Failures, Policy, Settings};
use spt_engine::CustodyTotals;

pub(crate) const HEADER: &str = "schema_version,engine_run_id,step_id,worker_id,context_index,terminal,mode,size,fixed_offset_present,fixed_offset,alignment,selected,accepted,failed,unattempted,unresolved,terminal_results,generator_buffered,driver_queued,in_flight,attempted,requests_sent,successful_bytes,local_selection_errors,http_failures,response_validation_failures,transport_failures,http_attempt_failures,response_validation_attempt_failures,transport_attempt_failures,failed_received_bytes,unresolved_received_bytes,overflow";

/// The first column with a number of [Counts].
const COUNTS: usize = 21;

/// Which load of which step a row is about.
pub(crate) struct Place<'a> {
    pub run: i64,
    pub step: &'a str,
    pub worker: usize,
    /// Of the load in its step.
    pub context: usize,
}

impl Counts {
    /// Whether reads with these `settings` that ended like this can have them.
    pub fn match_reads(&self, totals: &CustodyTotals, settings: &Settings) -> bool {
        let Self {
            reads, attempts, ..
        } = self;
        let (Some(failed), Some(tries)) = (reads.sum(), attempts.sum()) else {
            return false;
        };
        let (accepted, unresolved) = (totals.accepted, totals.unresolved);
        // None of the sums below is larger.
        let ended = accepted.checked_add(unresolved);
        if ended.and_then(|n| n.checked_add(tries)).is_none() {
            return false;
        }
        // Each of these had a request. One without an answer may have had
        // none, because there was no connection.
        let answered = accepted + attempts.http + attempts.invalid;
        let Some(other) = self.requests.checked_sub(answered) else {
            return false;
        };
        // An answer with an error is not read any further.
        let lost = self.wasted > 0 && attempts.invalid == 0;
        // On a bound path, a read can lose its connection before it starts.
        // These are the failures that reads which did start must have had.
        let started = (other.saturating_sub(unresolved))
            .max(reads.transport)
            .max(u64::from(lost));
        let unsent = attempts.transport.saturating_sub(started);
        // Every read can have failed so often before its last request.
        let most = u64::from(settings.retries)
            .saturating_mul(failed.saturating_add(accepted + unresolved))
            .saturating_add(failed)
            .saturating_add(unsent.min(totals.unattempted));
        let open = self.unresolved > 0;
        failed.checked_add(self.refused) == Some(totals.failed)
            && accepted.checked_mul(settings.policy.length()) == Some(self.bytes)
            && reads.http <= attempts.http
            // The same request would have the same answer.
            && reads.invalid == attempts.invalid
            && reads.transport <= attempts.transport
            && tries <= most
            && other <= attempts.transport + unresolved
            && u64::from(lost) + u64::from(open) <= other
            && (!lost || attempts.transport > 0)
            && (!open || unresolved > 0)
    }

    fn cells(&self) -> [u64; 11] {
        [
            self.requests,
            self.bytes,
            self.refused,
            self.reads.http,
            self.reads.invalid,
            self.reads.transport,
            self.attempts.http,
            self.attempts.invalid,
            self.attempts.transport,
            self.wasted,
            self.unresolved,
        ]
    }

    /// What a row says. The caller compares it with the rest of the row.
    pub fn of_row(row: &str) -> Option<Self> {
        let mut cells = row.split(',').skip(COUNTS).map(str::parse);
        let mut next = || cells.next()?.ok();
        Some(Self {
            requests: next()?,
            bytes: next()?,
            refused: next()?,
            reads: Failures {
                http: next()?,
                invalid: next()?,
                transport: next()?,
            },
            attempts: Failures {
                http: next()?,
                invalid: next()?,
                transport: next()?,
            },
            wasted: next()?,
            unresolved: next()?,
        })
    }

    pub fn row(
        &self,
        place: &Place<'_>,
        policy: &Policy,
        totals: &CustodyTotals,
        terminal: bool,
    ) -> String {
        let Place {
            run,
            step,
            worker,
            context,
        } = place;
        let c = totals;
        let (mode, offset) = match policy.offset() {
            Some(offset) => ("fixed", offset.to_string()),
            None => ("random", String::new()),
        };
        let fixed = policy.offset().is_some();
        let (length, align) = (policy.length(), policy.alignment());
        let logical = [
            c.selected,
            c.accepted,
            c.failed,
            c.unattempted,
            c.unresolved,
            c.accepted + c.failed,
            0,
            0,
            c.in_custody,
            c.attempted(),
        ];
        let counts = logical.into_iter().chain(self.cells());
        let counts: Vec<_> = counts.map(|n| n.to_string()).collect();
        format!(
            "1,{run},{step},{worker},{context},{terminal},{mode},{length},{fixed},{offset},{align},{},false\n",
            counts.join(",")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLACE: Place<'_> = Place {
        run: 7,
        step: "parts",
        worker: 2,
        context: 1,
    };

    fn sample() -> (Counts, CustodyTotals) {
        let counts = Counts {
            requests: 12,
            bytes: 500,
            refused: 1,
            reads: Failures {
                http: 1,
                invalid: 1,
                transport: 1,
            },
            attempts: Failures {
                http: 3,
                invalid: 1,
                transport: 4,
            },
            wasted: 33,
            unresolved: 9,
        };
        let totals = CustodyTotals {
            selected: 12,
            accepted: 5,
            failed: 4,
            unattempted: 2,
            unresolved: 1,
            ..Default::default()
        };
        (counts, totals)
    }

    #[test]
    fn a_row_has_the_columns_of_v5() {
        let (counts, totals) = sample();
        let fixed = Policy::new(100, Some(0), 10).unwrap();
        let row = counts.row(&PLACE, &fixed, &totals, false);
        assert_eq!(
            row,
            "1,7,parts,2,1,false,fixed,100,true,0,10,12,5,4,2,1,9,0,0,0,10,12,500,1,1,1,1,3,1,4,33,9,false\n"
        );
        let names: Vec<_> = HEADER.split(',').collect();
        assert_eq!(row.trim_end().split(',').count(), names.len());
        assert_eq!(names[COUNTS], "requests_sent");
        assert_eq!(Counts::of_row(row.trim_end()), Some(counts));
        let random = Policy::new(100, None, 1).unwrap();
        let row = counts.row(&PLACE, &random, &totals, true);
        assert!(row.contains(",true,random,100,false,,1,12,"), "{row}");
        assert_eq!(Counts::of_row(row.trim_end()), Some(counts));
        assert_eq!(Counts::of_row("1,7"), None);
    }

    #[test]
    fn the_numbers_have_to_belong_to_the_reads() {
        let settings = |length, retries| Settings {
            policy: Policy::new(length, None, 1).unwrap(),
            retries,
        };
        let twice = settings(100, 2);
        let (counts, totals) = sample();
        assert!(counts.match_reads(&totals, &twice));
        assert!(!counts.match_reads(&totals, &settings(99, 2)));
        // Eight failures of at most nine reads, and two without a request.
        assert!(counts.match_reads(&totals, &settings(100, 1)));
        assert!(!counts.match_reads(&totals, &settings(100, 0)));
        assert!(Counts::default().match_reads(&Default::default(), &twice));
        let changes: [fn(&mut Counts); 9] = [
            |c| c.bytes += 1,
            |c| c.refused = 0,
            |c| c.reads.http = 4,
            |c| c.reads.transport = u64::MAX,
            |c| c.attempts.invalid = 0,
            |c| c.attempts.invalid = 2,
            |c| c.attempts.transport = u64::MAX,
            |c| c.requests = 8,
            |c| c.requests = 15,
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let mut wrong = counts;
            change(&mut wrong);
            assert!(!wrong.match_reads(&totals, &twice), "{i}");
        }
        let (counts, totals) = sample();
        let settled = CustodyTotals {
            unattempted: 3,
            unresolved: 0,
            ..totals
        };
        assert!(!counts.match_reads(&settled, &twice));
    }

    #[test]
    fn one_read_has_only_what_its_requests_can_give() {
        let ended = |accepted, failed, unresolved| CustodyTotals {
            selected: accepted + failed + unresolved,
            accepted,
            failed,
            unresolved,
            ..Default::default()
        };
        let policy = Policy::new(100, None, 1).unwrap();
        let fits_with = |retries, totals: CustodyTotals, requests, change: fn(&mut Counts)| {
            let mut counts = Counts {
                requests,
                bytes: 100 * totals.accepted,
                ..Default::default()
            };
            change(&mut counts);
            let settings = Settings { policy, retries };
            counts.match_reads(&totals, &settings)
        };
        let fits = |totals, requests, change| fits_with(1, totals, requests, change);
        let (good, bad, open) = (ended(1, 0, 0), ended(0, 1, 0), ended(0, 0, 1));
        // An answer with an error has no payload of a read.
        assert!(!fits(bad, 1, |c| {
            (c.reads.http, c.attempts.http, c.wasted) = (1, 1, 7);
        }));
        // What never started explains only what was never sent.
        let idle = CustodyTotals {
            selected: 3,
            unattempted: 2,
            ..good
        };
        assert!(fits(idle, 2, |c| c.attempts.transport = 3));
        assert!(!fits(idle, 2, |c| c.attempts.transport = 4));
        assert!(!fits(idle, 3, |c| c.attempts.http = 2));
        assert!(!fits(idle, 3, |c| c.attempts.transport = 2));
        // The failure that ended a read explains nothing else.
        let one_of_each = CustodyTotals {
            failed: 1,
            unattempted: 1,
            ..idle
        };
        let only_read: fn(&mut Counts) = |c| (c.reads.transport, c.attempts.transport) = (1, 1);
        assert!(fits_with(0, one_of_each, 1, only_read));
        assert!(!fits_with(0, one_of_each, 2, |c| {
            (c.reads.transport, c.attempts.transport, c.attempts.http) = (1, 1, 1);
        }));
        let waiting = CustodyTotals {
            selected: 2,
            unattempted: 1,
            ..open
        };
        let cut: fn(&mut Counts) = |c| (c.attempts.transport, c.wasted) = (1, 7);
        assert!(fits_with(1, waiting, 1, cut) && !fits_with(0, waiting, 1, cut));
        // Another request follows only on what may pass.
        assert!(fits(good, 2, |c| c.attempts.http = 1));
        assert!(!fits(good, 2, |c| c.attempts.invalid = 1));
        assert!(!fits(good, 3, |c| c.attempts.http = 2));
        // Without an object there is no request.
        assert!(fits(bad, 0, |c| c.refused = 1));
        assert!(!fits(bad, 1, |c| c.refused = 1));
        assert!(!fits(bad, 0, |c| (c.refused, c.wasted) = (1, 1)));
        assert!(!fits(bad, 1, |c| (c.refused, c.attempts.http) = (1, 1)));
        // No payload comes without a request.
        let lost = |c: &mut Counts| {
            (c.reads.transport, c.attempts.transport, c.wasted) = (1, 1, 7);
        };
        assert!(fits(bad, 1, lost));
        assert!(!fits(bad, 0, lost));
        assert!(fits(open, 1, |c| c.unresolved = 5));
        assert!(!fits(open, 0, |c| c.unresolved = 5));
        assert!(!fits(good, 2, |c| c.unresolved = 5));
        assert!(!fits(open, 1, |c| {
            (c.attempts.transport, c.wasted, c.unresolved) = (1, 7, 5);
        }));
    }
}
