//! `range.read.csv`, which has a row for each load that reads ranges.
use super::{Counts, Failures, Policy};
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
    /// Whether they belong to reads of `length` bytes that ended like this.
    pub fn match_reads(&self, totals: &CustodyTotals, length: u64) -> bool {
        let Self {
            reads, attempts, ..
        } = self;
        let failed = reads.sum().and_then(|n| n.checked_add(self.refused));
        // Without a connection, nothing is sent. Every other failure is one of
        // the last request or of one before it.
        let answered = attempts.http.checked_add(attempts.invalid);
        let answered = answered.and_then(|n| n.checked_add(totals.accepted));
        let tried = attempts.sum();
        let most = tried
            .and_then(|n| n.checked_add(totals.accepted))
            .and_then(|n| n.checked_add(totals.unresolved));
        failed == Some(totals.failed)
            && totals.accepted.checked_mul(length) == Some(self.bytes)
            && reads.http <= attempts.http
            && reads.invalid <= attempts.invalid
            && reads.transport <= attempts.transport
            && answered.is_some_and(|least| least <= self.requests)
            && most.is_some_and(|most| self.requests <= most)
            && (tried != Some(0) || self.wasted == 0)
            && (totals.unresolved > 0 || self.unresolved == 0)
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
        let (counts, totals) = sample();
        assert!(counts.match_reads(&totals, 100));
        assert!(!counts.match_reads(&totals, 99));
        assert!(Counts::default().match_reads(&Default::default(), 100));
        let changes: [fn(&mut Counts); 8] = [
            |c| c.bytes += 1,
            |c| c.refused = 0,
            |c| c.reads.http = 4,
            |c| c.reads.transport = u64::MAX,
            |c| c.attempts.invalid = 0,
            |c| c.attempts.transport = u64::MAX,
            |c| c.requests = 8,
            |c| c.requests = 15,
        ];
        for (i, change) in changes.into_iter().enumerate() {
            let mut wrong = counts;
            change(&mut wrong);
            assert!(!wrong.match_reads(&totals, 100), "{i}");
        }
        // A read that fails without a request has neither.
        let refused = Counts {
            refused: 1,
            ..Default::default()
        };
        let totals = CustodyTotals {
            selected: 1,
            failed: 1,
            ..Default::default()
        };
        assert!(refused.match_reads(&totals, 100));
        for (requests, wasted) in [(1, 0), (0, 1)] {
            let wrong = Counts {
                requests,
                wasted,
                ..refused
            };
            assert!(!wrong.match_reads(&totals, 100));
        }
        let (counts, totals) = sample();
        let settled = CustodyTotals {
            unattempted: 3,
            unresolved: 0,
            ..totals
        };
        assert!(!counts.match_reads(&settled, 100));
    }
}
