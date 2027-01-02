//! Check what a worker says about the loads that read ranges.
use super::{Expected, paths::Moved};
use crate::driver::{
    paths::evidence::Requests,
    ranges::{
        Counts,
        evidence::{HEADER, Place},
    },
};
use serde_json::Value;
use std::{fs::File, io::Read};

const INVALID: &str = "inconsistent worker range evidence";

/// The rows of a worker that had nothing to do.
pub(super) fn idle(expected: &Expected<'_>) -> String {
    let loads = expected.loads.iter().enumerate();
    let rows = loads.filter_map(|(context, load)| {
        let place = place(expected, expected.index, context);
        Some(Counts::default().row(&place, &load.range?.policy, &Default::default(), true))
    });
    rows.collect()
}

fn place<'a>(expected: &Expected<'a>, worker: usize, context: usize) -> Place<'a> {
    Place {
        run: expected.run,
        step: expected.id,
        worker,
        context,
    }
}

/// The rows of a worker, which have to agree with its `custody` and with what
/// its loads have `moved`. Also say there how many requests failed.
pub(super) fn check(
    expected: &Expected<'_>,
    file: Option<File>,
    custody: &Value,
    moved: &mut [Moved],
) -> Result<String, &'static str> {
    let mut text = String::new();
    if let Some(file) = file {
        let read = file.take(1 << 20).read_to_string(&mut text);
        read.map_err(|_| INVALID)?;
    }
    let mut rows = String::new();
    let mut lines = text.split_inclusive('\n');
    for (context, (load, moved)) in expected.loads.iter().zip(moved).enumerate() {
        let Some(settings) = &load.range else {
            continue;
        };
        let policy = &settings.policy;
        if rows.is_empty() && lines.next().and_then(|line| line.strip_suffix('\n')) != Some(HEADER)
        {
            return Err(INVALID);
        }
        let line = lines.next().ok_or(INVALID)?;
        let counts = Counts::of_row(line.trim_end()).ok_or(INVALID)?;
        let totals = moved.counts.totals();
        let custody = match expected.loads {
            [_] => custody,
            _ => &custody["loads"][context],
        };
        let terminal = custody["terminally_reconciled"] == true;
        let row = |worker| counts.row(&place(expected, worker, context), policy, &totals, terminal);
        if !counts.match_reads(&totals, settings) || counts.bytes != moved.bytes || line != row(0) {
            return Err(INVALID);
        }
        moved.requests = counts.attempts.sum().map(Requests::Repeated);
        rows += &row(expected.index);
    }
    // Nothing else can be in the file.
    if lines.next().is_some() {
        return Err(INVALID);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::{
        super::{Load, custody},
        *,
    };
    use crate::driver::ranges::{Failures, Settings};
    use serde_json::json;
    use spt_core::{OpType, range::Policy};
    use std::io::{Seek, Write};

    fn load(range: Option<u64>) -> Load {
        Load {
            id: "read".into(),
            op: OpType::Read,
            ops: vec![OpType::Read],
            concurrency: 1,
            output: None,
            repeats: false,
            once: false,
            leaves: false,
            endless: false,
            splits: false,
            cells: false,
            retries: false,
            names: Vec::new(),
            disabled: false,
            range: range.map(|length| Settings {
                policy: Policy::new(length, None, 1).unwrap(),
                retries: 2,
            }),
            paths: (0..4).map(|_| None).collect(),
        }
    }

    #[test]
    fn rows_have_to_agree_with_the_other_evidence() {
        let loads = [load(Some(8)), load(None), load(Some(3))];
        let build = crate::build();
        let expected = Expected {
            index: 3,
            run: 7,
            id: "parts",
            loads: &loads,
            build: &build,
            idle: false,
            integrity: None,
            deletes: None,
            withheld: false,
        };
        let moved = |accepted, failed, bytes| Moved {
            counts: custody::Counts {
                selected: accepted + failed,
                accepted,
                failed,
                ..Default::default()
            },
            bytes,
            payloads: accepted,
            requests: None,
        };
        let all = [moved(2, 1, 16), moved(5, 0, 9), moved(0, 0, 0)];
        let first = Counts {
            requests: 5,
            bytes: 16,
            reads: Failures {
                http: 1,
                ..Default::default()
            },
            attempts: Failures {
                http: 3,
                ..Default::default()
            },
            ..Default::default()
        };
        let done = json!({"terminally_reconciled":true});
        let custody = json!({"loads":[done, done, done]});
        let row = |context: usize, counts: Counts| {
            let totals = all[context].counts.totals();
            let place = place(&expected, 0, context);
            counts.row(&place, &loads[context].range.unwrap().policy, &totals, true)
        };
        let (one, other) = (row(0, first), row(2, Counts::default()));
        let verify = |text: &str, moved: &mut [Moved]| {
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(text.as_bytes()).unwrap();
            file.rewind().unwrap();
            check(&expected, Some(file), &custody, moved)
        };
        let data = format!("{HEADER}\n{one}{other}");
        let mut checked = all.clone();
        let rows = verify(&data, &mut checked).unwrap();
        assert_eq!(
            rows,
            format!("{one}{other}").replace("parts,0,", "parts,3,")
        );
        assert_eq!(
            checked.map(|moved| moved.requests),
            [
                Some(Requests::Repeated(3)),
                None,
                Some(Requests::Repeated(0))
            ]
        );
        for bad in [
            format!("{HEADER}\n{one}"),
            format!("{HEADER}\n{other}{one}"),
            format!("{data}{other}"),
            format!("{one}{other}"),
            data.replace("parts,0,", "parts,3,"),
            data.replace(",random,8,", ",random,9,"),
            data.replace(",true,random", ",false,random"),
            data.replace(",3,0,0,0,0,false", ",0,0,0,0,0,false"),
            String::new(),
        ] {
            assert!(verify(&bad, &mut all.clone()).is_err(), "{bad}");
        }
        assert!(check(&expected, None, &custody, &mut all.clone()).is_err());
        let mut other = all.clone();
        other[0].bytes = 17;
        assert!(verify(&data, &mut other).is_err());
        // Without such a load, there is no file.
        let none = Expected {
            loads: &loads[1..2],
            ..expected
        };
        assert_eq!(
            check(&none, None, &done, &mut all[1..2].to_vec()),
            Ok(String::new())
        );
        assert_eq!(idle(&none), "");
    }
}
