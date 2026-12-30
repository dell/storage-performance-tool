//! The CSV files that explain a verification: one row per failed object, and
//! one row of hashing work per node and phase.
use crate::{ALGORITHM, Error, Reader, metadata::Reason, write_record};
use std::io::{self, Read, Write};

pub const FAILURES: &str = "integrity.failures.csv";
pub const PERFORMANCE: &str = "integrity.performance.csv";
pub const FAILURES_HEADER: [&str; 16] = [
    "timestamp",
    "node",
    "step",
    "driver",
    "key",
    "requested_version_id",
    "returned_version_id",
    "request_id",
    "reason",
    "algorithm",
    "expected_digest",
    "actual_digest",
    "expected_size",
    "actual_size",
    "first_mismatch_offset",
    "attempt",
];
pub const PERFORMANCE_HEADER: [&str; 11] = [
    "node",
    "step",
    "driver",
    "phase",
    "algorithm",
    "objects",
    "bytes",
    "hash_worker_seconds",
    "mean_worker_hash_mib_per_second",
    "time_to_first_request_seconds",
    "additional_payload_passes",
];

/// Start one of these files.
pub fn write_header(out: &mut impl Write, header: &[&str]) -> io::Result<()> {
    let mut row = Vec::new();
    write_record(&mut row, header.iter().copied());
    out.write_all(&row)
}

/// Visit the rows after a checked header and return their number.
fn rows<R: Read>(
    file: &'static str,
    input: R,
    header: &[&str],
    mut visit: impl FnMut(&[&str]) -> Result<(), String>,
) -> Result<u64, Error> {
    let mut reader = Reader::new(input);
    if !reader.read()?.is_some_and(|fields| fields.equal(header)) {
        return Err(Error::invalid(format!("{file} has another header")));
    }
    let mut count = 0;
    loop {
        let Some(fields) = reader.read()? else {
            return Ok(count);
        };
        let fields: Vec<_> = fields.iter().collect();
        count += 1;
        let fail = |reason: &str| Error::invalid(format!("{file} row {count} {reason}"));
        if fields.len() != header.len() {
            return Err(fail("has the wrong number of fields"));
        }
        visit(&fields).map_err(|reason| fail(&reason))?;
    }
}

/// Visit every failed object. The fields are those of `FAILURES_HEADER`.
pub fn read_failures(
    input: impl Read,
    mut visit: impl FnMut(&[&str]) -> Result<(), String>,
) -> Result<u64, Error> {
    rows(FAILURES, input, &FAILURES_HEADER, |fields| {
        if !Reason::ALL.iter().any(|r| r.as_str() == fields[8]) {
            return Err("has an unknown reason".into());
        }
        visit(fields)
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    WritePrehash,
    ReadVerify,
}

impl Phase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WritePrehash => "write_prehash",
            Self::ReadVerify => "read_verify",
        }
    }
}

/// Where a row comes from.
#[derive(Clone, Copy)]
pub struct Origin<'a> {
    pub node: &'a str,
    pub step: &'a str,
    pub driver: &'a str,
}

/// The hashing of one node in one phase.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Work {
    pub phase: Phase,
    pub objects: u64,
    pub bytes: u64,
    /// Summed over all workers, so it can exceed the length of the step.
    pub seconds: f64,
    /// From the first hash to the first request. Only for writes.
    pub first_request: Option<f64>,
    /// Hashing of payloads beyond the first pass.
    pub passes: u64,
}

/// MiB per second of one worker, or nothing without any work.
pub fn rate(bytes: u64, seconds: f64) -> Option<f64> {
    (seconds > 0.0).then(|| bytes as f64 / f64::from(1 << 20) / seconds)
}

impl Work {
    pub fn write(&self, out: &mut impl Write, origin: Origin<'_>) -> io::Result<()> {
        let decimal = |n: f64| format!("{n:.9}");
        let mut row = Vec::new();
        write_record(
            &mut row,
            [
                origin.node,
                origin.step,
                origin.driver,
                self.phase.as_str(),
                ALGORITHM,
                &self.objects.to_string(),
                &self.bytes.to_string(),
                &decimal(self.seconds),
                &rate(self.bytes, self.seconds)
                    .map(decimal)
                    .unwrap_or_default(),
                &self.first_request.map(decimal).unwrap_or_default(),
                &self.passes.to_string(),
            ],
        );
        out.write_all(&row)
    }

    fn parse(fields: &[&str], step: &str, phase: Phase) -> Result<Self, String> {
        let count = |i: usize| {
            fields[i]
                .parse::<i64>()
                .ok()
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| format!("has an invalid {}", PERFORMANCE_HEADER[i]))
        };
        let decimal = |i: usize| match fields[i] {
            "" => Ok(None),
            text => text
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite() && *n >= 0.0)
                .map(Some)
                .ok_or_else(|| format!("has an invalid {}", PERFORMANCE_HEADER[i])),
        };
        if fields[0].is_empty() || fields[1] != step || fields[2].is_empty() {
            return Err("belongs to another step".into());
        }
        if fields[3] != phase.as_str() || fields[4] != ALGORITHM {
            return Err("has another phase or algorithm".into());
        }
        let work = Self {
            phase,
            objects: count(5)?,
            bytes: count(6)?,
            seconds: decimal(7)?.ok_or("has no hashing time")?,
            first_request: decimal(9)?,
            passes: count(10)?,
        };
        if work.bytes > 0 && work.seconds == 0.0 {
            return Err("has hashed bytes without any time".into());
        }
        let agrees = match (rate(work.bytes, work.seconds), decimal(8)?) {
            // Nine decimals of the time can be few digits of a small one.
            (Some(rate), Some(stated)) => {
                let digits = 1e-6 + 1e-9 / work.seconds;
                (stated - rate).abs() <= (rate * digits).max(1e-9)
            }
            (rate, stated) => rate.is_none() && stated.is_none(),
        };
        if !agrees {
            return Err("has an inconsistent mean rate".into());
        }
        let delay = work.first_request.is_some();
        match phase {
            Phase::ReadVerify if delay => Err("has a write delay for a read".into()),
            Phase::WritePrehash if !delay && work.objects > 0 => Err("has no write delay".into()),
            _ => Ok(work),
        }
    }
}

/// Visit the row and the work of every node in one phase of `step`.
pub fn read_performance(
    input: impl Read,
    step: &str,
    phase: Phase,
    mut visit: impl FnMut(&[&str], Work) -> Result<(), String>,
) -> Result<u64, Error> {
    let mut seen = Vec::new();
    rows(PERFORMANCE, input, &PERFORMANCE_HEADER, |fields| {
        let work = Work::parse(fields, step, phase)?;
        let node = (fields[0].to_owned(), fields[2].to_owned());
        if seen.contains(&node) {
            return Err("repeats a node".into());
        }
        seen.push(node);
        visit(fields, work)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORIGIN: Origin<'_> = Origin {
        node: "node, 1",
        step: "s",
        driver: "s3",
    };

    fn table(rows: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        write_header(&mut out, &PERFORMANCE_HEADER).unwrap();
        out.extend(rows.concat());
        out
    }

    fn row(work: Work, origin: Origin<'_>) -> Vec<u8> {
        let mut out = Vec::new();
        work.write(&mut out, origin).unwrap();
        out
    }

    #[test]
    fn work_survives_its_own_precision() {
        for (bytes, seconds) in [
            (0, 0.0),
            (1, 3e-9),
            (5, 1.234e-6),
            (1 << 40, 912.123456789012),
        ] {
            for phase in [Phase::WritePrehash, Phase::ReadVerify] {
                let work = Work {
                    phase,
                    objects: 7,
                    bytes,
                    seconds,
                    first_request: (phase == Phase::WritePrehash).then_some(0.25),
                    passes: 1,
                };
                let mut found = Vec::new();
                let text = table(&[row(work, ORIGIN)]);
                let rows = read_performance(&*text, "s", phase, |row, work| {
                    found.push((row[0].to_owned(), work));
                    Ok(())
                });
                assert_eq!(rows.unwrap(), 1, "{bytes} {seconds}");
                let (node, back) = &found[0];
                assert_eq!(node, ORIGIN.node);
                assert!((back.seconds - seconds).abs() <= 1e-9);
                assert_eq!(Work { seconds, ..*back }, work);
            }
        }
    }

    #[test]
    fn contradictory_work_is_refused() {
        let good = "n,s,s3,write_prehash,sha256,2,2097152,1.000000000,2.000000000,0.5,0\n";
        let check = |text: String| {
            let text = table(&[text.into_bytes()]);
            read_performance(&*text, "s", Phase::WritePrehash, |_, _| Ok(()))
                .map_err(|e| e.to_string())
        };
        assert_eq!(check(good.into()), Ok(1));
        assert_eq!(check(good.replace("n,s,s3", "m,s,s3") + good), Ok(2));
        for (old, new) in [
            ("n,s,", "n,other,"),
            ("n,s,", ",s,"),
            ("write_prehash", "read_verify"),
            ("sha256", "md5"),
            (",2,2097152", ",-2,2097152"),
            (",2,2097152", ",2,x"),
            ("1.000000000", "0.000000000"),
            ("1.000000000", "NaN"),
            ("2.000000000", "3.000000000"),
            ("2.000000000", ""),
            (",0.5,", ",,"),
            (",0.5,", ",-1,"),
            (",0\n", "\n"),
        ] {
            let text = good.replacen(old, new, 1);
            assert!(check(text.clone()).is_err(), "{text}");
        }
        assert!(check(good.repeat(2)).unwrap_err().contains("row 2 repeats"));
    }

    #[test]
    fn failures_need_a_known_reason() {
        let mut text = Vec::new();
        write_header(&mut text, &FAILURES_HEADER).unwrap();
        for reason in Reason::ALL {
            let mut row = ["x"; 16];
            row[8] = reason.as_str();
            write_record(&mut text, row);
        }
        let mut keys = 0;
        let count = |text: &[u8], keys: &mut i32| {
            read_failures(text, |fields| {
                assert_eq!(fields[4], "x");
                *keys += 1;
                Ok(())
            })
        };
        assert_eq!(count(&text, &mut keys).unwrap(), 5);
        assert_eq!(keys, 5);
        write_record(&mut text, ["x"; 16]);
        assert!(count(&text, &mut keys).is_err());
        assert!(count(b"timestamp,node\n", &mut keys).is_err());
    }
}
