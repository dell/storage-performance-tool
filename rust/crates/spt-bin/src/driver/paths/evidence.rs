use super::*;
use spt_engine::CustodyTotals;
use std::io::{self, Write};
use std::path::Path;

pub(crate) const HEADER: &str = "schema_version,engine_run_id,step_id,worker_id,context_index,row,interface,ipv4,rdma_device,rdma_port,gid_index,numa_node,shared_port,permit_share,endpoint,endpoint_ip,endpoint_port,attempts,succeeded,failed,interrupted,unresolved,bytes,complete,missing_contexts,rdma_succeeded,http_succeeded,pool_created,pool_hits,pool_exhausted,pool_unpooled,pool_prewarmed";

#[derive(Default)]
pub(super) struct Counts {
    pub succeeded: u64,
    pub failed: u64,
    pub interrupted: u64,
    pub unresolved: u64,
    pub bytes: u64,
    pub over_rdma: u64,
    pub over_http: u64,
}

impl Counts {
    pub(super) fn add(&mut self, other: &Self) {
        self.succeeded += other.succeeded;
        self.failed += other.failed;
        self.interrupted += other.interrupted;
        self.unresolved += other.unresolved;
        self.bytes += other.bytes;
        self.over_rdma += other.over_rdma;
        self.over_http += other.over_http;
    }

    fn attempts(&self) -> u64 {
        self.succeeded + self.failed + self.interrupted + self.unresolved
    }

    fn matches(&self, end: &End<'_>) -> bool {
        let sums = [
            self.succeeded,
            self.failed,
            self.interrupted,
            self.unresolved,
        ];
        agree(sums, &end.report.totals, end.requests)
            && self.bytes == end.bytes
            && self.over_rdma + self.over_http <= self.succeeded
    }
}

/// The requests of a load, if its operations can have more than one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Requests {
    /// The last one of an operation decides about it. As many have failed.
    Repeated(u64),
    /// Likewise, and they can use RDMA. Each operation that has failed had one.
    Retried(u64),
    /// Each operation has one over HTTP, except some that failed before. So
    /// many have failed.
    Single(u64),
    /// For the parts of objects, and others.
    Parts(split::Requests),
}

impl Requests {
    /// RDMA moves whole objects, or parts that are objects to it.
    pub(crate) fn need_http(self) -> bool {
        matches!(self, Self::Repeated(_) | Self::Single(_))
    }
}

/// Whether the requests on the paths of a load belong to its operations. Of
/// these, some have succeeded, some have failed, some were interrupted before
/// they went out, and the last ones have no answer.
pub(crate) fn agree(
    [succeeded, failed, interrupted, unresolved]: [u64; 4],
    c: &CustodyTotals,
    requests: Option<Requests>,
) -> bool {
    let unfinished = unresolved.saturating_add(interrupted);
    let left = c.unresolved.saturating_add(c.unattempted);
    match requests {
        // A queued generation can be stopped before the prepare future's
        // first poll. It has no NIC permit and therefore no Request Attempt.
        None => {
            (succeeded, failed, unresolved) == (c.accepted, c.failed, c.unresolved)
                && interrupted <= c.unattempted
        }
        // A read that waits for its next request has none.
        Some(Requests::Repeated(others)) => {
            (succeeded, failed) == (c.accepted, others)
                && unresolved <= c.unresolved
                && unfinished <= left
        }
        // The stop can interrupt one that was not the first of its operation,
        // which has failed then.
        Some(Requests::Retried(others)) => {
            (succeeded, failed) == (c.accepted, others)
                && others >= c.failed
                && unresolved <= c.unresolved
                && interrupted <= c.unattempted.saturating_add(c.failed)
        }
        // The step can end between a failed connection and the claim of its
        // operation, which then counts as one that nobody tried.
        Some(Requests::Single(others)) => {
            let unclaimed = others.saturating_sub(c.failed);
            (succeeded, failed) == (c.accepted, others)
                && unresolved <= c.unresolved
                && interrupted.saturating_add(unclaimed) <= c.unattempted
        }
        // An object can have several of them under way, and one that has failed
        // an abort. Those that never went out can be of an object that has not
        // started.
        Some(Requests::Parts(all)) => {
            let open = left.saturating_add(c.failed);
            (succeeded, failed) == (all.succeeded, all.failed) && (unresolved == 0 || open > 0)
        }
    }
}

struct Csv<'a> {
    out: BufWriter<File>,
    /// The place of the load in its step.
    context: usize,
    run: i64,
    id: &'a str,
    rdma: Option<&'a rdma::Shared>,
}

impl Csv<'_> {
    fn row(
        &mut self,
        nic: Option<(usize, &Nic)>,
        path: Option<&Route>,
        counts: &Counts,
        end: Option<bool>,
    ) -> io::Result<()> {
        let mut fields = [const { String::new() }; 32];
        fields[0] = "2".into();
        fields[1] = self.run.to_string();
        fields[2] = self.id.to_owned();
        fields[3] = "0".into();
        if let Some(complete) = end {
            fields[5] = "end".into();
            fields[23] = complete.to_string();
        } else {
            fields[4] = self.context.to_string();
            fields[5] = if path.is_some() {
                "path"
            } else if nic.is_some() {
                "nic"
            } else {
                "none"
            }
            .into();
        }
        if let Some(rdma) = self.rdma {
            // Numbers on every row tell this driver from plain S3.
            fields[25] = counts.over_rdma.to_string();
            fields[26] = counts.over_http.to_string();
            if let Some((i, _)) = nic {
                if let Some(device) = &rdma.devices[i] {
                    fields[8] = device.name.clone();
                    fields[9] = device.port.to_string();
                    fields[10] = device.gid.to_string();
                }
                if path.is_none() {
                    // An operation waits for a buffer and never uses
                    // unpooled memory.
                    let pool = rdma.pool(i);
                    for (field, value) in fields[27..].iter_mut().zip([
                        pool.created,
                        pool.hits,
                        pool.exhausted,
                        0,
                        pool.prewarmed,
                    ]) {
                        *field = value.to_string();
                    }
                }
            }
        }
        if let Some((_, nic)) = nic {
            fields[6] = nic.name.clone();
            fields[7] = nic.source.to_string();
            fields[11] = nic.numa.map(|n| n.to_string()).unwrap_or_default();
            fields[12] = nic.port.clone().unwrap_or_default();
            fields[13] = nic.share.map_or_else(|| "shared".into(), |s| s.to_string());
        }
        if let Some(path) = path {
            fields[14] = path.endpoint.clone();
            fields[15] = path.address.to_string();
            fields[16] = path.client.port().to_string();
        }
        for (field, value) in fields[17..23].iter_mut().zip([
            counts.attempts(),
            counts.succeeded,
            counts.failed,
            counts.interrupted,
            counts.unresolved,
            counts.bytes,
        ]) {
            *field = value.to_string();
        }
        for field in &mut fields {
            if field.contains([',', '"', '\r', '\n']) {
                *field = format!("\"{}\"", field.replace('"', "\"\""));
            }
        }
        writeln!(self.out, "{}", fields.join(","))
    }
}

/// How a load has ended.
#[derive(Clone, Copy)]
pub(crate) struct End<'a> {
    pub report: &'a spt_engine::Report,
    /// What it moved.
    pub bytes: u64,
    pub requests: Option<Requests>,
}

/// The place of a load in its step, its paths, and how it ended.
pub(crate) type Load<'a> = (usize, &'a Paths, Option<End<'a>>);

/// Write what the paths of every load of a step did.
pub(crate) fn write(dir: &Path, run: i64, id: &str, loads: &[Load<'_>]) -> io::Result<()> {
    let file = File::create_new(dir.join("nic.paths.csv"))?;
    let complete = write_csv(file, run, id, loads, |total, end| {
        end.is_some_and(|end| total.matches(&end))
    })?;
    let mut messages = File::options()
        .append(true)
        .open(dir.join("messages.log"))?;
    writeln!(messages, "NIC paths recorded in nic.paths.csv")?;
    for (_, paths, _) in loads {
        for code in &paths.warnings {
            writeln!(messages, "NIC plan warning: {code}")?;
        }
        if let Some(rdma) = &paths.rdma {
            let ts = spt_core::format_spt_iso8601_utc(std::time::SystemTime::now());
            let names = paths.nics.iter().map(|nic| nic.name.as_str());
            for line in rdma.report(names) {
                writeln!(
                    messages,
                    "{ts} | INFO | StorageDriver | main | {id}: {line}"
                )?;
            }
        }
    }
    if !complete && loads.iter().all(|(.., end)| end.is_some()) {
        return Err(io::Error::other(
            "NIC paths disagree with operation custody",
        ));
    }
    Ok(())
}

fn write_csv(
    file: File,
    run: i64,
    id: &str,
    loads: &[Load<'_>],
    check: impl Fn(&Counts, Option<End<'_>>) -> bool,
) -> io::Result<bool> {
    let mut csv = Csv {
        out: BufWriter::new(file),
        context: 0,
        run,
        id,
        rdma: None,
    };
    writeln!(csv.out, "{HEADER}")?;
    let mut total = Counts::default();
    let mut complete = true;
    for (context, paths, end) in loads {
        csv.context = *context;
        csv.rdma = paths.rdma.as_ref();
        let mut sum = Counts::default();
        for (i, nic) in paths.nics.iter().enumerate() {
            for path in &paths.routes[nic.first..nic.first + nic.count] {
                let counts = path.totals.lock().unwrap();
                csv.row(Some((i, nic)), Some(path), &counts, None)?;
                sum.add(&counts);
            }
        }
        for nic in paths.nics.iter().enumerate() {
            csv.row(Some(nic), None, &Counts::default(), None)?;
        }
        csv.row(None, None, &Counts::default(), None)?;
        complete &= check(&sum, *end);
        total.add(&sum);
    }
    // One load over RDMA is enough for its columns.
    csv.rdma = loads.iter().find_map(|(_, paths, _)| paths.rdma.as_ref());
    csv.row(None, None, &total, Some(complete))?;
    csv.out.flush()?;
    Ok(complete)
}

impl Paths {
    pub(crate) fn clients(&self) -> impl Iterator<Item = &ClientConfig> {
        self.routes.iter().map(|r| &r.client)
    }
}

/// The same for the loads of a worker that had nothing to do.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub(crate) fn idle(run: i64, id: &str, loads: &[(usize, Arc<Paths>)]) -> io::Result<File> {
    let file = tempfile::tempfile()?;
    let loads = loads.iter().map(|(i, paths)| (*i, &**paths, None));
    let loads: Vec<Load<'_>> = loads.collect();
    write_csv(file.try_clone()?, run, id, &loads, |total, _| {
        total.attempts() == 0
    })?;
    Ok(file)
}

#[test]
fn requests_of_repeated_operations_add_up() {
    let totals = |accepted, failed, unattempted, unresolved| CustodyTotals {
        selected: accepted + failed + unattempted + unresolved,
        accepted,
        failed,
        unattempted,
        unresolved,
        ..CustodyTotals::default()
    };
    let agrees = |sums, totals: &CustodyTotals, n| agree(sums, totals, Some(Requests::Retried(n)));
    // Two operations have failed at last, and some of the others at first.
    let ended = totals(10, 2, 0, 0);
    assert!(agrees([10, 7, 0, 0], &ended, 7));
    assert!(!agrees([10, 7, 0, 0], &ended, 6));
    assert!(
        !agrees([10, 1, 0, 0], &ended, 1),
        "a failure without a request"
    );
    assert!(!agrees([9, 7, 0, 0], &ended, 7));
    // The stop has interrupted the last attempts of two operations. These have
    // failed before.
    assert!(agrees([10, 7, 2, 0], &ended, 7));
    assert!(!agrees([10, 7, 3, 0], &ended, 7));
    assert!(agrees([10, 7, 3, 0], &totals(10, 2, 1, 0), 7));
    assert!(agrees([10, 7, 0, 1], &totals(10, 2, 0, 1), 7));
    assert!(!agrees([10, 7, 0, 1], &ended, 7));
}
