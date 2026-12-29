use super::*;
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

    fn matches(&self, report: &spt_engine::Report, bytes: u64) -> bool {
        let c = report.totals;
        // A queued generation can be stopped before the prepare future's
        // first poll. It has no NIC permit and therefore no Request Attempt.
        self.succeeded == c.accepted
            && self.failed == c.failed
            && self.bytes == bytes
            && self.unresolved == c.unresolved
            && self.interrupted <= c.unattempted
            && self.attempts() <= c.selected
            && self.over_rdma + self.over_http <= self.succeeded
    }
}

struct Csv<'a> {
    out: BufWriter<File>,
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
            fields[4] = "0".into();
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

impl Paths {
    pub(crate) fn clients(&self) -> impl Iterator<Item = &ClientConfig> {
        self.routes.iter().map(|r| &r.client)
    }

    pub(crate) fn write(
        &self,
        dir: &Path,
        run: i64,
        id: &str,
        terminal: Option<(&spt_engine::Report, u64)>,
    ) -> io::Result<()> {
        let file = File::create_new(dir.join("nic.paths.csv"))?;
        let complete = self.write_csv(file, run, id, |total| {
            terminal.is_some_and(|(report, bytes)| total.matches(report, bytes))
        })?;
        let mut messages = File::options()
            .append(true)
            .open(dir.join("messages.log"))?;
        writeln!(messages, "NIC paths recorded in nic.paths.csv")?;
        for code in &self.warnings {
            writeln!(messages, "NIC plan warning: {code}")?;
        }
        if let Some(rdma) = &self.rdma {
            let ts = spt_core::format_spt_iso8601_utc(std::time::SystemTime::now());
            let names = self.nics.iter().map(|nic| nic.name.as_str());
            for line in rdma.report(names) {
                writeln!(
                    messages,
                    "{ts} | INFO | StorageDriver | main | {id}: {line}"
                )?;
            }
        }
        if !complete && terminal.is_some() {
            return Err(io::Error::other(
                "NIC paths disagree with operation custody",
            ));
        }
        Ok(())
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    pub(crate) fn idle_csv(&self, run: i64, id: &str) -> io::Result<File> {
        let file = tempfile::tempfile()?;
        self.write_csv(file.try_clone()?, run, id, |total| total.attempts() == 0)?;
        Ok(file)
    }

    fn write_csv(
        &self,
        file: File,
        run: i64,
        id: &str,
        check: impl FnOnce(&Counts) -> bool,
    ) -> io::Result<bool> {
        let mut csv = Csv {
            out: BufWriter::new(file),
            run,
            id,
            rdma: self.rdma.as_ref(),
        };
        writeln!(csv.out, "{HEADER}")?;
        let mut total = Counts::default();
        for (i, nic) in self.nics.iter().enumerate() {
            for path in &self.routes[nic.first..nic.first + nic.count] {
                let counts = path.totals.lock().unwrap();
                csv.row(Some((i, nic)), Some(path), &counts, None)?;
                total.add(&counts);
            }
        }
        for nic in self.nics.iter().enumerate() {
            csv.row(Some(nic), None, &Counts::default(), None)?;
        }
        csv.row(None, None, &Counts::default(), None)?;
        let complete = check(&total);
        csv.row(None, None, &total, Some(complete))?;
        csv.out.flush()?;
        Ok(complete)
    }
}
