//! Read item sizes once on the controller. The worker supplies its
//! capacity, page size and NIC Set, never a controller file name.
use spt_cli::verify::{Pools, Workload};
use spt_nic::pool::{self, Capacity, Kind, Operation, Request, Sizes, Step, Summary};
use std::{
    fmt::Write,
    fs::File,
    path::Path,
    time::{Duration, Instant},
};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Memory {
    mem_total_bytes: u64,
    cgroup_limit_bytes: i64,
    bytes: u64,
    source: String,
    reserve_bytes: u64,
    budget_bytes: u64,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Access {
    #[serde(default)]
    runtime: bool,
    memlock_bytes: u64,
    denied: Vec<String>,
}

#[derive(Default)]
pub(crate) struct Preview {
    requested: Option<u64>,
    warn: bool,
    // Without reuse each operation registers its own buffer. The run then
    // pre-warms none, but still needs the same memory.
    reuse: bool,
    workload: Option<Request>,
}

impl Preview {
    pub(crate) fn new(options: &Pools, threads: u32) -> Self {
        let sizing = options.object_size.is_some()
            || options.items_file.is_some()
            || options.read_items_file.is_some();
        Self {
            requested: options.rdma_pool_budget,
            warn: options.rdma_pool_shortfall.as_deref() == Some("warn"),
            reuse: options.rdma_buffer_pool != Some(false),
            workload: sizing.then(|| workload(options, threads)),
        }
    }

    pub(super) fn render(
        &self,
        memory: Memory,
        page: u64,
        layout: Option<&[String]>,
        access: Option<Access>,
        out: &mut String,
    ) -> Result<bool, &'static str> {
        const BAD: &str = "invalid worker capacity report";
        if !page.is_power_of_two()
            || !(4096..=65536).contains(&page)
            || memory.cgroup_limit_bytes < -1
        {
            return Err(BAD);
        }
        let capacity = Capacity {
            mem_total_bytes: memory.mem_total_bytes,
            cgroup_limit_bytes: u64::try_from(memory.cgroup_limit_bytes).ok(),
        };
        let expected = capacity.budget(None).map_err(|_| BAD)?;
        if expected.bytes != memory.bytes
            || expected.source != memory.source
            || expected.reserve_bytes != memory.reserve_bytes
            || expected.budget_bytes != memory.budget_bytes
        {
            return Err(BAD);
        }
        let budget = capacity.budget(self.requested)?;
        let limit = capacity
            .cgroup_limit_bytes
            .map_or_else(|| "unlimited".into(), |n| n.to_string());
        writeln!(out,
            "  Memory (bytes)  RAM {}  cgroup {limit}  effective {} ({})  reserve {}  page {page}  pool budget {}",
            capacity.mem_total_bytes,budget.bytes,budget.source,budget.reserve_bytes,budget.budget_bytes
        ).unwrap();
        if let Some(check) = &access {
            if !check.runtime {
                writeln!(out,"  FAIL RDMA runtime unavailable. Use a Linux glibc build with rdma support and compatible libibverbs, libmlx5 and librdmacm.").unwrap();
            }
            let limit = if check.memlock_bytes == u64::MAX {
                "unlimited".into()
            } else {
                check.memlock_bytes.to_string()
            };
            writeln!(out, "  RDMA memlock (bytes) {limit}").unwrap();
            for nic in &check.denied {
                writeln!(
                    out,
                    "  FAIL cannot open the selected RDMA path for {}. Check /dev/infiniband permissions, DC support and the RoCE v2 address.",
                    nic.escape_default()
                )
                .unwrap();
            }
        }
        let mut passed = access
            .as_ref()
            .is_none_or(|check| check.runtime && check.denied.is_empty());
        let (Some(request), Some(names)) = (&self.workload, layout) else {
            return Ok(passed);
        };
        let demand = request.estimate(names, page)?;
        writeln!(
            out,
            "  Pool demand (bytes)  peak {}  required budget {}",
            demand.peak_bytes, demand.required_budget_bytes
        )
        .unwrap();
        for step in &demand.steps {
            writeln!(
                out,
                "  Step {}  planned {}  pre-warm {}",
                step.id,
                step.pools_need_bytes,
                if self.reuse {
                    step.prewarm_resident_bytes
                } else {
                    0
                }
            )
            .unwrap();
            for reason in &step.unknown {
                writeln!(
                    out,
                    "  WARNING unknown demand for {}  {}",
                    step.id,
                    reason.escape_default()
                )
                .unwrap();
            }
            for driver in &step.drivers {
                for nic in &driver.nics {
                    writeln!(
                        out,
                        "    {}  {} buffers  class {}  need {}",
                        nic.nic.escape_default(),
                        nic.count,
                        nic.size_class_bytes,
                        nic.need_bytes
                    )
                    .unwrap();
                }
            }
        }
        if let Some(check) = access
            && check.memlock_bytes < demand.peak_bytes
        {
            writeln!(out,"  FAIL RLIMIT_MEMLOCK below {} bytes. Check /etc/security/limits.conf or systemd LimitMEMLOCK.",demand.peak_bytes).unwrap();
            passed = false;
        }
        let issues = demand.shortfalls(budget);
        let level = if self.warn { "WARNING" } else { "FAIL" };
        for issue in &issues {
            let scope = issue.nic.unwrap_or("process").escape_default();
            writeln!(
                out,
                "  {level} pool shortfall for {} on {scope}  need {}  budget {}",
                issue.step, issue.need_bytes, issue.budget_bytes
            )
            .unwrap();
        }
        Ok(passed && (issues.is_empty() || self.warn))
    }
}

fn workload(options: &Pools, threads: u32) -> Request {
    let mut steps = vec![];
    let mut step = |id: &str, operations| {
        steps.push(Step {
            id: id.into(),
            drivers: vec![pool::Workload {
                concurrency: threads,
                threshold_bytes: options.threshold_bytes,
                multipart_objects: options.mpu_concurrent_objects.unwrap_or(0),
                multipart_parts: options.mpu_concurrent_parts.unwrap_or(0),
                operations,
            }],
        })
    };
    let workload = options.workload.unwrap_or_default();
    // Only generated writes and the generated seed/read pair set a part size.
    let part_bytes =
        if matches!(workload, Workload::Write | Workload::Read) && options.items_file.is_none() {
            options.part_size.unwrap_or(0)
        } else {
            0
        };
    let operation = |kind, sizes| Operation {
        kind,
        part_bytes,
        ranged: false,
        sizes,
    };
    let generated = || Sizes {
        source: "--object-size".into(),
        range: options.object_size,
        ..Sizes::default()
    };
    let create = || operation(Kind::Create, generated());
    let list = options
        .items_file
        .as_deref()
        .map(|p| (p, "--items-file"))
        .or_else(|| {
            options
                .read_items_file
                .as_deref()
                .map(|p| (p, "--read-items-file"))
        });
    if !matches!(workload, Workload::Write) && list.is_none() {
        step("seed", vec![create()]);
    }
    let read = || {
        operation(
            Kind::Read,
            list.map_or_else(generated, |(path, source)| Sizes {
                source: source.into(),
                listed: Some(scan(path, source)),
                ..Sizes::default()
            }),
        )
    };
    match workload {
        Workload::Write => step("create", vec![create()]),
        Workload::Read => step("read", vec![read()]),
        Workload::Mixed => step("mixed", vec![read(), create()]),
        Workload::Delete => step("delete", vec![operation(Kind::Other, Sizes::default())]),
    }
    Request { steps }
}

fn scan(path: &Path, source: &str) -> Summary {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32);
    }
    match options.open(path) {
        Ok(file) => Summary::scan(file, source.into(), || Instant::now() >= deadline),
        Err(_) => Summary {
            source: source.into(),
            complete: false,
            reason: Some(pool::Reason::ReadFailed),
            detail: String::new(),
            items: 0,
            bounds: vec![],
            millis: 0,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory() -> Memory {
        Memory {
            mem_total_bytes: 1 << 30,
            cgroup_limit_bytes: -1,
            bytes: 1 << 30,
            source: "MemTotal".into(),
            reserve_bytes: 1 << 29,
            budget_bytes: 1 << 29,
        }
    }

    #[test]
    fn verify_capacity_and_never_warn_through_memlock_or_device_failure() {
        let options = Pools {
            workload: Some(Workload::Read),
            object_size: Some([8 << 20; 2]),
            part_size: Some(4 << 20),
            threshold_bytes: 1 << 20,
            rdma_pool_shortfall: Some("warn".into()),
            ..Default::default()
        };
        let preview = Preview::new(&options, 2);
        let names = ["lo".to_string()];
        let check = |bytes, denied| {
            let access = Access {
                runtime: true,
                memlock_bytes: bytes,
                denied,
            };
            let mut out = String::new();
            let pass = preview
                .render(memory(), 4096, Some(&names), Some(access), &mut out)
                .unwrap();
            assert!(
                out.contains("Step seed  planned 8388608") && out.contains("Step read  planned 0")
            );
            (pass, out)
        };
        assert!(check(8 << 20, vec![]).0);
        let (pass, out) = check((8 << 20) - 1, vec![]);
        assert!(!pass && out.contains("RLIMIT_MEMLOCK"));
        let (pass, out) = check(u64::MAX, vec!["fixture".into()]);
        assert!(!pass && out.contains("/dev/infiniband"));
        let mut out = String::new();
        let missing = Access {
            runtime: false,
            memlock_bytes: u64::MAX,
            denied: vec![],
        };
        assert!(
            !preview
                .render(memory(), 4096, Some(&names), Some(missing), &mut out)
                .unwrap()
        );
        assert!(out.contains("FAIL RDMA runtime unavailable"));
        let mut bad = memory();
        bad.budget_bytes += 1;
        assert!(
            preview
                .render(bad, 4096, None, None, &mut String::new())
                .is_err()
        );
        assert!(
            preview
                .render(memory(), 4095, None, None, &mut String::new())
                .is_err()
        );
    }
}
