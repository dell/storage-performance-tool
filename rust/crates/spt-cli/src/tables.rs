//! `spt run tables`: benchmarks of S3 Tables, whose objects are Iceberg tables.
use crate::{
    Environment, Flags, Run, Workload,
    delete::duration,
    plan::{Plan, check_duration},
    storage::Target,
};
use serde_json::{Value, json};
use spt_core::size::parse_cli;

#[derive(clap::Args)]
pub(super) struct TableFlags {
    /// What a tables run measures: tps (commits to a table), compaction (the service merges small files) or catalog (requests about many tables).
    #[arg(long, value_name = "VECTOR")]
    test_vector: Option<String>,
    /// Table bucket of a tables run (default spt-tables).
    #[arg(long, value_name = "NAME")]
    table_bucket: Option<String>,
    /// Namespace within the table bucket (default default).
    #[arg(long, value_name = "NAME")]
    namespace: Option<String>,
    /// Table of a tps or compaction run (default spt_bench). Runs with the same name append to the same table.
    #[arg(long, value_name = "NAME")]
    table_name: Option<String>,
    /// Writers that append to the table at the same time (default 10).
    #[arg(long, value_name = "N")]
    concurrent_writers: Option<u32>,
    /// From the start of one commit of a writer to that of its next one, in milliseconds (default 500).
    #[arg(long, value_name = "MS")]
    commit_freq_ms: Option<u32>,
    /// Size of the files that a tps run appends, or that a compaction makes (default 64MB).
    #[arg(long, value_name = "SIZE")]
    target_file_size: Option<String>,
    /// Size of the small files that a compaction run appends first (default 100KB).
    #[arg(long, value_name = "SIZE")]
    ingest_file_size: Option<String>,
    /// How much data these have together (default 1GB).
    #[arg(long, value_name = "SIZE")]
    total_ingest: Option<String>,
    /// Namespaces of a catalog run (default 100).
    #[arg(long, value_name = "N")]
    namespace_count: Option<u32>,
    /// Tables in each of them (default 100).
    #[arg(long, value_name = "N")]
    tables_per_ns: Option<u32>,
    /// Requests of a catalog run at the same time (default 10).
    #[arg(long, value_name = "N")]
    read_concurrency: Option<u32>,
    /// Longest wait for a compaction (default 4h).
    #[arg(long, value_name = "DURATION")]
    compaction_timeout: Option<String>,
    /// Use a table bucket, namespace and table that exist.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    no_provision: Option<bool>,
}

/// When a phase ends.
#[derive(Clone, Copy)]
enum Limit {
    Count(u64),
    /// That of the run.
    Time,
}

const MOST: u64 = i32::MAX as u64;
const BUCKET: &str = "spt-tables";

fn size(flag: &str, given: Option<&str>, default: u64) -> Result<u64, String> {
    let Some(text) = given else {
        return Ok(default);
    };
    let bytes = parse_cli(text).filter(|bytes| *bytes > 0);
    bytes.ok_or_else(|| format!("invalid {flag}. Use a positive size such as 64MB"))
}

/// A size that the engine has as a 32-bit number.
fn file_size(flag: &str, given: Option<&str>, default: u64) -> Result<u64, String> {
    let bytes = size(flag, given, default)?;
    if bytes > MOST {
        return Err(format!("{flag} must be smaller than 2GB"));
    }
    Ok(bytes)
}

fn number(flag: &str, given: Option<u32>, default: u32) -> Result<u64, String> {
    let number = u64::from(given.unwrap_or(default));
    if !(1..=MOST).contains(&number) {
        return Err(format!("{flag} must be between 1 and {MOST}"));
    }
    Ok(number)
}

impl TableFlags {
    pub fn bucket(&self) -> &str {
        self.table_bucket.as_deref().map_or(BUCKET, str::trim)
    }

    /// The first of them that a run of another workload has.
    pub fn given(&self) -> Option<&'static str> {
        [
            ("--test-vector", self.test_vector.is_some()),
            ("--table-bucket", self.table_bucket.is_some()),
            ("--namespace", self.namespace.is_some()),
            ("--table-name", self.table_name.is_some()),
            ("--concurrent-writers", self.concurrent_writers.is_some()),
            ("--commit-freq-ms", self.commit_freq_ms.is_some()),
            ("--target-file-size", self.target_file_size.is_some()),
            ("--ingest-file-size", self.ingest_file_size.is_some()),
            ("--total-ingest", self.total_ingest.is_some()),
            ("--namespace-count", self.namespace_count.is_some()),
            ("--tables-per-ns", self.tables_per_ns.is_some()),
            ("--read-concurrency", self.read_concurrency.is_some()),
            ("--compaction-timeout", self.compaction_timeout.is_some()),
            ("--no-provision", self.no_provision.is_some()),
        ]
        .into_iter()
        .find_map(|(name, given)| given.then_some(name))
    }
}

impl Flags {
    /// The service of a run with tables. It needs no bucket for objects.
    pub(super) fn table_service(&self, env: &Environment, run: &mut Run) -> Result<Target, String> {
        self.rdma.check(self.s3_driver.as_deref(), env)?;
        self.check_no_bucket_set(Workload::Tables)?;
        let interfaces = self.interfaces.as_deref().or(env.get("SPT_INTERFACES"));
        if interfaces.is_some_and(|list| !list.trim().is_empty()) || !run.host_interfaces.is_empty()
        {
            return Err("--interfaces does not support the tables workload".into());
        }
        if !self.selection.settings()?.is_empty() {
            return Err("--endpoint-selection does not support the tables workload".into());
        }
        if self.slice_endpoints && run.fleet.is_some() {
            run.engine_args
                .push("--storage-net-node-slice=true".to_owned());
        }
        self.reach(env, run, false)?;
        Ok(Target {
            bucket: None,
            several: None,
            driver: "s3-tables",
        })
    }

    /// Options of other workloads that do nothing here.
    fn ignored(&self, vector: &str) -> Vec<&'static str> {
        let mut all: Vec<_> = [
            ("--threads", self.threads.is_some()),
            ("--object-size", self.object_size.is_some()),
            ("--object-count", self.object_count > 0),
            (
                "--object-data-compressibility",
                self.object_data_compressibility.is_some(),
            ),
            (
                "--object-data-dedupable",
                self.object_data_dedupable.is_some(),
            ),
            ("--part-size", self.parts.is_given()),
            ("--checksum", self.checksum.is_some()),
            ("--bucket", self.bucket_set.bucket.is_some()),
            ("--items-file", self.items_file.is_some()),
            ("--seed-objects", self.seed_objects.is_some()),
            ("--save-items", self.save_items == Some(true)),
            ("--cleanup", self.cleanup == Some(true)),
            ("--prefix-shards", self.prefix_shards.is_some()),
            ("--range-size", self.range.range_size.is_some()),
            ("--range-offset", self.range.range_offset.is_some()),
            ("--range-align", self.range.range_align.is_some()),
            ("--read-items-file", self.mixed.read_items_file.is_some()),
            ("--s3-driver", self.s3_driver.is_some()),
            ("--use-rdma", self.rdma.use_rdma == Some(true)),
        ]
        .into_iter()
        .filter_map(|(name, given)| given.then_some(name))
        .chain(self.mixed.given())
        .collect();
        let flags = &self.tables;
        let (commits, compaction) = (vector != "catalog", vector == "compaction");
        let own = [
            (
                !compaction && flags.ingest_file_size.is_some(),
                "--ingest-file-size",
            ),
            (
                !compaction && flags.total_ingest.is_some(),
                "--total-ingest",
            ),
            (
                !compaction && flags.compaction_timeout.is_some(),
                "--compaction-timeout",
            ),
            (
                !commits && flags.target_file_size.is_some(),
                "--target-file-size",
            ),
            (
                vector != "tps" && flags.commit_freq_ms.is_some(),
                "--commit-freq-ms",
            ),
            (
                commits && flags.namespace_count.is_some(),
                "--namespace-count",
            ),
            (commits && flags.tables_per_ns.is_some(), "--tables-per-ns"),
            (
                commits && flags.read_concurrency.is_some(),
                "--read-concurrency",
            ),
            (compaction && self.duration.is_some(), "--duration"),
            (
                !self.provision_target_bucket,
                "--provision-target-bucket=false",
            ),
        ];
        all.extend(
            own.iter()
                .filter(|(given, _)| *given)
                .map(|(_, name)| *name),
        );
        all
    }

    pub(super) fn benchmark_tables(
        &self,
        mut plan: Plan<'_>,
        participants: u64,
    ) -> Result<(), String> {
        let flags = &self.tables;
        let vector = flags.test_vector.as_deref().unwrap_or("tps").trim();
        if !matches!(vector, "tps" | "compaction" | "catalog") {
            return Err("unknown --test-vector: must be tps, compaction, or catalog".into());
        }
        let writers = number("--concurrent-writers", flags.concurrent_writers, 10)?;
        let readers = number("--read-concurrency", flags.read_concurrency, 10)?;
        let pause = flags.commit_freq_ms.unwrap_or(500);
        if u64::from(pause) > MOST {
            return Err(format!("--commit-freq-ms must be at most {MOST}"));
        }
        let target = flags.target_file_size.as_deref();
        let target = file_size("--target-file-size", target, 64 << 20)?;
        let ingest = flags.ingest_file_size.as_deref();
        let ingest = file_size("--ingest-file-size", ingest, 100 << 10)?;
        let total = size("--total-ingest", flags.total_ingest.as_deref(), 1 << 30)?;
        let namespaces = number("--namespace-count", flags.namespace_count, 100)?;
        let tables = number("--tables-per-ns", flags.tables_per_ns, 100)?;
        let patience = match &flags.compaction_timeout {
            Some(text) => duration("--compaction-timeout", text)? / 1_000_000,
            None => 4 * 3_600_000,
        };
        if !(1..=i128::from(MOST)).contains(&patience) {
            return Err("--compaction-timeout must be between 1ms and 24 days".into());
        }
        let time = self.duration.as_deref().unwrap_or("5m");
        if vector != "compaction" {
            check_duration(time)?;
        }
        let ignored = self.ignored(vector);
        if !ignored.is_empty() {
            let text = format!("tables ignores {}", ignored.join(", "));
            plan.run.warnings.push(text);
        }

        let name = |given: &Option<String>, default: &str| -> Value {
            json!(given.as_deref().map_or(default, str::trim))
        };
        let mut shared = json!({
            "bucket": flags.bucket(),
            "namespace": name(&flags.namespace, "default"),
        });
        if vector == "catalog" {
            shared["namespaceCount"] = json!(namespaces);
            shared["tablesPerNamespace"] = json!(tables);
        }
        // Also those of a catalog run have this table, as with v5.
        shared["tableName"] = name(&flags.table_name, "spt_bench");
        let mut phase = |(name, op, mode): (&str, &str, &str), lanes: u64, limit, more: Value| {
            let step = plan.push(name, "Load", op);
            let mut own = shared.clone();
            own["opMode"] = json!(mode);
            for (key, value) in more.as_object().into_iter().flatten() {
                own[key] = value.clone();
            }
            step["storage"] =
                json!({"driver":{"type":"s3-tables","limit":{"concurrency":lanes}},"s3tables":own});
            match limit {
                Limit::Count(count) => step["load"]["op"]["limit"]["count"] = json!(count),
                Limit::Time => step["load"]["step"]["limit"]["time"] = json!(time),
            }
        };
        // Every participant needs something to do, and what is there already
        // does not change.
        let each = Limit::Count(participants);
        if flags.no_provision != Some(true) {
            phase(("provision", "noop", "provision"), 1, each, Value::Null);
        }
        match vector {
            "tps" => {
                let more = json!({"commitFreqMs":pause,"targetFileSizeBytes":target});
                let write = ("write", "create", "tableWrite");
                phase(write, writers, Limit::Time, more);
            }
            "compaction" => {
                let files = Limit::Count(total.div_ceil(ingest));
                let more = json!({"commitFreqMs":0,"targetFileSizeBytes":ingest});
                phase(("write", "create", "tableWrite"), writers, files, more);
                let more = json!({
                    "targetFileSizeBytes":target,
                    // Only the least that the table has, which the engine
                    // finds out.
                    "totalIngestBytes":total.min(MOST),
                    "compactionPollTimeoutMs":patience as u64,
                });
                phase(("compaction", "noop", "tableCompactionPoll"), 1, each, more);
            }
            _ => {
                let all = Limit::Count(namespaces * tables);
                phase(("seed", "create", "catalogSeed"), writers, all, Value::Null);
                let catalog = ("catalog", "create", "tableCatalog");
                phase(catalog, readers, Limit::Time, Value::Null);
            }
        }
        Ok(())
    }
}
