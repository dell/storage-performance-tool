use clap::{Parser, ValueEnum};
use std::{
    collections::HashMap,
    env,
    fs::File,
    io::ErrorKind,
    path::{Path, PathBuf},
};

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub(super) enum Workload {
    #[value(alias = "put")]
    Write,
    #[value(alias = "get")]
    Read,
    #[value(alias = "dummy-mock")]
    Mock,
    /// Get, stat, write and delete objects at the same time.
    Mixed,
    /// Write objects with their digests, then read and check all of them.
    WriteVerify,
    /// Check objects that write-verify stored before.
    ReadVerify,
    /// Delete objects of a fixed list, which a seed phase, a file or a prefix provides.
    Delete,
    /// List the objects of a bucket, or those below a prefix.
    List,
    /// Append to an Iceberg table in S3 Tables, or measure its compaction or the catalog.
    Tables,
}

impl Workload {
    pub fn verifies(self) -> bool {
        matches!(self, Self::WriteVerify | Self::ReadVerify)
    }

    pub fn name(self) -> String {
        let value = self.to_possible_value().expect("no workload is skipped");
        value.get_name().to_owned()
    }
}

#[derive(Parser)]
#[command(
    name = "spt run",
    bin_name = "spt run",
    about = "Run a local or distributed benchmark. S3 runs require endpoints, credentials and a bucket, except for tables and for a delete whose --items-file names the buckets.",
    args_override_self = true
)]
pub(super) struct Flags {
    #[arg(required_unless_present = "scenario")]
    pub workload: Option<Workload>,
    /// Execute a trusted JavaScript scenario instead of generating phases.
    #[arg(long, aliases=["run-scenario","scenario-file","test-scenario-file"], conflicts_with_all=[
        "workload", "threads", "object_count", "object_size", "object_data_compressibility",
        "object_data_dedupable", "duration", "seed_objects", "items_file", "cleanup", "save_items",
        "prefix", "prefix_shards", "endpoints", "interfaces", "host_interfaces", "slice_endpoints", "endpoint_selection", "endpoint_hostname",
        "dns_server", "dns_timeout", "endpoint_connect_timeout", "access_key", "secret_key", "bucket", "buckets",
        "bucket_count", "buckets_file", "bucket_metrics", "region", "auth_version", "s3_driver", "provision_target_bucket",
        "use_rdma", "rdma_local_ip", "rdma_device", "rdma_threshold", "rdma_fallback", "rdma_timeout_ms",
        "rdma_allow_missing_bytes_header", "rdma_buffer_pool", "rdma_pool_shortfall", "rdma_pool_budget",
        "rdma_copy_threads", "rdma_log_level",
        "read_phase_pause_seconds", "shuffle", "shuffle_batch_size", "part_size", "mpu_concurrent_objects", "mpu_concurrent_parts",
        "get_distrib", "stat_distrib", "put_distrib", "delete_distrib", "read_items_file", "delete_items_file",
        "range_size", "range_offset", "range_align", "checksum",
        "versions", "defer_verification", "allow_empty_selection", "integrity_max_console_failures",
        "integrity_runtime_identity_tier",
        "delete_batch_size", "delete_existing", "allow_empty_prefix", "max_failed_objects", "max_failure_percent",
        "failure_budget_grace", "validate_inventory", "verify", "verification_timeout",
        "test_vector", "table_bucket", "namespace", "table_name", "concurrent_writers", "commit_freq_ms",
        "target_file_size", "ingest_file_size", "total_ingest", "namespace_count", "tables_per_ns",
        "read_concurrency", "compaction_timeout", "no_provision"
    ])]
    pub scenario: Option<PathBuf>,
    /// S3 HTTP(S) URLs, comma-separated or repeated (S3_ENDPOINTS or S3_ENDPOINT).
    #[arg(short = 'e', long, visible_alias = "endpoint", value_delimiter = ',')]
    pub endpoints: Vec<String>,
    /// Bind S3 object requests to auto or a comma-separated NIC Set (SPT_INTERFACES).
    #[arg(long, value_name = "LIST")]
    pub interfaces: Option<String>,
    /// Replace one host's NIC Set. Repeat for other hosts. Use none for the default route.
    #[arg(long, value_name = "HOST=LIST")]
    pub host_interfaces: Vec<String>,
    /// Partition storage endpoints in admitted worker order.
    #[arg(long)]
    pub slice_endpoints: bool,
    #[command(flatten)]
    pub selection: super::selection::SelectionFlags,
    /// Prefer S3_ACCESS_KEY to avoid exposing credentials in the process list.
    #[arg(short = 'a', long)]
    pub access_key: Option<String>,
    /// Prefer S3_SECRET_KEY to avoid exposing credentials in the process list.
    #[arg(short = 's', long)]
    pub secret_key: Option<String>,
    #[command(flatten)]
    pub bucket_set: super::buckets::BucketFlags,
    /// Key prefix, including any trailing slash. For list, read-verify and --delete-existing, the objects to list.
    #[arg(long)]
    pub prefix: Option<String>,
    /// Prefix directories (default -1 for the total concurrency, 0 disables).
    #[arg(long, allow_negative_numbers = true)]
    pub prefix_shards: Option<i32>,
    #[arg(long)]
    pub region: Option<String>,
    #[arg(long)]
    pub auth_version: Option<u8>,
    /// S3 driver, default (or netty), aws (the AWS SDK) or rdma (SPT_S3_DRIVER).
    #[arg(long)]
    pub s3_driver: Option<String>,
    #[command(flatten)]
    pub rdma: super::rdma::RdmaFlags,
    /// Check existing buckets only when false.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="true")]
    pub provision_target_bucket: bool,
    /// Parallel clients (THREADS, default 1).
    #[arg(short = 't', long, alias = "concurrency")]
    pub threads: Option<u32>,
    /// Binary size, e.g. 4KiB or 1MB (default 1MB, for delete 1KB).
    #[arg(short = 'o', long, alias = "size")]
    pub object_size: Option<String>,
    /// Percentage of compressible data (0 to 100).
    #[arg(long)]
    pub object_data_compressibility: Option<f64>,
    /// Set false to resist deduplication.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub object_data_dedupable: Option<bool>,
    #[command(flatten)]
    pub parts: super::parts::PartFlags,
    /// Send a checksum with each object that is written: crc32, crc32c, sha1, sha256 or crc64-nvme (SPT_CHECKSUM).
    #[arg(long, value_name = "ALGORITHM")]
    pub checksum: Option<String>,
    /// Operation count, mutually exclusive with duration. For delete, the count of objects.
    #[arg(short = 'n', long, alias = "count", default_value_t = 0)]
    pub object_count: u64,
    /// Time limit, e.g. 30s or 5m.
    #[arg(short = 'd', long)]
    pub duration: Option<String>,
    /// Objects to create before a read, a mixed run or a delete with --duration (default 2500).
    #[arg(long)]
    pub seed_objects: Option<u64>,
    /// Use this items.csv instead of seeding a read or a delete. For read-verify, a manifest such as written.csv.
    #[arg(long)]
    pub items_file: Option<PathBuf>,
    /// Save a write inventory under the create step.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub save_items: Option<bool>,
    /// Delete objects in the inventory after the run, including items supplied for a read. For delete, what it has left.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub cleanup: Option<bool>,
    #[command(flatten)]
    pub mixed: super::mixed::MixedFlags,
    #[command(flatten)]
    pub range: super::range::RangeFlags,
    #[command(flatten)]
    pub integrity: super::verification::IntegrityFlags,
    #[command(flatten)]
    pub delete: super::delete::DeleteFlags,
    #[command(flatten)]
    pub tables: super::tables::TableFlags,
    #[arg(long)]
    pub read_phase_pause_seconds: Option<u64>,
    #[arg(long)]
    pub shuffle: bool,
    #[arg(long)]
    pub shuffle_batch_size: Option<u32>,
    /// Repeatable engine setting, path=value.
    #[arg(long)]
    pub engine_override: Vec<String>,
    #[command(flatten)]
    pub workers: super::verify::WorkerFlags,
    /// Stop the run after so many seconds. It succeeds if nothing was wrong until then.
    #[arg(long, default_value_t = 0, value_name = "SECONDS")]
    pub auto_terminate_seconds: u64,
    /// Serve the measurements of the run on this port of 127.0.0.1, as spt engine does.
    #[arg(long, value_name = "PORT")]
    pub api_port: Option<String>,
    /// Write the steps of the run as a JavaScript scenario to a file here, and run nothing.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="false")]
    pub generate_only: bool,
    /// Write the same file and run the steps.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="false")]
    pub keep_scenario: bool,
    #[arg(short = 'O', long, hide = true)]
    pub output_dir: Option<PathBuf>,
    /// Each run makes its directory <label>-<timestamp> in this one (default ./results).
    #[arg(long, conflicts_with = "log_dir", alias = "output")]
    pub results_dir: Option<PathBuf>,
    /// Exactly this directory for the results of the run (SPT_LOG_DIR).
    #[arg(long)]
    pub log_dir: Option<PathBuf>,
    #[arg(long, default_value = "mt")]
    pub label: String,
    /// Use line-oriented metrics even on a terminal.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="false")]
    pub headless: bool,
    /// Show live text metrics (already enabled in native headless mode).
    #[arg(long)]
    pub verbose: bool,
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="true")]
    pub auto_results: bool,
    /// Hide the throughput graph.
    #[arg(long)]
    pub minimal: bool,
    /// Also write what SPT prints to this file, with the time of each line.
    #[arg(long, value_name = "FILE")]
    pub trace_file: Option<PathBuf>,
    /// Add to that file instead of replacing it.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true", default_value="false")]
    pub trace_append: bool,
    #[command(flatten)]
    pub retired: super::retired::RetiredFlags,
}

#[derive(Default)]
pub(super) struct Environment(pub HashMap<String, String>);

impl Environment {
    pub fn load() -> Result<Self, String> {
        let mut env = Self::default();
        if let Some(home) = env::home_dir() {
            env.read(&home.join(".env"))?;
        }
        env.read(Path::new(".env"))?;
        for (key, value) in env::vars_os() {
            if let Ok(key) = key.into_string() {
                env.0.insert(key, value.to_string_lossy().into_owned());
            }
        }
        Ok(env)
    }

    pub fn read(&mut self, path: &Path) -> Result<(), String> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err("cannot open .env".into()),
        };
        for pair in dotenvy::from_read_iter(file) {
            let (key, value) = pair.map_err(|_| "invalid .env entry")?;
            self.0.insert(key, value);
        }
        Ok(())
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(|s| s.trim()).filter(|s| !s.is_empty())
    }

    pub fn parse<T: std::str::FromStr>(
        &self,
        key: &str,
        needed: bool,
    ) -> Result<Option<T>, String> {
        self.get(key)
            .filter(|_| needed)
            .map(|s| s.parse().map_err(|_| format!("invalid {key}")))
            .transpose()
    }
}

/// An option that v5 also reads from the environment, in Go's spellings.
pub(super) fn switch(
    flag: Option<bool>,
    env: &Environment,
    key: &str,
) -> Result<Option<bool>, String> {
    if flag.is_some() {
        return Ok(flag);
    }
    match env.get(key) {
        None => Ok(None),
        Some("1" | "t" | "T" | "TRUE" | "true" | "True") => Ok(Some(true)),
        Some("0" | "f" | "F" | "FALSE" | "false" | "False") => Ok(Some(false)),
        Some(_) => Err(format!("invalid {key}")),
    }
}

/// Settings with entries of any name.
const MAPS: [&str; 3] = [
    "storage.net.http.headers.",
    "storage.net.http.uri.args.",
    "storage.object.tagging.tags.",
];

pub fn overrides(values: &[String]) -> Result<Vec<String>, String> {
    values
        .iter()
        .map(|raw| {
            let (path, value) = raw
                .split_once('=')
                .ok_or("expected --engine-override path=value")?;
            let path = path.trim();
            // What follows is a name that SPT does not know.
            let map = MAPS.iter().find(|map| path.starts_with(*map));
            let (known, name) = path.split_at(map.map_or(path.len(), |map| map.len()));
            let plain = |c: char| c.is_ascii_alphanumeric() || "_-.%~".contains(c);
            if map.is_some() && (name.is_empty() || !name.chars().all(plain)) {
                return Err("invalid engine override path".into());
            }
            let path = known.trim_end_matches('.').replace('.', "-");
            if path
                .split('-')
                .any(|s| s.is_empty() || !s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
            {
                return Err("invalid engine override path".into());
            }
            if matches!(
                path.as_str(),
                "run-node"
                    | "load-step-node-addrs"
                    | "storage-driver-addrs"
                    | "storage-driver-remote"
                    | "run-scenario"
                    | "test-scenario-file"
                    | "test-step-distributed"
                    | "storage-targetBucket-count"
                    | "storage-targetBucket-names"
            ) {
                return Err(
                    "engine overrides cannot select workers, scenarios or bucket sets".into(),
                );
            }
            let entry = if map.is_some() { "-" } else { "" };
            Ok(format!("--{path}{entry}{name}={value}"))
        })
        .collect()
}
