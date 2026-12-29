//! S3-RDMA options of a run. Names and defaults are those of v5.
use crate::{Environment, args::switch, nic_plan::pool_budget};
use spt_core::size::parse_cli;

#[derive(clap::Args, Default)]
pub(super) struct RdmaFlags {
    /// Same as --s3-driver rdma (SPT_RDMA). DELETE requests use HTTP.
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub use_rdma: Option<bool>,
    /// Address of the RDMA interface, without --interfaces (RDMA_LOCAL_IP).
    #[arg(long, value_name = "IP")]
    pub rdma_local_ip: Option<String>,
    /// RDMA device or interface, without --interfaces (RDMA_DEVICE, default auto).
    #[arg(long, value_name = "NAME")]
    pub rdma_device: Option<String>,
    /// Smallest object that uses RDMA, default 1MB (RDMA_THRESHOLD_BYTES).
    #[arg(long, value_name = "SIZE")]
    pub rdma_threshold: Option<String>,
    /// Continue over HTTP when RDMA is unavailable (RDMA_FALLBACK_ENABLED).
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub rdma_fallback: Option<bool>,
    /// Request timeout, default 30000. Zero disables it (RDMA_TIMEOUT_MS).
    #[arg(long, value_name = "MS")]
    pub rdma_timeout_ms: Option<u64>,
    /// Accept a GET reply without x-amz-rdma-bytes-transferred and count the
    /// requested size (RDMA_ALLOW_MISSING_BYTES_HEADER).
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub rdma_allow_missing_bytes_header: Option<bool>,
    /// Reuse registered buffers, default true (RDMA_BUFFER_POOL).
    #[arg(long, action=clap::ArgAction::Set, num_args=0..=1, require_equals=true, default_missing_value="true")]
    pub rdma_buffer_pool: Option<bool>,
    /// What a pool larger than its budget does, fail (default) or warn. Warn
    /// makes operations wait for a buffer (RDMA_POOL_SHORTFALL).
    #[arg(long, value_name = "MODE")]
    pub rdma_pool_shortfall: Option<String>,
    /// Memory for registered buffers, default half of the worker's.
    #[arg(long, value_name = "SIZE", value_parser = pool_budget)]
    pub rdma_pool_budget: Option<u64>,
    /// Accepted for v5 command lines, no effect (RDMA_COPY_THREADS).
    #[arg(long, value_name = "N")]
    pub rdma_copy_threads: Option<u32>,
    /// Accepted for v5 command lines, no effect (RDMA_LOG_LEVEL).
    #[arg(long, value_name = "LEVEL")]
    pub rdma_log_level: Option<String>,
}

/// Which S3 driver the flags and the environment select.
pub(super) fn selected(
    driver: Option<&str>,
    flags: &RdmaFlags,
    env: &Environment,
) -> Result<bool, String> {
    let driver = driver
        .or(env.get("SPT_S3_DRIVER"))
        .map(str::to_ascii_lowercase);
    let rdma = switch(flags.use_rdma, env, "SPT_RDMA")?;
    match driver.as_deref() {
        Some("rdma") => Ok(true),
        Some("aws") => Err(
            "the AWS SDK driver is not part of this build, use --s3-driver default or rdma".into(),
        ),
        Some("default" | "netty" | "s3") if rdma == Some(true) => {
            Err("--use-rdma conflicts with the selected --s3-driver or SPT_S3_DRIVER".into())
        }
        Some("default" | "netty" | "s3") => Ok(false),
        None => Ok(rdma == Some(true)),
        Some(_) => Err("--s3-driver must be default, netty, aws or rdma".into()),
    }
}

impl RdmaFlags {
    pub fn settings(
        &self,
        env: &Environment,
        nic_set: bool,
        warnings: &mut Vec<String>,
    ) -> Result<Vec<String>, String> {
        fn text<'a>(flag: &'a Option<String>, env: &'a Environment, key: &str) -> Option<&'a str> {
            let given = flag.as_deref().map(str::trim).filter(|s| !s.is_empty());
            given.or(env.get(key).filter(|_| flag.is_none()))
        }
        let device = text(&self.rdma_device, env, "RDMA_DEVICE").unwrap_or("auto");
        let address = text(&self.rdma_local_ip, env, "RDMA_LOCAL_IP").unwrap_or_default();
        if nic_set && (device != "auto" || !address.is_empty()) {
            return Err("--interfaces cannot be combined with --rdma-device or --rdma-local-ip (RDMA_DEVICE, RDMA_LOCAL_IP). Name each NIC in --interfaces".into());
        }
        let threshold = text(&self.rdma_threshold, env, "RDMA_THRESHOLD_BYTES").unwrap_or("1MB");
        let threshold = parse_cli(threshold)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or("invalid --rdma-threshold or RDMA_THRESHOLD_BYTES")?;
        let timeout = self
            .rdma_timeout_ms
            .or(env.parse("RDMA_TIMEOUT_MS", self.rdma_timeout_ms.is_none())?)
            .unwrap_or(30_000);
        let mode = text(&self.rdma_pool_shortfall, env, "RDMA_POOL_SHORTFALL").unwrap_or("fail");
        if !matches!(mode, "fail" | "warn") {
            return Err("--rdma-pool-shortfall or RDMA_POOL_SHORTFALL must be fail or warn".into());
        }
        let copies = self
            .rdma_copy_threads
            .or(env.parse("RDMA_COPY_THREADS", self.rdma_copy_threads.is_none())?)
            .unwrap_or(1);
        if copies == 0 {
            return Err("--rdma-copy-threads or RDMA_COPY_THREADS must be at least 1".into());
        }
        if text(&self.rdma_log_level, env, "RDMA_LOG_LEVEL").is_some() {
            warnings.push("the RDMA log level has no effect in this engine".into());
        }
        let mut args = vec![
            "--storage-rdma-enabled=true".to_owned(),
            format!("--storage-rdma-thresholdBytes={threshold}"),
            format!("--storage-rdma-timeoutMs={timeout}"),
            format!("--storage-rdma-poolShortfall={mode}"),
            format!("--storage-rdma-copyThreads={copies}"),
            format!("--storage-rdma-device={device}"),
            format!("--storage-rdma-localIp={address}"),
        ];
        for (key, flag, name, default) in [
            (
                "fallback",
                self.rdma_fallback,
                "RDMA_FALLBACK_ENABLED",
                false,
            ),
            (
                "allowMissingBytesHeader",
                self.rdma_allow_missing_bytes_header,
                "RDMA_ALLOW_MISSING_BYTES_HEADER",
                false,
            ),
            (
                "bufferPool",
                self.rdma_buffer_pool,
                "RDMA_BUFFER_POOL",
                true,
            ),
        ] {
            let value = switch(flag, env, name)?.unwrap_or(default);
            args.push(format!("--storage-rdma-{key}={value}"));
        }
        if let Some(bytes) = self.rdma_pool_budget {
            args.push(format!("--storage-rdma-poolBudget={bytes}"));
        }
        Ok(args)
    }
}
