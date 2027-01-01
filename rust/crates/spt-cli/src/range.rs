//! `spt run read --range-size`: read a part of each object instead of all.
use crate::{Workload, parts::Parts, storage::Target};
use serde_json::{Value, json};
use spt_core::{range::Policy, size::parse_whole};

#[derive(clap::Args)]
pub(super) struct RangeFlags {
    /// Read only this many bytes of each object, e.g. 64KiB, over HTTP.
    #[arg(long, value_name = "SIZE")]
    pub range_size: Option<String>,
    /// Start every read at this offset. Without it, each starts at a random one.
    #[arg(long, value_name = "OFFSET")]
    pub range_offset: Option<String>,
    /// Use only offsets that are a multiple of this (default 1).
    #[arg(long, value_name = "SIZE")]
    pub range_align: Option<String>,
}

fn bytes(flag: &str, text: Option<&str>) -> Result<Option<u64>, String> {
    let Some(text) = text else {
        return Ok(None);
    };
    if text.trim().is_empty() {
        return Err(format!("--{flag} must not be empty"));
    }
    let bytes = parse_whole(text);
    bytes
        .map(Some)
        .ok_or_else(|| format!("invalid --{flag}. Use whole bytes or a binary size such as 64KiB"))
}

impl RangeFlags {
    /// What `load.op.read.range` of the read phase has to be. The engine
    /// `overrides` apply to all phases.
    pub fn settings(
        &self,
        workload: Workload,
        target: Option<&Target>,
        parts: &Parts,
        overrides: &[String],
    ) -> Result<Option<Value>, String> {
        let size = bytes("range-size", self.range_size.as_deref())?;
        let offset = bytes("range-offset", self.range_offset.as_deref())?;
        let align = bytes("range-align", self.range_align.as_deref())?;
        let Some(size) = size else {
            return if offset.is_some() || align.is_some() {
                Err("--range-offset and --range-align require --range-size".into())
            } else {
                Ok(None)
            };
        };
        if workload != Workload::Read {
            return Err("--range-size supports only the read workload".into());
        }
        if target.is_none_or(|target| target.driver != "s3") {
            return Err(
                "--range-size needs the default S3 driver, without --use-rdma or --s3-driver aws"
                    .into(),
            );
        }
        if parts.conflicts {
            return Err("--range-size conflicts with --part-size (SPT_PART_SIZE)".into());
        }
        if overrides
            .iter()
            .any(|arg| arg.starts_with("--load-op-read-range"))
        {
            return Err("use --range-size, --range-offset and --range-align instead of load.op.read.range overrides, which also apply to the seed and the cleanup".into());
        }
        let policy = Policy::new(size, offset, align.unwrap_or(1))
            .map_err(|reason| format!("invalid range: {reason}"))?;
        let mut range = json!({
            "size": policy.length().to_string(),
            "align": policy.alignment().to_string(),
        });
        if let Some(offset) = policy.offset() {
            range["offset"] = json!(offset.to_string());
        }
        Ok(Some(range))
    }
}
