use super::Environment;
use crate::args::switch;
use crate::nic_plan::pool_budget;
use std::path::PathBuf;

#[derive(Clone, Copy, clap::ValueEnum, Default)]
pub enum Workload {
    #[default]
    Write,
    Read,
    Mixed,
    Delete,
}

#[derive(clap::Args, Default)]
pub struct Pools {
    /// Read worker memory and preview NIC pool charges without accessing storage.
    #[arg(long)]
    pub capacity: bool,
    /// Check RDMA device attachment as well as the IPv4 plan.
    #[arg(long,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true")]
    pub use_rdma: Option<bool>,
    /// Check a positive pool budget against each selected worker's capacity.
    #[arg(long,value_name="SIZE",value_parser=pool_budget)]
    pub rdma_pool_budget: Option<u64>,
    /// Report a shortfall as fail (default) or warn. Neither raises the budget.
    #[arg(long,value_parser=["warn","fail"])]
    pub rdma_pool_shortfall: Option<String>,
    /// Workload for the pool estimate.
    #[arg(long, value_enum)]
    pub workload: Option<Workload>,
    /// Fixed object size or range for generated operations.
    #[arg(long, value_parser=size_range)]
    pub object_size: Option<[u64; 2]>,
    /// Multipart transfer size.
    #[arg(long,value_parser=pool_budget)]
    pub part_size: Option<u64>,
    #[arg(long)]
    pub mpu_concurrent_objects: Option<u32>,
    #[arg(long)]
    pub mpu_concurrent_parts: Option<u32>,
    /// Item sizes for a read or delete workload. Read only on the controller.
    #[arg(long)]
    pub items_file: Option<PathBuf>,
    /// Read-side item sizes for a mixed workload. Read only on the controller.
    #[arg(long)]
    pub read_items_file: Option<PathBuf>,
    /// Minimum transfer size for RDMA, default 1MB, 0 includes every size
    /// (RDMA_THRESHOLD_BYTES).
    #[arg(long, value_name = "SIZE")]
    pub rdma_threshold: Option<String>,
    /// The threshold after the environment has been applied.
    #[arg(skip)]
    pub threshold_bytes: u64,
    /// Whether the run reuses and pre-warms its buffers (RDMA_BUFFER_POOL).
    #[arg(long,action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true")]
    pub rdma_buffer_pool: Option<bool>,
}

fn size_range(value: &str) -> Result<[u64; 2], &'static str> {
    // Distribution bias changes the frequency of each size, not the bounds.
    let (lo, hi) = match value.split_once('-') {
        None => (value, value),
        Some((lo, upper)) => {
            let hi = if let Some((hi, bias)) = upper.split_once(',') {
                // Java accepts a floating-point suffix on the bias.
                let bias = bias.trim();
                let number = bias.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(bias);
                number
                    .parse::<f64>()
                    .map_err(|_| "invalid size range bias")?;
                hi
            } else {
                upper
            };
            (lo, hi)
        }
    };
    let size = |s| spt_core::size::parse_cli(s).ok_or("invalid object size");
    let range = [size(lo)?, size(hi)?];
    if range[0] > range[1] || range[1] > i64::MAX as u64 {
        return Err("invalid size range");
    }
    Ok(range)
}

impl Pools {
    pub fn rdma(&self) -> bool {
        self.use_rdma == Some(true)
    }
    pub fn requested(&self) -> bool {
        self.capacity || self.rdma_pool_budget.is_some() || self.rdma()
    }
    pub(super) fn resolve(&mut self, env: &Environment, selection: bool) -> Result<(), String> {
        if self.use_rdma.is_none() {
            self.use_rdma = Some(switch(None, env, "SPT_RDMA")?.unwrap_or(false));
        }
        if self.rdma() && !selection {
            return Err("--use-rdma needs a NIC Set".into());
        }
        let sizing = self.object_size.is_some()
            || self.read_items_file.is_some()
            || self.items_file.is_some();
        let tuning = self.workload.is_some()
            || self.part_size.is_some()
            || self.mpu_concurrent_objects.is_some()
            || self.mpu_concurrent_parts.is_some()
            || self.rdma_threshold.is_some()
            || self.rdma_pool_shortfall.is_some()
            || self.rdma_buffer_pool.is_some();
        if (sizing || tuning) && (!selection || !self.requested()) {
            return Err("pool preview needs a NIC Set and --capacity or --use-rdma".into());
        }
        if self.items_file.is_some()
            && !matches!(self.workload, Some(Workload::Read | Workload::Delete))
            || self.read_items_file.is_some() && !matches!(self.workload, Some(Workload::Mixed))
        {
            return Err("item file does not match the preview workload".into());
        }
        if self.requested() {
            let mode = self
                .rdma_pool_shortfall
                .as_deref()
                .or(env.get("RDMA_POOL_SHORTFALL"))
                .unwrap_or("fail");
            if !matches!(mode, "fail" | "warn") {
                return Err("invalid RDMA pool shortfall policy".into());
            }
            self.rdma_pool_shortfall = Some(mode.to_owned());
        }
        if sizing || self.rdma_threshold.is_some() {
            self.threshold_bytes = crate::rdma::threshold(&self.rdma_threshold, env)?;
        }
        if sizing {
            // Preview what a run in this environment would do.
            self.rdma_buffer_pool = switch(self.rdma_buffer_pool, env, "RDMA_BUFFER_POOL")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_explicit_range_can_have_a_numeric_bias() {
        for value in [
            "1,5MiB",
            "0-4,5MiB",
            "1,5MiB-4MiB",
            "1KB,2",
            "1MiB,64MiB",
            "1MiB-4MiB,bogus",
            "1MiB-4MiB,",
            "1MiB-4MiB,2,3",
        ] {
            assert!(size_range(value).is_err(), "{value}");
        }
        for bias in ["2", "2d", " 0.5", "-1", "NaN"] {
            assert_eq!(
                size_range(&format!("1KiB-1MiB,{bias}")),
                Ok([1024, 1 << 20])
            );
        }
    }
}
