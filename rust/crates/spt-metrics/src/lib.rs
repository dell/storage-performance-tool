//! Shared histogram bounds and file format for native and experimental runs.
pub mod native;

#[cfg(feature = "bakeoff")]
mod bakeoff;
#[cfg(feature = "bakeoff")]
pub use bakeoff::*;

pub const HIST_MIN_US: u64 = 1;
pub const HIST_MAX_US: u64 = 3_600_000_000;
pub const HIST_SIGFIG: u8 = 2;

pub const METRICS_CSV_HEADER: &str = "DateTimeISO8601,OpType,Concurrency,NodeCount,ConcurrencyCurr,ConcurrencyMean,CountSucc,CountFail,Size,StepDuration[s],DurationSum[s],TPAvg[op/s],TPLast[op/s],BWAvg[MiB/s],BWLast[MiB/s],DurationAvg[us],DurationMin[us],DurationLoQ[us],DurationMed[us],DurationHiQ[us],DurationMax[us],LatencyAvg[us],LatencyMin[us],LatencyLoQ[us],LatencyMed[us],LatencyHiQ[us],LatencyMax[us]";
