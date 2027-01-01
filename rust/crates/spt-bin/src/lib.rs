//! Single-node runner and distributed step planning and collection. Process options, listeners, signals and the
//! terminal belong to the executable. The caller supplies cancellation and a
//! metrics sink. A prepared step owns its validated inputs and runs once.
mod artifacts;
mod driver;
mod scenario;
mod settings;
mod shuffle;

pub use driver::{deletes::evidence::has_left, integrity::damaged};
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
pub use scenario::participant;
pub use scenario::{PreparedStep, Resolved, Scenario, StepError, ValidatedStep, distributed};
use spt_build_info::EngineBuildInfo;
use spt_config::Config;

/// Why a step has ended that nothing but the cancellation of its run has
/// stopped.
pub const CANCELLED: &str = "run cancelled";

/// The same with operations that have neither succeeded nor failed.
const UNRECONCILED: &str = "run cancelled with unreconciled operations";

/// The error of a step for its script, which has a text of its own for a
/// cancellation.
pub fn to_script(error: String) -> String {
    match &*error {
        CANCELLED => spt_js::CANCELLED.into(),
        _ => error,
    }
}

pub fn build() -> EngineBuildInfo {
    let features = [
        "dummy-mock",
        "fs",
        "js",
        "s3",
        #[cfg(feature = "s3-aws")]
        "s3-aws",
        #[cfg(all(
            feature = "rdma",
            target_os = "linux",
            target_env = "gnu",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        "s3-rdma",
        #[cfg(feature = "s3-tables")]
        "s3-tables",
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        "worker-session",
    ];
    EngineBuildInfo::current(features.map(String::from).to_vec())
}

/// A script can replace the base step, so only validate explicit size options
/// here. The full configuration is checked again after each final overlay.
pub fn validate_sizes(config: &Config) -> Result<(), String> {
    let v = config.values();
    settings::byte_limit(v)?;
    spt_data::ItemPlan::validate_sizes(v)
}
