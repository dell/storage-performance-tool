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
pub use scenario::{
    Allowed, PreparedStep, Resolved, Scenario, StepError, ValidatedStep, distributed,
};
use spt_build_info::EngineBuildInfo;
use spt_config::Config;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// Why a step has ended that nothing but the cancellation of its run has
/// stopped.
pub const CANCELLED: &str = "run cancelled";

/// The same with operations that have neither succeeded nor failed.
const UNRECONCILED: &str = "run cancelled with unreconciled operations";

/// Whether a step of a cancelled run says with this only that it has stopped.
/// What was under way then says so in its own words.
pub fn is_cancellation(error: &str) -> bool {
    let preparations = ["preparation", "start", "input"];
    let mut stopped = preparations.iter().map(|what| format!(" {what} cancelled"));
    ["cancelled", CANCELLED, spt_js::CANCELLED].contains(&error)
        || stopped.any(|end| error.ends_with(&end))
}

/// The error of a step for its script, which has a text of its own for a
/// cancellation.
pub fn to_script(error: String, cancel: &AtomicBool) -> String {
    match cancel.load(Relaxed) && is_cancellation(&error) {
        true => spt_js::CANCELLED.into(),
        false => error,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_script_knows_a_cancellation_from_a_failure() {
        let (running, cancelled) = (AtomicBool::new(false), AtomicBool::new(true));
        for text in [
            CANCELLED,
            "cancelled",
            "inventory preparation cancelled",
            "worker preparation cancelled",
        ] {
            assert_eq!(to_script(text.into(), &cancelled), spt_js::CANCELLED);
        }
        for (text, cancel) in [
            (UNRECONCILED, &cancelled),
            ("item.type data is required, not cancelled", &cancelled),
            (spt_cluster::fleet::UNSEARCHED, &cancelled),
            ("run cancelled: no successful operations", &cancelled),
            ("worker preparation cancelled", &running),
        ] {
            assert_eq!(to_script(text.into(), cancel), text);
        }
    }
}
