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
    Allowed, PreparedStep, Resolved, Scenario, StepError, ValidatedStep, beside, distributed,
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
/// What was under way then says so in its own words, and its callers may say
/// before that what it was. Errors about settings are never a cancellation.
pub fn is_cancellation(error: &str) -> bool {
    let reason = error.rsplit(": ").next().unwrap_or_default();
    [
        "cancelled",
        CANCELLED,
        spt_js::CANCELLED,
        "inventory preparation cancelled",
        "worker preparation cancelled",
        "worker input cancelled",
        "worker start cancelled",
        "RDMA preparation cancelled",
    ]
    .contains(&reason)
}

/// The error of a step that has begun to prepare, for its script. A script
/// has a text of its own for a cancellation.
pub fn to_script(error: StepError, cancel: &AtomicBool) -> String {
    match error {
        StepError::Execution(e) if cancel.load(Relaxed) && is_cancellation(&e) => {
            spt_js::CANCELLED.into()
        }
        error => error.message(),
    }
}

pub fn build() -> EngineBuildInfo {
    // scripts/package.py looks for them in executables for other platforms.
    macro_rules! feature {
        ($name:literal) => {{
            std::hint::black_box(concat!("spt-feature-mark ", $name, ";"));
            $name
        }};
    }
    let features = [
        feature!("dummy-mock"),
        feature!("fs"),
        feature!("js"),
        feature!("s3"),
        #[cfg(feature = "s3-aws")]
        feature!("s3-aws"),
        #[cfg(all(
            feature = "rdma",
            target_os = "linux",
            target_env = "gnu",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        feature!("s3-rdma"),
        #[cfg(feature = "s3-tables")]
        feature!("s3-tables"),
        #[cfg(all(
            target_os = "linux",
            any(target_arch = "x86_64", target_arch = "aarch64")
        ))]
        feature!("worker-session"),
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
            "load 1: cancelled",
            "MixedLoad: seed items file could not be read: cancelled",
            "cannot commit the integrity manifest: cancelled",
        ] {
            let error = StepError::Execution(text.into());
            assert_eq!(to_script(error, &cancelled), spt_js::CANCELLED);
        }
        for (text, cancel) in [
            (UNRECONCILED, &cancelled),
            ("item.type data is required, not cancelled", &cancelled),
            (spt_cluster::fleet::UNSEARCHED, &cancelled),
            (spt_cluster::fleet::MISSED, &cancelled),
            ("run cancelled: no successful operations", &cancelled),
            ("worker preparation cancelled", &running),
        ] {
            let error = StepError::Execution(text.into());
            assert_eq!(to_script(error, cancel), text);
        }
        let settings = StepError::Configuration("no such setting: cancelled".into());
        assert_eq!(
            to_script(settings, &cancelled),
            "no such setting: cancelled"
        );
    }
}
