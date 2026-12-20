//! In-process single-node runner. Process options, listeners, signals and the
//! terminal belong to the executable. The caller supplies cancellation and a
//! metrics sink. A prepared step owns its validated inputs and runs once.
mod artifacts;
mod driver;
mod scenario;
mod settings;
mod shuffle;

pub use scenario::{PreparedStep, Scenario, StepError};
use spt_build_info::EngineBuildInfo;
use spt_config::Config;

pub fn build() -> EngineBuildInfo {
    EngineBuildInfo::current(["dummy-mock", "js", "s3"].map(String::from).to_vec())
}

/// A script can replace the base step, so only validate explicit size options
/// here. The full configuration is checked again after each final overlay.
pub fn validate_sizes(config: &Config) -> Result<(), String> {
    let v = config.values();
    settings::byte_limit(v)?;
    if v["item"]["data"]["size"]
        .as_str()
        .is_some_and(|s| spt_core::size::parse_engine(s).is_none())
    {
        return Err("invalid fixed item.data.size".into());
    }
    Ok(())
}
