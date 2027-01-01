//! What a run leaves for its reader: `index.json`, `spt_run_params.json` and a
//! summary of its steps. Also reads the results directories of v5, which has
//! the same files but keeps those of all steps side by side.
mod evidence;
mod identity;
mod index;
mod params;
mod render;
mod rows;
mod runs;
mod settings;
mod summary;
#[cfg(test)]
mod tests;
mod text;

pub use identity::{Build, Identity, Node};
pub use index::{Digests, File, Index, Integrity, PhaseDigests, StepFiles, stamp};
pub use params::{DriverStats, Host, Launcher, Lifecycle, Params, Phase, Workload};
pub use runs::{is_run, runs};
pub use summary::{Summary, failures};

use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub const INDEX: &str = "index.json";
pub const PARAMS: &str = "spt_run_params.json";
pub const ENGINES: &str = "engine.info.json";

/// Numbers of damaged files can be too large for a sum.
fn sum(numbers: impl IntoIterator<Item = u64>) -> u64 {
    numbers.into_iter().fold(0, u64::saturating_add)
}

/// Where a run keeps its summary.
pub fn stored(root: &Path) -> PathBuf {
    root.join(format!("spt_{}_results_summary.txt", run_name(root)))
}

/// A run is known by the name of its results directory.
fn run_name(root: &Path) -> String {
    let name = root.canonicalize().unwrap_or_else(|_| root.to_owned());
    let name = name.file_name().unwrap_or(root.as_os_str());
    name.to_string_lossy().into_owned()
}

/// The content of a file of a run. A pipe in its place could have no end, and
/// nothing that a run writes for its summary is that large.
pub fn read(path: &Path) -> io::Result<Vec<u8>> {
    const MOST: u64 = 64 << 20;
    let data = path.metadata()?;
    if !data.is_file() || data.len() > MOST {
        return Err(io::Error::other("it is no file of a run"));
    }
    fs::read(path)
}

/// A file below `root` that an index or a setting names. None if the name
/// leads elsewhere or there is no regular file, as a pipe may have no end.
fn regular(root: &Path, name: &str) -> Option<PathBuf> {
    let name = Path::new(name);
    let plain = |part| matches!(part, std::path::Component::Normal(_));
    let path = root.join(name);
    (name.components().all(plain) && path.is_file()).then_some(path)
}
