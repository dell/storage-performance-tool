mod download;

use std::fs::File;

/// The executable of a release, in a file that has no name.
pub(super) fn extract(asset: &str, sums: &str, archive: &[u8]) -> Result<File, &'static str> {
    spt_release::verify(asset, sums, archive)?;
    let mut file = tempfile::tempfile().map_err(|_| "cannot create temporary worker file")?;
    spt_release::extract(asset, archive, &mut file)?;
    Ok(file)
}
