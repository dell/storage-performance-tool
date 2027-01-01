//! Steps that work on Iceberg tables in S3 Tables, and not on objects. The
//! settings say what an operation does, whatever type it has.
use super::split;
use crate::artifacts::Note;
use serde_json::Value;
use spt_core::{OpType, StepKind};
use std::{fs, io, path::Path};

#[cfg(feature = "s3-tables")]
mod lanes;
#[cfg(feature = "s3-tables")]
pub(crate) use lanes::{Merged, Tables, run};
#[cfg(not(feature = "s3-tables"))]
mod missing;
#[cfg(not(feature = "s3-tables"))]
pub(crate) use missing::{Merged, Tables, run};

/// What a step did, in one line.
pub(crate) const METRICS: &str = "tables.metrics.log";

/// Refuse what nothing does here, and v5 ignores.
pub(crate) fn validate(v: &Value, op: OpType, kind: StepKind) -> Result<(), String> {
    if !spt_core::uses_tables(v) {
        return Ok(());
    }
    let (item, storage) = (&v["item"], &v["storage"]);
    let object = &storage["object"];
    let versions = [&object["versioning"], &storage["net"]["http"]["versioning"]];
    let has_list = |side: &str| {
        let file = item[side]["file"].as_str();
        file.is_some_and(|file| !file.trim().is_empty())
    };
    let refusal = if kind == StepKind::Mixed || kind.several() {
        "needs a step of its own"
    } else if !matches!(op, OpType::Create | OpType::Noop) {
        "needs load.op.type=create or noop, and storage.s3tables.opMode says what that does"
    } else if has_list("input") || has_list("output") {
        "has no objects for item.input.file or item.output.file"
    } else if split::are_asked(v, OpType::Create)? {
        "writes whole files and needs item.data.ranges.threshold=0"
    } else if versions.iter().any(|on| **on == true) || object["tagging"]["enabled"] == true {
        "has no versions or tags of objects"
    } else if storage["checksum"]["enabled"] == true {
        "has no checksums"
    } else if spt_core::reads_metadata_only(v) {
        "needs storage.net.http.read.metadata.only=false"
    } else if spt_core::has_users(v) {
        "has one user and not those of storage.auth.file"
    } else {
        return Ok(());
    };
    Err(format!("the s3-tables storage driver {refusal}"))
}
