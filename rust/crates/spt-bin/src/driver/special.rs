//! Steps about the tags of objects, or about their versions.
use serde_json::Value;
use spt_core::{OpType, StepKind, range::Policy};

/// Refuse what the requests for tags cannot do. Versions are only names.
pub(crate) fn validate(v: &Value, op: OpType, kind: StepKind) -> Result<(), String> {
    let tags = has_tags(v);
    if op == OpType::Update && !tags {
        return Err("load.op.type=update only replaces the tags of objects, which needs storage.object.tagging.enabled=true and an S3 driver".into());
    }
    if !tags || op == OpType::Noop {
        return Ok(());
    }
    if kind == StepKind::Mixed {
        return Err("object tagging is not supported for mixed steps".into());
    }
    if !matches!(op, OpType::Read | OpType::Update | OpType::Delete) {
        let op = op.as_str();
        return Err(format!("object tagging is not supported for {op}"));
    }
    for (wrong, rule) in [
        (spt_core::uses_rdma(v), "storage.driver.type=s3"),
        (
            v["storage"]["integrity"]["mode"] == "metadata",
            "storage.integrity.mode=none",
        ),
        (
            Policy::from_config(v)?.is_some(),
            "reads without load.op.read.range",
        ),
    ] {
        if wrong {
            return Err(format!("storage.object.tagging.enabled=true needs {rule}"));
        }
    }
    Ok(())
}

/// Whether the requests are for the tags of objects.
pub(crate) fn has_tags(v: &Value) -> bool {
    spt_core::uses_s3(v) && v["storage"]["object"]["tagging"]["enabled"] == true
}

/// Whether an answer can name the version of an object.
pub(crate) fn has_versions(v: &Value) -> bool {
    let storage = &v["storage"];
    spt_core::uses_s3(v)
        && (storage["object"]["versioning"] == true
            // As Mongoose called it.
            || storage["net"]["http"]["versioning"] == true)
}

/// Whether the operations move no data of objects, so that no amount of it
/// ends the step.
pub(crate) fn is_bodyless(v: &Value, op: OpType) -> bool {
    match op {
        OpType::Create => false,
        OpType::Read => has_tags(v) || (spt_core::uses_s3(v) && spt_core::reads_metadata_only(v)),
        _ => true,
    }
}
