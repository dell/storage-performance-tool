//! Steps about the tags of objects, or about their versions.
use serde_json::Value;
use spt_core::{OpType, StepKind, range::Policy};

/// Refuse what the requests for tags cannot do.
pub(crate) fn validate(v: &Value, op: OpType, kind: StepKind) -> Result<(), String> {
    let tags = has_tags(v);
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
        (spt_core::in_metadata_mode(v), "storage.integrity.mode=none"),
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

/// Whether the requests are for the tags of objects. As in v5, those of the
/// AWS SDK write objects that have tags.
pub(crate) fn has_tags(v: &Value) -> bool {
    spt_core::uses_s3(v)
        && !spt_core::uses_sdk(v)
        && v["storage"]["object"]["tagging"]["enabled"] == true
}

/// Whether the operations move no data of objects, so that no amount of it
/// ends the step.
pub(crate) fn is_bodyless(v: &Value, op: OpType) -> bool {
    match op {
        _ if spt_core::uses_tables(v) => v["storage"]["s3tables"]["opMode"] != "tableWrite",
        OpType::Create => false,
        OpType::Update => has_tags(v),
        OpType::Read => has_tags(v) || (spt_core::uses_s3(v) && spt_core::reads_metadata_only(v)),
        _ => true,
    }
}
