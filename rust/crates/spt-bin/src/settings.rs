//! Convert the merged Java-compatible tree once, before opening a driver.
use crate::driver::special::is_bodyless;
use serde_json::Value;
use spt_core::{OpType, StepKind};
use spt_engine::Limits;
use std::time::Duration;

/// The operation of the step. A mixed one has several, and the other settings
/// apply to the objects that it creates, or reads when it creates none.
pub fn operation(v: &Value, kind: StepKind) -> Result<OpType, String> {
    let name = v["load"]["op"]["type"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase();
    if kind == StepKind::Mixed {
        // The weights say what the step does, but v5 checks the name as well.
        const NAMES: [&str; 7] = ["create", "read", "update", "delete", "list", "stat", "noop"];
        if !NAMES.contains(&name.as_str()) {
            return Err(format!(
                "MixedLoad: load.op.type must be one of {}",
                NAMES.join(", ")
            ));
        }
        return crate::driver::mixed::operation(v);
    }
    match name.as_str() {
        "create" => Ok(OpType::Create),
        "read" => Ok(OpType::Read),
        "noop" => Ok(OpType::Noop),
        "delete" => Ok(OpType::Delete),
        "list" => Ok(OpType::List),
        "stat" => Ok(OpType::Stat),
        "update" => Ok(OpType::Update),
        _ => Err("unsupported native load.op.type".into()),
    }
}

fn number(v: &Value, key: &str) -> Result<u64, String> {
    v.as_u64()
        .or_else(|| v.as_str()?.parse().ok())
        .ok_or_else(|| format!("{key} requires a non-negative integer"))
}

pub fn byte_limit(v: &Value) -> Result<u64, String> {
    let size = &v["load"]["step"]["limit"]["size"];
    size.as_i64()
        .and_then(|n| u64::try_from(n).ok())
        .or_else(|| spt_core::size::parse_engine(size.as_str()?))
        .ok_or_else(|| "invalid load.step.limit.size".to_owned())
}

/// Whether a load of a pipeline ends after some number of its objects.
pub fn is_limited(v: &Value) -> bool {
    let reads = || {
        let op = operation(v, StepKind::Pipeline);
        op == Ok(OpType::Read) && !is_bodyless(v, OpType::Read)
    };
    limits(v).is_ok_and(|limits| limits.count.is_some())
        || (byte_limit(v).is_ok_and(|limit| limit > 0) && reads())
}

/// How many threads a load has if nobody says so, unless its host has fewer.
pub const DEFAULT_SHARDS: usize = 4;

pub fn limits(v: &Value) -> Result<Limits, String> {
    let op = &v["load"]["op"];
    let step = &v["load"]["step"];
    let driver = &v["storage"]["driver"];
    let concurrency = number(
        &driver["limit"]["concurrency"],
        "storage.driver.limit.concurrency",
    )? as usize;
    let threads = number(&driver["threads"], "storage.driver.threads")? as usize;
    let shards = if threads == 0 {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .min(DEFAULT_SHARDS)
    } else {
        threads
    };
    let cap = number(&op["limit"]["count"], "load.op.limit.count")?;
    let count = (cap != 0).then_some(cap);
    let time = &step["limit"]["time"];
    let duration = time
        .as_u64()
        .map(Duration::from_secs)
        .or_else(|| spt_core::parse_duration(time.as_str()?))
        .ok_or("invalid load.step.limit.time")?;
    let fails = number(&op["limit"]["fail"]["count"], "load.op.limit.fail.count")?;
    let rate = op["limit"]["rate"]
        .as_f64()
        .filter(|n| *n >= 0.0 && n.is_finite())
        .ok_or("invalid load.op.limit.rate")?;
    let drain = number(&op["wait"]["limit"], "load.op.wait.limit")?;
    let mut limits = Limits {
        concurrency,
        shards,
        count,
        duration: (!duration.is_zero()).then_some(duration),
        rate,
        fail_limit: (fails != 0).then_some(fails),
        drain: Duration::from_secs(drain),
    };
    #[cfg(feature = "s3-aws")]
    if spt_core::uses_sdk(v)
        && let Some(most) = spt_driver_s3_aws::stop_timeout(v)?
    {
        limits.drain = limits.drain.min(most);
    }
    limits.validate()?;
    Ok(limits)
}

pub fn verify(v: &Value, trusted: bool, kind: StepKind) -> Result<(), String> {
    // Cargo unifies the configuration crate's optional schema profiles when
    // testing the whole workspace. Only dispatch drivers linked in this binary.
    let driver = v["storage"]["driver"]["type"].as_str();
    if !matches!(driver, Some("dummy-mock" | "fs" | "s3" | "s3-rdma"))
        && !(cfg!(feature = "s3-aws") && spt_core::uses_sdk(v))
        && !(cfg!(feature = "s3-tables") && spt_core::uses_tables(v))
    {
        return Err("storage driver unavailable in the native single-node build".into());
    }
    if v.pointer("/load/step/node/addrs")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty())
        || v["run"]["node"] == true
    {
        return Err("distributed execution is unavailable in this native build".into());
    }
    for key in [
        "/item/data/input/file",
        "/item/data/ranges/fixed",
        "/item/data/ranges/concat",
    ] {
        if let Some(value) = v.pointer(key)
            && !value.is_null()
            && value != ""
        {
            return Err(format!("unsupported native setting {key}"));
        }
    }
    // Only reads of ranges can be repeated.
    if v["load"]["op"]["retry"] == true && spt_core::range::Policy::from_config(v)?.is_none() {
        return Err("unsupported native setting /load/op/retry".into());
    }
    for key in [
        "/item/data/verify",
        "/load/op/limit/fail/rate",
        "/load/op/output/duplicates",
        "/load/op/recycle/content/update",
        "/output/metrics/trace/persist",
        "/output/metrics/timing/persist",
    ] {
        if v.pointer(key) == Some(&Value::Bool(true)) {
            return Err(format!("unsupported native setting {key}"));
        }
    }
    for key in ["/item/output/delay", "/output/metrics/threshold"] {
        // The delay is for the next load. The last one has the setting of
        // the step, but nothing to delay.
        if kind == StepKind::Pipeline && key == "/item/output/delay" {
            continue;
        }
        if let Some(value) = v.pointer(key)
            && value.as_f64() != Some(0.0)
            && value != "0"
        {
            return Err(format!("unsupported native setting {key}"));
        }
    }
    if v["load"]["op"]["wait"]["finish"] == false {
        return Err("native runs require load.op.wait.finish".into());
    }
    if v["item"]["data"]["ranges"]["random"] != 0 {
        return Err("native range operation unavailable".into());
    }
    if !trusted {
        if v["item"]["data"]["input"]["layer"]["size"] != "4MB"
            || v["storage"]["driver"]["limit"]["concurrency"]
                .as_u64()
                .is_none_or(|n| !(1..=4096).contains(&n))
            || v["storage"]["driver"]["threads"]
                .as_u64()
                .is_none_or(|n| n > 32)
        {
            return Err("node request exceeds native worker resource limits".into());
        }
        let deletes = &v["load"]["op"]["delete"]["input"]["file"];
        // A node request cannot choose a host file, reuse daemon credentials
        // against another endpoint, or cause outbound traffic.
        if v["storage"]["driver"]["type"] != "dummy-mock"
            || !v["item"]["input"]["file"].is_null()
            || !v["item"]["output"]["file"].is_null()
            || spt_core::has_users(v)
            || !(deletes.is_null() || deletes == "")
            || !v["run"]["scenario"].is_null()
        {
            return Err("node requests support inline mock scenarios without host files".into());
        }
    }
    Ok(())
}
