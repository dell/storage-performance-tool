//! Convert the merged Java-compatible tree once, before opening a driver.
use serde_json::Value;
use spt_core::OpType;
use spt_engine::Limits;
use std::time::Duration;

pub fn operation(v: &Value) -> Result<OpType, String> {
    match v["load"]["op"]["type"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "create" => Ok(OpType::Create),
        "read" => Ok(OpType::Read),
        "noop" => Ok(OpType::Noop),
        "delete" => Ok(OpType::Delete),
        _ => Err("unsupported native load.op.type".into()),
    }
}

fn number(v: &Value, key: &str) -> Result<u64, String> {
    v.as_u64()
        .or_else(|| v.as_str()?.parse().ok())
        .ok_or_else(|| format!("{key} requires a non-negative integer"))
}

fn quantity(v: &Value, units: &[(&str, u64)], key: &str) -> Result<u64, String> {
    if let Some(n) = v.as_u64() {
        return Ok(n);
    }
    let text = v.as_str().unwrap_or("").trim().to_ascii_lowercase();
    let (num, unit) = text.split_at(
        text.find(|c: char| !c.is_ascii_digit())
            .unwrap_or(text.len()),
    );
    let scale = units
        .iter()
        .find(|(s, _)| *s == unit.trim())
        .map(|(_, scale)| *scale);
    num.parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(scale?))
        .ok_or_else(|| format!("invalid {key}"))
}

pub fn limits(v: &Value, finite: Option<u64>, item_size: usize) -> Result<Limits, String> {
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
            .min(4)
    } else {
        threads
    }
    .min(concurrency);
    let cap = number(&op["limit"]["count"], "load.op.limit.count")?;
    let mut count = (cap != 0).then_some(cap);
    if finite == Some(0) {
        return Err("empty item input".into());
    }
    if op["recycle"]["mode"] != true
        && let Some(n) = finite
    {
        count = Some(count.map_or(n, |max| max.min(n)));
    }
    let bytes = quantity(
        &step["limit"]["size"],
        &[
            ("", 1),
            ("b", 1),
            ("kb", 1 << 10),
            ("mb", 1 << 20),
            ("gb", 1 << 30),
            ("tb", 1 << 40),
        ],
        "load.step.limit.size",
    )?;
    if bytes > 0 {
        if item_size == 0 || finite.is_some() {
            return Err("size limit requires fixed-size generated items".into());
        }
        let n = bytes.div_ceil(item_size as u64);
        count = Some(count.map_or(n, |max| max.min(n)));
    }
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
    if !(1..=65536).contains(&concurrency) || !(1..=256).contains(&shards) || drain > 86400 {
        return Err("invalid native concurrency, thread or drain limit".into());
    }
    Ok(Limits {
        concurrency,
        shards,
        count,
        duration: (!duration.is_zero()).then_some(duration),
        rate,
        fail_limit: (fails != 0).then_some(fails),
        drain: Duration::from_secs(drain),
    })
}

pub fn verify(v: &Value, trusted: bool) -> Result<(), String> {
    // Cargo unifies the configuration crate's optional schema profiles when
    // testing the whole workspace. Only dispatch drivers linked in this binary.
    if !matches!(
        v["storage"]["driver"]["type"].as_str(),
        Some("dummy-mock" | "s3")
    ) {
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
        "/storage/auth/file",
        "/item/data/input/file",
        "/item/data/ranges/fixed",
        "/item/data/ranges/concat",
        "/load/op/read/range/size",
        "/load/op/read/range/offset",
    ] {
        if let Some(value) = v.pointer(key)
            && !value.is_null()
            && value != ""
        {
            return Err(format!("unsupported native setting {key}"));
        }
    }
    for key in [
        "/item/data/verify",
        "/load/op/retry",
        "/load/op/limit/fail/rate",
        "/load/op/output/duplicates",
        "/load/op/recycle/content/update",
        "/output/metrics/trace/persist",
        "/output/metrics/timing/persist",
        "/load/op/delete/standalone",
    ] {
        if v.pointer(key) == Some(&Value::Bool(true)) {
            return Err(format!("unsupported native setting {key}"));
        }
    }
    for key in [
        "/item/data/ranges/threshold",
        "/item/output/delay",
        "/output/metrics/threshold",
    ] {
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
    if v["storage"]["integrity"]["mode"] != "none" || v["item"]["data"]["ranges"]["random"] != 0 {
        return Err("native integrity or range operation unavailable".into());
    }
    if !trusted {
        if v["item"]["data"]["input"]["layer"]["size"] != "4MB"
            || v["storage"]["driver"]["limit"]["concurrency"]
                .as_u64()
                .is_none_or(|n| n > 4096)
            || v["storage"]["driver"]["threads"]
                .as_u64()
                .is_none_or(|n| n > 32)
        {
            return Err("node request exceeds native worker resource limits".into());
        }
        // A node request cannot choose a host file, reuse daemon credentials
        // against another endpoint, or cause outbound traffic.
        if v["storage"]["driver"]["type"] != "dummy-mock"
            || !v["item"]["input"]["file"].is_null()
            || !v["item"]["output"]["file"].is_null()
            || !v["run"]["scenario"].is_null()
        {
            return Err("node requests support inline mock scenarios without host files".into());
        }
    }
    Ok(())
}
