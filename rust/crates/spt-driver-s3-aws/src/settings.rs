//! What the driver takes from the settings of a step, with the messages of v5.
use crate::watch::Limits;
use serde_json::{Value, json};
use spt_core::OpType;
use spt_driver_s3::{Checksum, Note, sdk::argument};
use std::time::Duration;

/// What every configuration has. The SDK has its own.
const SHIPPED_HEADERS: [(&str, &str); 2] = [
    ("connection", "Keep-Alive"),
    ("user-agent", "spt-storage-driver-http/4.2.6"),
];
/// Settings that only the client of v5 has a use for.
const UNUSED: [(&str, Option<f64>); 5] = [
    ("maxConcurrency", None),
    ("optimizeForSmallObjects", None),
    ("partSizeBytes", None),
    ("smallObjectThresholdBytes", None),
    ("targetThroughputGbps", Some(20.0)),
];
/// A bound of the protocol for the parts of an upload.
pub const MOST_PARTS: usize = 10_000;
/// How large the parts are, all but the last one.
const SHIPPED_PART_SIZE: u64 = 16 << 20;

pub struct Settings {
    pub uid: String,
    pub secret: String,
    pub limits: Limits,
    /// How long a request may take with all that belongs to it.
    pub request: Option<Duration>,
    /// What is longer is an upload of parts.
    pub part_size: u64,
    /// What the SDK chooses itself if None.
    pub checksum: Option<Checksum>,
    /// Of new objects, as in the arguments of a URL.
    pub tags: Option<String>,
    pub notes: Vec<Note>,
}

impl Settings {
    /// Of a whole configuration.
    pub fn parse(config: &Value) -> Result<Self, String> {
        let storage = &config["storage"];
        let (crt, auth) = (&storage["crt"], &storage["auth"]);
        let user = |name: &str, what: &str| match auth[name].as_str() {
            Some(text) if !text.is_empty() => Ok(text.to_owned()),
            _ => Err(format!(
                "the s3-aws storage driver needs storage.auth.{name}, the {what} key"
            )),
        };
        let number = |name: &str, shipped: i64| match &crt[name] {
            Value::Null => Ok(shipped),
            value => {
                (value.as_i64()).ok_or_else(|| format!("expected integer at storage.crt.{name}"))
            }
        };
        let time = |name: &str, shipped, good: fn(i64) -> bool, rule: &str| {
            let millis = number(name, shipped)?;
            if !good(millis) {
                return Err(format!("storage.crt.{name} must be {rule}, got {millis}"));
            }
            Ok(Duration::from_millis(millis as u64))
        };
        let limited = |time: Duration| Some(time).filter(|time| !time.is_zero());
        let connect = time(
            "connectionTimeoutMs",
            5_000,
            |ms| ms > 0,
            "a positive number of milliseconds",
        )?;
        let stall = time(
            "socketTimeoutMs",
            30_000,
            |ms| ms == 0 || ms >= 2_000,
            "0 (stalled requests are not detected) or at least 2000 milliseconds",
        )?;
        let request = time(
            "requestTimeoutMs",
            300_000,
            |ms| ms >= 0,
            "0 (requests are waited for without bound) or a positive number of milliseconds",
        )?;
        stop_timeout(config)?;
        let part_size = u64::try_from(number("minimumPartSizeBytes", SHIPPED_PART_SIZE as i64)?);
        let part_size = part_size
            .ok()
            .filter(|size| *size > 0)
            .ok_or("storage.crt.minimumPartSizeBytes must be a positive number of bytes")?;
        let mut notes = vec![("INFO", "Using AWS SDK S3 driver (s3-aws).".to_owned())];
        let checksum = checksum(&storage["checksum"], &mut notes)?;
        let tags = tags(config, &mut notes)?;
        let tls = &storage["net"]["ssl"];
        let pqc = tls["pqcMode"].as_str().unwrap_or("prefer").trim();
        if pqc.eq_ignore_ascii_case("require") {
            return Err("the s3-aws storage driver cannot require storage.net.ssl.pqcMode=require, as the AWS SDK chooses the key exchange".into());
        }
        notes.extend(unused(storage));
        Ok(Self {
            uid: user("uid", "access")?,
            secret: user("secret", "secret")?,
            limits: Limits {
                stall: limited(stall),
                connect,
            },
            request: limited(request),
            part_size,
            checksum,
            tags,
            notes,
        })
    }
}

/// How long requests in flight may go on once the step stops. As long as the
/// step waits for them if None.
pub fn stop_timeout(config: &Value) -> Result<Option<Duration>, String> {
    let value = &config["storage"]["crt"]["stopTimeoutMs"];
    let millis = match value {
        Value::Null => 5_000,
        value => value
            .as_i64()
            .ok_or("expected integer at storage.crt.stopTimeoutMs")?,
    };
    let millis = u64::try_from(millis).map_err(|_| {
        format!("storage.crt.stopTimeoutMs must be 0 (requests in flight are not cancelled when the step stops) or a positive number of milliseconds, got {millis}")
    })?;
    Ok((millis > 0).then(|| Duration::from_millis(millis)))
}

fn checksum(checksum: &Value, notes: &mut Vec<Note>) -> Result<Option<Checksum>, String> {
    if checksum["enabled"] != true {
        return Ok(None);
    }
    let name = checksum["algorithm"].as_str().unwrap_or_default();
    let known = Checksum::named(name)?;
    if known == Checksum::Md5 {
        let text = "Unsupported checksum algorithm 'md5' for s3-aws driver; checksums will not be applied beyond the one that the AWS SDK adds itself";
        notes.push(("WARN", text.into()));
        return Ok(None);
    }
    notes.push(("INFO", format!("Checksum algorithm: {name}")));
    Ok(Some(known))
}

fn tags(config: &Value, notes: &mut Vec<Note>) -> Result<Option<String>, String> {
    let tagging = &config["storage"]["object"]["tagging"];
    if tagging["enabled"] != true {
        return Ok(None);
    }
    let none = serde_json::Map::new();
    let all = match &tagging["tags"] {
        Value::Null => &none,
        value => value
            .as_object()
            .ok_or("expected texts by name at storage.object.tagging.tags")?,
    };
    let mut text = String::new();
    let mut count = 0;
    for (name, value) in all {
        let value = match value {
            Value::Null => continue,
            Value::String(value) => value.clone(),
            value => value.to_string(),
        };
        if count > 0 {
            text.push('&');
        }
        argument(name, &mut text);
        text.push('=');
        argument(&value, &mut text);
        count += 1;
    }
    let op = config["load"]["op"]["type"].as_str().unwrap_or_default();
    notes.push(if op.eq_ignore_ascii_case(OpType::Create.as_str()) {
        let text = format!("S3-AWS driver tagging enabled with {count} tags");
        ("INFO", text)
    } else {
        let text = "the s3-aws storage driver gives tags only to new objects (CREATE)";
        ("WARN", text.into())
    });
    Ok((count > 0).then_some(text))
}

/// Say which settings of the other S3 drivers, or of v5, do nothing here.
fn unused(storage: &Value) -> Option<Note> {
    let (net, crt) = (&storage["net"], &storage["crt"]);
    let mut names = Vec::new();
    let headers = net["http"]["headers"].as_object();
    for (name, value) in headers.into_iter().flatten() {
        let shipped = SHIPPED_HEADERS.iter().any(|(known, text)| {
            let same = |value: &str| value.trim().eq_ignore_ascii_case(text);
            name.eq_ignore_ascii_case(known) && value.as_str().is_some_and(same)
        });
        // The time is always the current one.
        if !shipped && !name.eq_ignore_ascii_case("date") {
            names.push(format!("storage.net.http.headers.{name}"));
        }
    }
    let arguments = net["http"]["uri"]["args"].as_object();
    if arguments.is_some_and(|all| !all.is_empty()) {
        names.push("storage.net.http.uri.args".into());
    }
    for name in ["file", "token"] {
        let text = storage["auth"][name].as_str();
        if text.is_some_and(|text| !text.trim().is_empty()) {
            names.push(format!("storage.auth.{name}"));
        }
    }
    let tls = &net["ssl"];
    if tls["enabled"] == true {
        for (name, shipped) in [
            ("protocols", json!(["TLSv1.3", "TLSv1.2"])),
            (
                "namedGroups",
                json!(["X25519MLKEM768", "x25519", "secp256r1"]),
            ),
            ("pqcMode", json!("prefer")),
        ] {
            if !tls[name].is_null() && tls[name] != shipped {
                names.push(format!("storage.net.ssl.{name}"));
            }
        }
    }
    for (name, shipped) in UNUSED {
        let value = &crt[name];
        if !value.is_null() && (shipped.is_none() || value.as_f64() != shipped) {
            names.push(format!("storage.crt.{name}"));
        }
    }
    let text = || {
        let names = names.join(", ");
        format!("the s3-aws storage driver makes no use of {names}")
    };
    (!names.is_empty()).then(|| ("WARN", text()))
}

/// The same settings for the native client, which looks at buckets and knows
/// the endpoints.
pub fn native(config: &Value) -> Value {
    let mut config = config.clone();
    let storage = &mut config["storage"];
    storage["auth"]["version"] = json!(4);
    storage["auth"]["file"] = Value::Null;
    storage["auth"]["token"] = Value::Null;
    storage["net"]["http"]["headers"] = json!({});
    storage["net"]["http"]["uri"]["args"] = json!({});
    storage["checksum"]["enabled"] = json!(false);
    storage["object"]["tagging"]["enabled"] = json!(false);
    config
}
