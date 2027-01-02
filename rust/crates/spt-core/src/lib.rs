//! Canonical SPT domain vocabulary (`CONTEXT.md`) and UTC timestamp formatters.

pub mod buckets;
pub mod range;
pub mod redaction;
mod signals;
mod stop;
pub mod trace;
pub mod versions;
mod worker_file;
pub use signals::{Leave, Signals};
pub use stop::Stop;
pub use worker_file::WorkerFile;

/// Default REST port shared by node listeners and controller commands.
pub const DEFAULT_API_PORT: u16 = 9999;

/// Maximum size of one private terminal statistics file, in bytes. It holds
/// every histogram of the four operations that a mixed step can have.
pub const WORKER_STATISTICS_LIMIT: u64 = 2 << 20;

use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;

/// The most loads that a step can have.
pub const MOST_LOADS: usize = 64;

/// What a step does apart from running the operation type that its settings
/// name.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StepKind {
    #[default]
    Ordinary,
    /// Creates the objects of later steps. It leaves no results of its own.
    Precondition,
    /// Mixes operation types by weight, whatever type the settings name.
    Mixed,
    /// Several loads at the same time. Each works on what the one before it
    /// has finished.
    Pipeline,
    /// Several loads at the same time, which share the operations by weight.
    Weighted,
}

impl StepKind {
    /// Whether the step has loads with settings of their own.
    pub fn several(self) -> bool {
        matches!(self, Self::Pipeline | Self::Weighted)
    }

    /// Whether such a step can have so many loads.
    pub fn allows(self, loads: usize) -> bool {
        if self.several() {
            (1..=MOST_LOADS).contains(&loads)
        } else {
            loads == 1
        }
    }
}

/// Empty CLI lists and JavaScript list clears can both arrive as [""].
pub fn empty_interface_list(entries: &[serde_json::Value]) -> bool {
    entries.is_empty() || matches!(entries, [serde_json::Value::String(s)] if s.trim().is_empty())
}

/// The storage drivers that send S3 requests to an endpoint.
pub fn uses_s3(values: &serde_json::Value) -> bool {
    matches!(
        values["storage"]["driver"]["type"].as_str(),
        Some("s3" | "s3-aws" | "s3-rdma")
    )
}

/// Whether the AWS SDK sends the requests about objects. It knows neither NIC
/// paths nor how to select an endpoint.
pub fn uses_sdk(values: &serde_json::Value) -> bool {
    values["storage"]["driver"]["type"] == "s3-aws"
}

/// Whether a step works on Iceberg tables in S3 Tables, and not on objects.
pub fn uses_tables(values: &serde_json::Value) -> bool {
    values["storage"]["driver"]["type"] == "s3-tables"
}

/// Whether payloads may use RDMA. Such a step always runs on bound NIC
/// paths, even without a NIC Set. Disabling RDMA leaves the plain S3 driver.
pub fn uses_rdma(values: &serde_json::Value) -> bool {
    let storage = &values["storage"];
    storage["driver"]["type"] == "s3-rdma" && storage["rdma"]["enabled"] != false
}

/// Whether the settings ask each request to select its endpoint, in a way that
/// may not exist.
pub fn selects_endpoint(values: &serde_json::Value) -> bool {
    let mode = values["storage"]["net"]["endpoint"]["selection"].as_str();
    !matches!(mode.map(str::trim), None | Some("" | "default"))
}

/// Whether the integrity of objects is verified with their metadata.
pub fn in_metadata_mode(values: &serde_json::Value) -> bool {
    let mode = values["storage"]["integrity"]["mode"].as_str();
    mode.is_some_and(|mode| mode.trim().eq_ignore_ascii_case("metadata"))
}

/// Whether a read asks for the headers of an object and not for its content.
pub fn reads_metadata_only(values: &serde_json::Value) -> bool {
    values["storage"]["net"]["http"]["read"]["metadata"]["only"] == true
}

/// Whether a file on this host says who uses which path.
pub fn has_users(values: &serde_json::Value) -> bool {
    let file = values["storage"]["auth"]["file"].as_str();
    file.is_some_and(|file| !file.trim().is_empty())
}

/// Check a Linux staging directory before host contact, on every controller OS.
pub fn validate_stage_dir(directory: Option<&str>) -> Result<(), &'static str> {
    if directory.is_some_and(|dir| !safe_path(dir)) {
        return Err("worker staging requires a safe absolute Linux directory");
    }
    Ok(())
}

// Paths cross the remote shell and the SFTP batch parser. Deliberately exclude
// expansions, quoting characters, control bytes, globs and parent traversal.
fn safe_path(path: &str) -> bool {
    path.starts_with('/')
        && path.len() <= 4096
        && !path.split('/').any(|p| p == "..")
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._- ".contains(&b))
}

/// The controller and the native process accept the same bounded systemd
/// unit name. This also excludes whitespace and launch protocol delimiters.
pub fn validate_system_slice(name: &str) -> Result<(), &'static str> {
    let stem = name.strip_suffix(".slice").unwrap_or_default();
    if name.len() > 255
        || stem.split('-').any(|part| {
            part.is_empty()
                || !part.as_bytes()[0].is_ascii_alphanumeric()
                || !part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_.".contains(&c))
        })
    {
        return Err("invalid --cgroup-slice, expected a system slice name such as engines.slice");
    }
    Ok(())
}

/// Whole-second duration formats used by the Java engine's TimeUtil.
pub fn parse_duration(text: &str) -> Option<Duration> {
    let (digits, unit) = text.split_at(text.bytes().take_while(u8::is_ascii_digit).count());
    let multiplier = match unit.to_ascii_lowercase().as_str() {
        "" | "s" | ".seconds" => 1,
        "m" | ".minutes" => 60,
        "h" | ".hours" => 3_600,
        "d" | ".days" => 86_400,
        _ => return None,
    };
    Some(Duration::from_secs(
        digits.parse::<u64>().ok()?.checked_mul(multiplier)?,
    ))
}

/// Logical workload operation type matching Java `com.dell.spt.base.item.op.OpType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OpType {
    Noop,
    Create,
    Read,
    Update,
    Delete,
    List,
    Stat,
}

impl OpType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Noop => "NOOP",
            Self::Create => "CREATE",
            Self::Read => "READ",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
            Self::List => "LIST",
            Self::Stat => "STAT",
        }
    }
}

/// Terminal classification every selected identity holds once the engine no longer owns it
/// (`CONTEXT.md` Accounted State; ADR 0004).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountedState {
    Accepted,
    Failed,
    Unattempted,
    Unresolved,
}

/// Single authoritative stage that owns an operation (`CONTEXT.md` Operation Custody; ADR 0002).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CustodyStage {
    Free,
    Generator,
    DriverQueue,
    DispatchedTransport,
    TerminalRecord,
}

/// Classification of a Steady-State Window's coverage (`CONTEXT.md`; ADR 0007).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SteadyWindowStatus {
    Valid,
    Short,
    NotReached,
    Incomplete,
}

impl SteadyWindowStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Valid => "valid",
            Self::Short => "short",
            Self::NotReached => "not-reached",
            Self::Incomplete => "incomplete",
        }
    }
}

/// Formats a UTC `SystemTime` matching Java `DateUtil.PATTERN_ISO8601` (`yyyy-MM-dd'T'HH:mm:ss,SSS`).
pub fn format_spt_iso8601_utc(ts: SystemTime) -> String {
    let dur = ts.duration_since(UNIX_EPOCH).unwrap_or_default();
    let dt = OffsetDateTime::from_unix_timestamp_nanos(dur.as_nanos() as i128)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
    let ms = dt.millisecond();
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02},{:03}",
        dt.year(),
        dt.month() as u8,
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        ms
    )
}

/// Formats UTC `amz_date` (`yyyyMMdd'T'HHmmss'Z'`) and `date_stamp` (`yyyyMMdd`) into stack buffers.
pub fn format_amz_utc(ts: SystemTime) -> ([u8; 16], [u8; 8]) {
    let dur = ts.duration_since(UNIX_EPOCH).unwrap_or_default();
    let dt = OffsetDateTime::from_unix_timestamp(dur.as_secs() as i64)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
    let y = dt.year() as u32;
    let mo = dt.month() as u32;
    let d = dt.day() as u32;
    let h = dt.hour() as u32;
    let mi = dt.minute() as u32;
    let s = dt.second() as u32;

    let mut amz = [0u8; 16];
    let mut day = [0u8; 8];

    write_4digits(&mut day[0..4], y);
    write_2digits(&mut day[4..6], mo);
    write_2digits(&mut day[6..8], d);

    amz[0..8].copy_from_slice(&day);
    amz[8] = b'T';
    write_2digits(&mut amz[9..11], h);
    write_2digits(&mut amz[11..13], mi);
    write_2digits(&mut amz[13..15], s);
    amz[15] = b'Z';

    (amz, day)
}

#[inline]
fn write_2digits(dst: &mut [u8], val: u32) {
    dst[0] = b'0' + ((val / 10) % 10) as u8;
    dst[1] = b'0' + (val % 10) as u8;
}

#[inline]
fn write_4digits(dst: &mut [u8], val: u32) {
    dst[0] = b'0' + ((val / 1000) % 10) as u8;
    dst[1] = b'0' + ((val / 100) % 10) as u8;
    dst[2] = b'0' + ((val / 10) % 10) as u8;
    dst[3] = b'0' + (val % 10) as u8;
}

pub mod size;

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn system_slice_names_enforce_length_and_component_syntax() {
        assert!(validate_system_slice(&format!("{}.slice", "a".repeat(249))).is_ok());
        assert!(validate_system_slice("bench_1-io.v2.slice").is_ok());
        for invalid in [
            &format!("{}.slice", "a".repeat(250)),
            "-.slice",
            ".slice",
            "_a.slice",
            "a-.slice",
            "a--b.slice",
            "a-.b.slice",
            "a\nb.slice",
            "a b.slice",
            "a/b.slice",
        ] {
            assert!(validate_system_slice(invalid).is_err());
        }
    }

    #[test]
    fn formats_iso8601_with_comma_millis() {
        let ts = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
        let s = format_spt_iso8601_utc(ts);
        assert_eq!(s, "2023-11-14T22:13:20,123");
    }

    #[test]
    fn formats_amz_utc_correctly() {
        let ts = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let (amz, day) = format_amz_utc(ts);
        assert_eq!(&day, b"20231114");
        assert_eq!(&amz, b"20231114T221320Z");
    }
}
