//! Engine Build Identity (ADR 0001 + v6 features/target extension) and SemVer 2.0 validation.

use serde::{Deserialize, Serialize};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

const PRODUCT: &str = "spt-engine";
const NATIVE_SCHEMA: u32 = 2;
const UNKNOWN: &str = "unknown";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    Consistent,
    Mismatched,
    Indeterminate,
}

/// Immutable provenance of a particular SPT engine distribution build.
/// Preserves schema v1 core fields while adding v6 `features` and `target` fields.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EngineBuildInfo {
    pub schema_version: u32,
    pub product: String,
    pub version: String,
    pub revision: String,
    pub build_time: String,
    pub development: bool,
    // An explicit JSON null means unknown. An omitted field is malformed.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub source_dirty: Option<bool>,
    pub target: String,
    pub features: Vec<String>,
}

impl EngineBuildInfo {
    /// Returns the compile-time build record for this binary with the caller's compiled feature set.
    pub fn current(mut features: Vec<String>) -> Self {
        features.sort();
        features.dedup();
        let source_dirty = match env!("SPT_SOURCE_DIRTY") {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        };
        Self {
            schema_version: NATIVE_SCHEMA,
            product: PRODUCT.to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            revision: env!("SPT_GIT_REVISION").to_string(),
            build_time: env!("SPT_BUILD_TIME").to_string(),
            development: env!("SPT_DEVELOPMENT") == "true",
            source_dirty,
            target: env!("SPT_TARGET_TRIPLE").to_string(),
            features,
        }
    }

    /// The v5 Go collector accepts additive fields but rejects newer schema numbers.
    /// Never use this representation as proof of native fleet consistency.
    pub fn legacy_record(mut self) -> Self {
        self.schema_version = 1;
        self
    }

    fn valid_native(&self) -> bool {
        let full_revision = matches!(self.revision.len(), 40 | 64)
            && self.revision.bytes().all(|b| b.is_ascii_hexdigit());
        let utc = OffsetDateTime::parse(&self.build_time, &Rfc3339)
            .is_ok_and(|dt| dt.offset() == UtcOffset::UTC);
        self.schema_version == NATIVE_SCHEMA
            && self.product == PRODUCT
            && is_valid_semver(&self.version)
            && (full_revision || (self.development && self.revision == UNKNOWN))
            && (utc || (self.development && self.build_time == UNKNOWN))
            && (self.development || self.source_dirty == Some(false))
            && self.target != UNKNOWN
            && valid_name(&self.target)
            && self.features.iter().all(|name| valid_name(name))
            && self.features.windows(2).all(|pair| pair[0] < pair[1])
    }
}

fn valid_name(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Compare native Engine Participants. An incomplete participant cannot hide
/// a known mismatch between two other participants. As in v5, build time is
/// provenance and does not distinguish two builds of the same source.
pub fn assess_native(records: &[EngineBuildInfo]) -> Consistency {
    let mut first = None;
    let mut revision = None;
    let mut dirty = None;
    let mut complete = !records.is_empty();
    for record in records {
        if !record.valid_native() {
            complete = false;
            continue;
        }
        let reference = *first.get_or_insert(record);
        if reference.version != record.version
            || reference.development != record.development
            || reference.target != record.target
            || reference.features != record.features
        {
            return Consistency::Mismatched;
        }
        if record.revision == UNKNOWN {
            complete = false;
        } else if *revision.get_or_insert(&record.revision) != &record.revision {
            return Consistency::Mismatched;
        }
        if let Some(value) = record.source_dirty {
            if *dirty.get_or_insert(value) != value {
                return Consistency::Mismatched;
            }
        } else {
            complete = false;
        }
    }
    if complete {
        Consistency::Consistent
    } else {
        Consistency::Indeterminate
    }
}

/// Strict SemVer 2.0.0 syntax validator matching `test-fixtures/engine-build-info/semantic-versions.txt`.
pub fn is_valid_semver(input: &str) -> bool {
    if input.is_empty() || input.bytes().any(|b| b.is_ascii_whitespace()) {
        return false;
    }

    let (before_build, build_meta) = match input.split_once('+') {
        Some((l, r)) => (l, Some(r)),
        None => (input, None),
    };

    if let Some(meta) = build_meta {
        if meta.is_empty() {
            return false;
        }
        for ident in meta.split('.') {
            if ident.is_empty()
                || !ident
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return false;
            }
        }
    }

    let (core, prerelease) = match before_build.split_once('-') {
        Some((l, r)) => (l, Some(r)),
        None => (before_build, None),
    };

    let mut core_parts = core.split('.');
    let (Some(major), Some(minor), Some(patch), None) = (
        core_parts.next(),
        core_parts.next(),
        core_parts.next(),
        core_parts.next(),
    ) else {
        return false;
    };

    for part in [major, minor, patch] {
        if !is_valid_numeric_ident(part) {
            return false;
        }
    }

    if let Some(pre) = prerelease {
        if pre.is_empty() {
            return false;
        }
        for ident in pre.split('.') {
            if ident.is_empty()
                || !ident
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
            {
                return false;
            }
            if ident.bytes().all(|b| b.is_ascii_digit()) && !is_valid_numeric_ident(ident) {
                return false;
            }
        }
    }

    true
}

fn is_valid_numeric_ident(s: &str) -> bool {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    !(s.len() > 1 && s.starts_with('0'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn shared_fixture_semantic_versions() {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../test-fixtures/engine-build-info/semantic-versions.txt");
        let content = std::fs::read_to_string(&fixture)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", fixture.display()));
        let mut checked = 0usize;
        for (idx, line) in content.lines().enumerate() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let parts: Vec<&str> = line.splitn(3, '|').collect();
            assert_eq!(parts.len(), 3, "malformed fixture line {}", idx + 1);
            let expected = match parts[0] {
                "valid" => true,
                "invalid" => false,
                other => panic!("unexpected classification {other:?} at line {}", idx + 1),
            };
            let case_name = parts[1];
            let version = parts[2];
            assert_eq!(
                is_valid_semver(version),
                expected,
                "case {case_name:?} ({version:?}) at line {}",
                idx + 1
            );
            checked += 1;
        }
        assert_eq!(checked, 27, "expected all 27 shared SemVer fixture cases");
    }

    #[test]
    fn build_info_serializes_with_required_fields() {
        let info = EngineBuildInfo::current(vec!["s3".into(), "r1".into()]);
        assert_eq!(info.schema_version, 2);
        assert_eq!(info.product, "spt-engine");
        assert!(info.valid_native());
        assert!(is_valid_semver(&info.version));
        assert_eq!(info.features, vec!["r1", "s3"]);
        let json = serde_json::to_string(&info).unwrap();
        let parsed: EngineBuildInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, info);
    }

    fn participant() -> EngineBuildInfo {
        EngineBuildInfo {
            revision: "a".repeat(40),
            build_time: "2026-01-01T00:00:00Z".into(),
            source_dirty: Some(false),
            development: true,
            target: "x86_64-unknown-linux-gnu".into(),
            ..EngineBuildInfo::current(vec!["s3".into(), "rdma".into(), "s3".into()])
        }
    }

    #[test]
    fn compares_known_fields_even_with_incomplete_participants() {
        let a = participant();
        let mut b = a.clone();
        b.build_time = "2026-02-02T00:00:00Z".into();
        assert_eq!(assess_native(&[a.clone(), b]), Consistency::Consistent);
        assert_eq!(assess_native(&[]), Consistency::Indeterminate);
        let legacy = a.clone().legacy_record();
        assert_eq!(legacy.schema_version, 1);
        assert_eq!(
            assess_native(&[a.clone(), legacy.clone()]),
            Consistency::Indeterminate
        );
        let mut incomplete = a.clone();
        incomplete.revision = UNKNOWN.into();
        incomplete.source_dirty = None;
        assert_eq!(
            assess_native(&[a.clone(), incomplete.clone()]),
            Consistency::Indeterminate
        );
        let changes: [fn(&mut EngineBuildInfo); 6] = [
            |b| {
                b.features.remove(0);
            },
            |b| b.target = "x86_64-unknown-linux-musl".into(),
            |b| b.revision = "b".repeat(64),
            |b| b.source_dirty = Some(true),
            |b| b.version = "6.0.0-alpha.1".into(),
            |b| b.development = false,
        ];
        for change in changes {
            let mut b = a.clone();
            change(&mut b);
            assert_eq!(
                assess_native(&[legacy.clone(), incomplete.clone(), a.clone(), b]),
                Consistency::Mismatched
            );
        }
    }

    #[test]
    fn malformed_or_incomplete_records_never_prove_consistency() {
        let valid = serde_json::to_value(participant()).unwrap();
        for field in ["target", "features", "source_dirty"] {
            let mut value = valid.clone();
            value.as_object_mut().unwrap().remove(field);
            assert!(serde_json::from_value::<EngineBuildInfo>(value).is_err());
        }
        use serde_json::json;
        for (key, value) in [
            ("schema_version", json!(3)),
            ("product", json!("spt")),
            ("revision", json!("012345abcdef")),
            ("build_time", json!("2026-01-01T01:00:00+01:00")),
            ("version", json!("01.0.0")),
            ("features", json!(["s3", "s3"])),
            ("features", json!(["s3", "rdma"])),
            ("target", json!("")),
            ("source_dirty", json!(null)),
        ] {
            let mut wire = valid.clone();
            wire[key] = value;
            let parsed = serde_json::from_value(wire).unwrap();
            assert_eq!(
                assess_native(&[parsed]),
                Consistency::Indeterminate,
                "{key}"
            );
        }
    }
}
