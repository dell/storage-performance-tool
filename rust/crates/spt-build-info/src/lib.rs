//! Engine Build Identity (ADR 0001 + v6 features/target extension) and SemVer 2.0 validation.

use serde::{Deserialize, Serialize};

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
            schema_version: 1,
            product: "spt".to_string(),
            version: env!("CARGO_PKG_VERSION").to_string(),
            revision: env!("SPT_GIT_REVISION").to_string(),
            build_time: env!("SPT_BUILD_TIME").to_string(),
            development: env!("SPT_DEVELOPMENT") == "true",
            source_dirty,
            target: env!("SPT_TARGET_TRIPLE").to_string(),
            features,
        }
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
        assert_eq!(info.schema_version, 1);
        assert_eq!(info.product, "spt");
        assert!(is_valid_semver(&info.version));
        assert_eq!(info.features, vec!["r1", "s3"]);
        let json = serde_json::to_string(&info).unwrap();
        let parsed: EngineBuildInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, info);
    }
}
