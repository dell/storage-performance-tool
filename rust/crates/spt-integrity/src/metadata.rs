//! Version 1 of the user metadata that makes an object self-verifying.
use crate::ALGORITHM;
use aws_lc_rs::digest::{self, SHA256};
use std::time::{Duration, Instant};

const PREFIX: &str = "x-amz-meta-";
const KEYS: [&str; 4] = [
    "spt-integrity-version",
    "spt-integrity-algorithm",
    "spt-integrity-digest",
    "spt-integrity-size",
];
const VERSION: &str = "1";
/// No valid value is longer than a digest.
const MAX_VALUE: usize = 128;

pub type Sha256 = [u8; 32];

/// The digest and size of a complete object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Metadata {
    pub sha256: Sha256,
    pub size: u64,
}

impl Metadata {
    pub fn of(payload: &[u8]) -> Self {
        Self {
            sha256: digest::digest(&SHA256, payload)
                .as_ref()
                .try_into()
                .expect("SHA-256"),
            size: payload.len() as u64,
        }
    }

    /// Request headers in the alphabetical order that signing needs.
    pub fn headers(&self) -> [(String, String); 4] {
        let header = |key: usize, value: String| (format!("{PREFIX}{}", KEYS[key]), value);
        [
            header(1, ALGORITHM.into()),
            header(2, hex::encode(self.sha256)),
            header(3, self.size.to_string()),
            header(0, VERSION.into()),
        ]
    }
}

/// Stable names in `integrity.failures.csv`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason {
    MetadataMissing,
    MetadataInvalid,
    AlgorithmUnsupported,
    SizeMismatch,
    DigestMismatch,
}

impl Reason {
    pub const ALL: [Self; 5] = [
        Self::MetadataMissing,
        Self::MetadataInvalid,
        Self::AlgorithmUnsupported,
        Self::SizeMismatch,
        Self::DigestMismatch,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MetadataMissing => "metadata_missing",
            Self::MetadataInvalid => "metadata_invalid",
            Self::AlgorithmUnsupported => "algorithm_unsupported",
            Self::SizeMismatch => "size_mismatch",
            Self::DigestMismatch => "digest_mismatch",
        }
    }
}

/// Collects the four headers from a response in any order and case.
#[derive(Default)]
pub struct Headers {
    values: [Option<Box<str>>; 4],
    invalid: bool,
}

impl Headers {
    pub fn add(&mut self, name: &str, value: &[u8]) {
        let Some((prefix, key)) = name.split_at_checked(PREFIX.len()) else {
            return;
        };
        if !prefix.eq_ignore_ascii_case(PREFIX) {
            return;
        }
        let Some(i) = KEYS.iter().position(|k| k.eq_ignore_ascii_case(key)) else {
            return;
        };
        let value = value.trim_ascii();
        if value.len() > MAX_VALUE {
            self.invalid = true;
            return;
        }
        let value = String::from_utf8_lossy(value).to_ascii_lowercase();
        match &self.values[i] {
            // A proxy may repeat a header. Never choose between two claims.
            Some(known) => self.invalid |= **known != *value,
            None => self.values[i] = Some(value.into()),
        }
    }

    pub fn decode(&self) -> Result<Metadata, Reason> {
        if self.invalid {
            return Err(Reason::MetadataInvalid);
        }
        let [Some(version), Some(algorithm), Some(digest), Some(size)] = &self.values else {
            return Err(Reason::MetadataMissing);
        };
        if [version, algorithm, digest, size]
            .iter()
            .any(|v| v.is_empty())
        {
            return Err(Reason::MetadataMissing);
        }
        if **version != *VERSION {
            return Err(Reason::MetadataInvalid);
        }
        if **algorithm != *ALGORITHM {
            return Err(Reason::AlgorithmUnsupported);
        }
        let mut sha256 = Sha256::default();
        hex::decode_to_slice(&**digest, &mut sha256).map_err(|_| Reason::MetadataInvalid)?;
        let size = size
            .parse::<i64>()
            .ok()
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(Reason::MetadataInvalid)?;
        Ok(Metadata { sha256, size })
    }
}

/// The outcome of one completely received object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// Absent when the object carries no usable metadata.
    pub expected: Option<Metadata>,
    pub actual: Metadata,
    pub failure: Option<Reason>,
    /// Time spent hashing.
    pub hashing: Duration,
}

/// Hashes a body as it arrives. Use it only for responses that end normally:
/// a broken transfer is a storage failure, never corruption.
pub struct Observer {
    hash: digest::Context,
    size: u64,
    hashing: Duration,
}

impl Default for Observer {
    fn default() -> Self {
        Self {
            hash: digest::Context::new(&SHA256),
            size: 0,
            hashing: Duration::ZERO,
        }
    }
}

impl Observer {
    pub fn update(&mut self, body: &[u8]) {
        if body.is_empty() {
            return;
        }
        let start = Instant::now();
        self.hash.update(body);
        self.size += body.len() as u64;
        self.hashing += start.elapsed();
    }

    /// Of everything that has come, such as all parts of a new object, and the
    /// time that it took.
    pub fn metadata(self) -> (Metadata, Duration) {
        let start = Instant::now();
        let metadata = Metadata {
            sha256: self.hash.finish().as_ref().try_into().expect("SHA-256"),
            size: self.size,
        };
        (metadata, self.hashing + start.elapsed())
    }

    pub fn finish(self, headers: &Headers, content_length: Option<u64>) -> Verdict {
        let (actual, hashing) = self.metadata();
        let expected = headers.decode();
        let failure = match expected {
            Err(reason) => Some(reason),
            Ok(expected) => {
                if content_length.is_some_and(|n| n != actual.size) || expected.size != actual.size
                {
                    Some(Reason::SizeMismatch)
                } else if expected.sha256 != actual.sha256 {
                    Some(Reason::DigestMismatch)
                } else {
                    None
                }
            }
        };
        Verdict {
            expected: expected.ok(),
            actual,
            failure,
            hashing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    fn decode(entries: &[(&str, &str)]) -> Result<Metadata, Reason> {
        let mut headers = Headers::default();
        for (name, value) in entries {
            headers.add(name, value.as_bytes());
        }
        headers.decode()
    }

    #[test]
    fn metadata_survives_the_round_trip() {
        let metadata = Metadata::of(b"payload");
        let headers = metadata.headers();
        assert!(headers.is_sorted());
        let mut read = Headers::default();
        for (name, value) in &headers {
            read.add(
                &name.to_uppercase(),
                format!(" {} ", value.to_uppercase()).as_bytes(),
            );
            read.add(name, value.as_bytes());
        }
        assert_eq!(read.decode(), Ok(metadata));
        assert_eq!(hex::encode(Metadata::of(b"").sha256), EMPTY);
    }

    #[test]
    fn unusable_metadata_has_a_stable_reason() {
        use Reason::*;
        let valid = [
            ("x-amz-meta-spt-integrity-version", "1"),
            ("x-amz-meta-spt-integrity-algorithm", "sha256"),
            ("x-amz-meta-spt-integrity-digest", EMPTY),
            ("x-amz-meta-spt-integrity-size", "0"),
        ];
        assert_eq!(decode(&valid), Ok(Metadata::of(b"")));
        for i in 0..4 {
            let mut missing = valid.to_vec();
            missing.remove(i);
            assert_eq!(decode(&missing), Err(MetadataMissing));
            let mut empty = valid;
            empty[i].1 = " ";
            assert_eq!(decode(&empty), Err(MetadataMissing));
            let mut twice = valid.to_vec();
            twice.push((valid[i].0, "7"));
            assert_eq!(decode(&twice), Err(MetadataInvalid));
        }
        for (i, value, reason) in [
            (0, "2", MetadataInvalid),
            (1, "crc32", AlgorithmUnsupported),
            (2, "abcd", MetadataInvalid),
            (2, &"g".repeat(64), MetadataInvalid),
            (2, &"a".repeat(500), MetadataInvalid),
            (3, "-1", MetadataInvalid),
            (3, "9223372036854775808", MetadataInvalid),
            (3, "1.0", MetadataInvalid),
        ] {
            let mut wrong = valid;
            wrong[i].1 = value;
            assert_eq!(decode(&wrong), Err(reason), "{value}");
        }
        assert_eq!(
            decode(&[("x-amz-meta-é", "1"), ("etag", "1")]),
            Err(MetadataMissing)
        );
    }

    #[test]
    fn verdict_names_the_first_difference() {
        let judge = |body: &[u8], claim: Option<Metadata>, length| {
            let mut headers = Headers::default();
            for (name, value) in claim.iter().flat_map(Metadata::headers) {
                headers.add(&name, value.as_bytes());
            }
            let mut observer = Observer::default();
            body.chunks(3).for_each(|chunk| observer.update(chunk));
            let verdict = observer.finish(&headers, length);
            assert_eq!(verdict.actual, Metadata::of(body));
            assert_eq!(verdict.expected, claim);
            verdict.failure
        };
        let claim = Metadata::of(b"payload");
        assert_eq!(judge(b"payload", Some(claim), Some(7)), None);
        assert_eq!(judge(b"payload", Some(claim), None), None);
        assert_eq!(
            judge(b"payloae", Some(claim), Some(7)),
            Some(Reason::DigestMismatch)
        );
        assert_eq!(
            judge(b"payloa", Some(claim), Some(6)),
            Some(Reason::SizeMismatch)
        );
        assert_eq!(
            judge(b"payload", Some(claim), Some(8)),
            Some(Reason::SizeMismatch)
        );
        assert_eq!(
            judge(b"payload", None, Some(7)),
            Some(Reason::MetadataMissing)
        );
        let names: Vec<_> = Reason::ALL.iter().map(|r| r.as_str()).collect();
        assert_eq!(
            names.join(","),
            "metadata_missing,metadata_invalid,algorithm_unsupported,size_mismatch,digest_mismatch"
        );
    }
}
