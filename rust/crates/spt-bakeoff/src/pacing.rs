//! Fixed-nanosecond rate pacing (no initial-burst deficit) and hot-set / unique key sources.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Fixed-interval rate pacer matching SPT `PacedRateThrottle` (no initial burst credit).
pub struct PacedRateThrottle {
    interval_ns: u64,
    start: Instant,
    next_slot: AtomicU64,
}

impl PacedRateThrottle {
    pub fn new(ops_per_sec: f64) -> Option<Self> {
        if ops_per_sec <= 0.0 || !ops_per_sec.is_finite() {
            return None;
        }
        let interval_ns = (1_000_000_000.0 / ops_per_sec).round().max(1.0) as u64;
        Some(Self {
            interval_ns,
            start: Instant::now(),
            next_slot: AtomicU64::new(0),
        })
    }

    /// Reserves the next paced slot and returns how long the caller should sleep before dispatching.
    #[inline]
    pub fn reserve_delay(&self) -> Option<Duration> {
        let slot = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let target_ns = slot.saturating_mul(self.interval_ns);
        let elapsed_ns = self.start.elapsed().as_nanos() as u64;
        if target_ns > elapsed_ns {
            Some(Duration::from_nanos(target_ns - elapsed_ns))
        } else {
            None
        }
    }
}

/// Key generator for WRITE (unique keys) and READ (recycled 4,096-object hot set).
pub enum KeySource {
    UniqueWrite {
        bucket: String,
        prefix: String,
        counter: AtomicU64,
    },
    RecycledHotSet {
        uris: Vec<String>,
        cursor: AtomicU64,
    },
}

impl KeySource {
    pub fn unique_write(bucket: &str, prefix: &str) -> Self {
        Self::UniqueWrite {
            bucket: bucket.trim_matches('/').to_string(),
            prefix: prefix.trim_matches('/').to_string(),
            counter: AtomicU64::new(1),
        }
    }

    /// Loads hot-set object URIs from an SPT `items.csv` or line-per-key file,
    /// explicitly excluding `.spt-gate-bucket-identity`.
    pub fn from_items_file(bucket: &str, path: &Path) -> std::io::Result<Self> {
        let bucket = bucket.trim_matches('/');
        let file = File::open(path)?;
        let reader = BufReader::new(file);
        let mut uris = Vec::new();
        for line in reader.lines() {
            let line = line?;
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            // SPT items.csv format: name,offsetHex,size,layer/mask (or bare key / /bucket/key).
            let raw_name = trimmed.split(',').next().unwrap_or("").trim();
            if raw_name.is_empty() || raw_name.ends_with(".spt-gate-bucket-identity") {
                continue;
            }
            let uri = if raw_name.starts_with('/') {
                raw_name.to_string()
            } else {
                format!("/{bucket}/{raw_name}")
            };
            uris.push(uri);
        }
        if uris.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("items file {} contained zero usable keys", path.display()),
            ));
        }
        Ok(Self::RecycledHotSet {
            uris,
            cursor: AtomicU64::new(0),
        })
    }

    /// Generates an in-memory default 4,096-object hot set (`object-0000`..`object-4095`)
    /// for synthetic `wrk2` client-bound READ cells.
    pub fn synthetic_hot_set(bucket: &str, count: usize) -> Self {
        let bucket = bucket.trim_matches('/');
        let uris = (0..count)
            .map(|i| format!("/{bucket}/object-{i:04}"))
            .collect();
        Self::RecycledHotSet {
            uris,
            cursor: AtomicU64::new(0),
        }
    }

    #[inline]
    pub fn next_uri(&self, out: &mut String) {
        out.clear();
        match self {
            Self::UniqueWrite {
                bucket,
                prefix,
                counter,
            } => {
                let id = counter.fetch_add(1, Ordering::Relaxed);
                out.push('/');
                out.push_str(bucket);
                out.push('/');
                if !prefix.is_empty() {
                    out.push_str(prefix);
                    out.push('/');
                }
                // Compact base-36 unique key matching SPT naming style.
                format_radix36(id, out);
            }
            Self::RecycledHotSet { uris, cursor } => {
                let idx = (cursor.fetch_add(1, Ordering::Relaxed) as usize) % uris.len();
                out.push_str(&uris[idx]);
            }
        }
    }
}

fn format_radix36(mut n: u64, out: &mut String) {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut tmp = [0u8; 16];
    let mut len = 0usize;
    if n == 0 {
        out.push('0');
        return;
    }
    while n > 0 {
        tmp[len] = DIGITS[(n % 36) as usize];
        n /= 36;
        len += 1;
    }
    for &b in tmp[..len].iter().rev() {
        out.push(b as char);
    }
}
