//! Fixed-nanosecond rate pacing (no initial-burst deficit) and hot-set / unique key sources.

use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Fixed-interval rate pacer matching SPT `PacedRateThrottle` (no initial burst credit;
/// epoch starts lazily on first slot acquisition to match Java).
pub struct PacedRateThrottle {
    interval_ns: u64,
    start: OnceLock<Instant>,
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
            start: OnceLock::new(),
            next_slot: AtomicU64::new(0),
        })
    }

    /// Reserves the next paced slot and returns how long the caller should sleep before dispatching.
    #[inline]
    pub fn reserve_delay(&self) -> Option<Duration> {
        let start = *self.start.get_or_init(Instant::now);
        let slot = self.next_slot.fetch_add(1, Ordering::Relaxed);
        let target_ns = slot.saturating_mul(self.interval_ns);
        let elapsed_ns = start.elapsed().as_nanos() as u64;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throttle_starts_lazily_and_paces_subsequent_slots() {
        assert!(PacedRateThrottle::new(0.0).is_none());
        assert!(PacedRateThrottle::new(-5.0).is_none());
        let p = PacedRateThrottle::new(100.0).unwrap();
        assert!(p.reserve_delay().is_none()); // slot 0 at t=0
        let d1 = p.reserve_delay().expect("slot 1 must sleep ~10ms");
        assert!(d1 >= Duration::from_millis(5) && d1 <= Duration::from_millis(12));
    }

    #[test]
    fn unique_write_and_synthetic_hot_set_format_uris() {
        let ks = KeySource::unique_write("bkt", "case-1");
        let mut s = String::new();
        ks.next_uri(&mut s);
        assert_eq!(s, "/bkt/case-1/1");
        ks.next_uri(&mut s);
        assert_eq!(s, "/bkt/case-1/2");

        let hs = KeySource::synthetic_hot_set("bkt", 2);
        hs.next_uri(&mut s);
        assert_eq!(s, "/bkt/object-0000");
        hs.next_uri(&mut s);
        assert_eq!(s, "/bkt/object-0001");
        hs.next_uri(&mut s);
        assert_eq!(s, "/bkt/object-0000");
    }
}
