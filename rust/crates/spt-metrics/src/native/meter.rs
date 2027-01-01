//! Fixed-size single-shard meters. A reader never stops a writer at a cut.
//! Only the individual histogram buckets have to be coherent while recording.
//! Counters and exact whole-step timing summaries reconcile after the writers join.
use crate::{HIST_MAX_US, HIST_MIN_US, HIST_SIGFIG};
use hdrhistogram::Histogram;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

// HdrHistogram with unit resolution and two significant digits has 256 exact
// values, then 128 buckets per power of two. Keep its counts in atomic storage
// and materialize ordinary Histograms only on the observation side.
const HALF: usize = 128;
const _: () = assert!(HIST_SIGFIG == 2 && HIST_MIN_US == 1);

fn index(value: u64) -> usize {
    let shift = value.bit_width().saturating_sub(8);
    shift as usize * HALF + (value >> shift) as usize
}

fn lower_bound(index: usize) -> u64 {
    let shift = (index / HALF).saturating_sub(1);
    ((index - shift * HALF) as u64) << shift
}

#[derive(Default)]
#[repr(align(64))]
pub(super) struct Shard {
    success: AtomicU64,
    failed: AtomicU64,
    corrupt: AtomicU64,
    bytes: AtomicU64,
    duration: Meter,
    latency: Meter,
    ttfb: Meter,
    listed: AtomicU64,
}

impl Shard {
    pub fn mark_corrupt(&self) {
        self.corrupt.fetch_add(1, Relaxed);
    }

    pub fn mark_listed(&self, entries: u64) {
        self.listed.store(entries, Relaxed);
    }

    /// A page counts as what it listed, with one timing. An empty page
    /// leaves no trace.
    pub fn record_page(&self, duration: u64, latency: u64, ttfb: u64) {
        let entries = self.listed.swap(0, Relaxed);
        if entries > 0 {
            self.success.fetch_add(entries - 1, Relaxed);
            self.record(true, 0, duration, latency, ttfb);
        }
    }

    /// A failed request with a complete answer, which has its times.
    pub fn record_refused(&self, duration: u64, latency: u64) {
        self.failed.fetch_add(1, Relaxed);
        self.time(duration, latency, 0);
    }

    #[inline]
    pub fn record(&self, success: bool, bytes: u64, duration: u64, latency: u64, ttfb: u64) {
        if !success {
            self.failed.fetch_add(1, Relaxed);
            return;
        }
        self.success.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.time(duration, latency, ttfb);
    }

    #[inline]
    fn time(&self, duration: u64, latency: u64, ttfb: u64) {
        if duration > 0 {
            self.duration.record(duration);
            if latency > 0 {
                self.latency.record(latency);
            }
            if ttfb > 0 && ttfb <= duration {
                self.ttfb.record(ttfb);
            }
        }
    }
}

struct Meter {
    buckets: Box<[AtomicU64]>,
    sum: AtomicU64,
    min: AtomicU64,
    max: AtomicU64,
    overflow: AtomicU64,
}

impl Default for Meter {
    fn default() -> Self {
        Self {
            buckets: (0..=index(HIST_MAX_US))
                .map(|_| AtomicU64::new(0))
                .collect(),
            sum: AtomicU64::new(0),
            min: AtomicU64::new(u64::MAX),
            max: AtomicU64::new(0),
            overflow: AtomicU64::new(0),
        }
    }
}

impl Meter {
    #[inline]
    fn record(&self, value: u64) {
        if value > HIST_MAX_US {
            self.overflow.fetch_add(1, Relaxed);
        }
        let value = value.min(HIST_MAX_US);
        self.sum.fetch_add(value, Relaxed);
        if value < self.min.load(Relaxed) {
            self.min.fetch_min(value, Relaxed);
        }
        if value > self.max.load(Relaxed) {
            self.max.fetch_max(value, Relaxed);
        }
        self.buckets[index(value)].fetch_add(1, Relaxed);
    }
}

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Counts {
    pub success: u64,
    pub failed: u64,
    pub corrupt: u64,
    pub bytes: u64,
}

impl Counts {
    pub fn read(shards: &[Shard]) -> Self {
        let mut counts = Self::default();
        for shard in shards {
            let failed = shard.failed.load(Relaxed);
            counts.success += shard.success.load(Relaxed);
            counts.failed += failed;
            // An operation is marked just before it is recorded as failed.
            counts.corrupt += shard.corrupt.load(Relaxed).min(failed);
            counts.bytes += shard.bytes.load(Relaxed);
        }
        counts
    }

    pub fn done(self) -> u64 {
        self.success + self.failed
    }

    pub fn since(self, start: Self) -> Self {
        Self {
            success: self.success - start.success,
            failed: self.failed - start.failed,
            corrupt: self.corrupt - start.corrupt,
            bytes: self.bytes - start.bytes,
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Timing {
    #[serde(with = "super::merge::buckets")]
    pub hist: Histogram<u64>,
    pub sum: u64,
    pub min: u64,
    pub max: u64,
    #[serde(skip)]
    pub mean: f64,
    pub overflow: u64,
}

impl Timing {
    fn read(shards: &[Shard], meter: fn(&Shard) -> &Meter) -> Self {
        let mut hist = Histogram::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG)
            .expect("fixed timing histogram bounds");
        let mut sum = 0;
        let mut min = u64::MAX;
        let mut max = 0;
        let mut overflow = 0;
        for shard in shards {
            let meter = meter(shard);
            for (i, count) in meter.buckets.iter().enumerate() {
                let count = count.load(Relaxed);
                if count != 0 {
                    hist.record_n(lower_bound(i), count)
                        .expect("bounded timing");
                }
            }
            sum += meter.sum.load(Relaxed);
            min = min.min(meter.min.load(Relaxed));
            max = max.max(meter.max.load(Relaxed));
            overflow += meter.overflow.load(Relaxed);
        }
        if hist.is_empty() {
            min = 0;
            max = 0;
            sum = 0;
        }
        let mean = sum as f64 / hist.len().max(1) as f64;
        Self {
            hist,
            sum,
            min,
            max,
            mean,
            overflow,
        }
    }

    pub fn percentile(&self, q: f64) -> u64 {
        self.hist.value_at_quantile(q).min(self.max)
    }

    fn subtract(&mut self, start: &Self) {
        // Cuts are serialized and buckets only grow. Derive *all* window
        // timings from this population, including sum and overflow (ADR 0007).
        self.hist
            .subtract(&start.hist)
            .expect("monotone bucket counts");
        self.refresh_from_population();
    }

    pub(super) fn refresh_from_population(&mut self) {
        self.min = self.hist.min();
        self.max = self.hist.max();
        self.mean = self.hist.mean();
        self.sum = (self.mean * self.hist.len() as f64).round() as u64;
        self.overflow = self.hist.count_at(HIST_MAX_US);
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Timings {
    pub duration: Timing,
    pub latency: Timing,
    pub ttfb: Timing,
}

impl Timings {
    pub fn read(shards: &[Shard]) -> Self {
        Self {
            duration: Timing::read(shards, |s| &s.duration),
            latency: Timing::read(shards, |s| &s.latency),
            ttfb: Timing::read(shards, |s| &s.ttfb),
        }
    }

    pub fn subtract(&mut self, start: &Self) {
        self.duration.subtract(&start.duration);
        self.latency.subtract(&start.latency);
        self.ttfb.subtract(&start.ttfb);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_bucket_layout_matches_every_hdr_bucket() {
        let hist =
            Histogram::<u64>::new_with_bounds(HIST_MIN_US, HIST_MAX_US, HIST_SIGFIG).unwrap();
        let mut value = 0;
        let mut i = 0;
        while value <= HIST_MAX_US {
            assert_eq!(index(value), i);
            assert_eq!(lower_bound(i), value);
            assert_eq!(index(hist.highest_equivalent(value)), i);
            value = hist.next_non_equivalent(value);
            i += 1;
        }
    }
}
