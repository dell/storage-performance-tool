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
/// How many buckets a meter has.
const BUCKETS: usize = index(HIST_MAX_US) + 1;

const fn index(value: u64) -> usize {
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
    parts: AtomicU64,
    duration: Meter,
    latency: Meter,
    ttfb: Meter,
    listed: AtomicU64,
}

impl Shard {
    /// The memory for one.
    pub const SIZE: usize = size_of::<Self>() + 3 * BUCKETS * size_of::<AtomicU64>();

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

    /// A part of an object, which counts only as a whole.
    pub fn record_part(&self, bytes: u64, duration: u64, latency: u64, ttfb: u64) {
        self.parts.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.time(duration, latency, ttfb);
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

/// What the threads of a step have done. Each has a shard of its own, or shares
/// it with few others.
pub struct Meters(Box<[Shard]>);

impl Meters {
    pub(super) fn new(shards: usize) -> Self {
        Self((0..shards).map(|_| Shard::default()).collect())
    }

    pub(super) fn shards(&self) -> &[Shard] {
        &self.0
    }

    /// Record exactly one logical result. Do not record retries, unattempted
    /// or unresolved operations here. Zero means a timing was not observed.
    #[inline]
    pub fn record(
        &self,
        shard: usize,
        success: bool,
        bytes: u64,
        duration_us: u64,
        latency_us: u64,
    ) {
        self.record_with_ttfb(shard, success, bytes, duration_us, latency_us, 0);
    }

    #[inline]
    pub fn record_with_ttfb(
        &self,
        shard: usize,
        success: bool,
        bytes: u64,
        duration_us: u64,
        latency_us: u64,
        ttfb_us: u64,
    ) {
        self.0[shard].record(success, bytes, duration_us, latency_us, ttfb_us);
    }

    /// Record the bytes and the times of one part of an object.
    pub fn record_part(
        &self,
        shard: usize,
        bytes: u64,
        duration_us: u64,
        latency_us: u64,
        ttfb_us: u64,
    ) {
        self.0[shard].record_part(bytes, duration_us, latency_us, ttfb_us);
    }

    /// Record a request that deletes several objects. As in v5, one that failed
    /// still has its times if there was an answer.
    pub fn record_request(&self, shard: usize, success: bool, duration_us: u64, latency_us: u64) {
        if success {
            self.record(shard, true, 0, duration_us, latency_us);
        } else {
            self.0[shard].record_refused(duration_us, latency_us);
        }
    }

    /// Count an operation in CountCorrupt before recording it as failed.
    pub fn mark_corrupt(&self, shard: usize) {
        self.0[shard].mark_corrupt();
    }

    /// State how many entries a page of a listing had, just before
    /// [Self::record_page] on the same shard.
    pub fn mark_listed(&self, shard: usize, entries: u64) {
        self.0[shard].mark_listed(entries);
    }

    /// Record a successful page as the number of its entries, like v5.
    pub fn record_page(&self, shard: usize, duration_us: u64, latency_us: u64, ttfb_us: u64) {
        self.0[shard].record_page(duration_us, latency_us, ttfb_us);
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
            buckets: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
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

#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct Counts {
    pub success: u64,
    pub failed: u64,
    pub corrupt: u64,
    pub bytes: u64,
    /// Of objects sent or read in several requests. Each has times of its own.
    pub parts: u64,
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
            counts.parts += shard.parts.load(Relaxed);
        }
        counts
    }

    pub fn done(self) -> u64 {
        self.success + self.failed
    }

    pub fn since(self, start: Self) -> Self {
        let failed = self.failed - start.failed;
        Self {
            success: self.success - start.success,
            failed,
            // A cut can separate a mark from its failure.
            corrupt: (self.corrupt - start.corrupt).min(failed),
            bytes: self.bytes - start.bytes,
            parts: self.parts - start.parts,
        }
    }
}

/// The buckets of a meter that have something in them, which are few. A cut of
/// very many meters needs no more, as their difference defines a window.
#[derive(Default)]
pub(super) struct Bins(pub(super) Vec<(usize, u64)>);

impl Bins {
    fn of(shards: &[Shard], meter: fn(&Shard) -> &Meter) -> Self {
        let sum = |i: usize| {
            let count = |shard| meter(shard).buckets[i].load(Relaxed);
            (i, shards.iter().map(count).sum::<u64>())
        };
        Self((0..BUCKETS).map(sum).filter(|(_, n)| *n > 0).collect())
    }

    /// The durations, latencies, and times to the first byte.
    pub fn read(shards: &[Shard]) -> [Self; 3] {
        [
            Self::of(shards, |s| &s.duration),
            Self::of(shards, |s| &s.latency),
            Self::of(shards, |s| &s.ttfb),
        ]
    }

    /// Without those before. Buckets only grow.
    pub fn since(mut self, start: &Self) -> Self {
        let mut before = start.0.iter().peekable();
        for (i, count) in &mut self.0 {
            if let Some((_, old)) = before.next_if(|(other, _)| other == i) {
                *count -= old;
            }
        }
        self.0.retain(|(_, count)| *count > 0);
        self
    }

    pub fn timing(&self) -> Timing {
        let mut timing = Timing::read(&[], |s| &s.duration);
        for &(i, count) in &self.0 {
            let added = timing.hist.record_n(lower_bound(i), count);
            added.expect("bounded timing");
        }
        timing.refresh_from_population();
        timing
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
