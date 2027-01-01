//! One window per step, driven by manager observations and the first stop.
//! Neither the cut lock nor the bounded series is on the recording path.
use super::{Counts, Gauge, Settings, Snapshot};
use spt_core::SteadyWindowStatus;
use std::{sync::Arc, time::Duration};

#[derive(Default)]
pub(super) struct Window {
    start: Option<Cut>,
    series: Series,
    armed: bool,
    drained_once: bool,
    pub result: Option<Arc<Steady>>,
}

pub(super) struct Cut {
    pub snapshot: Snapshot,
    pub gauge: Gauge,
    pub acquisition: Duration,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct Steady {
    pub status: SteadyWindowStatus,
    pub cause: String,
    pub start: Option<Duration>,
    pub start_cost: Option<Duration>,
    pub end_cost: Duration,
    pub turnovers: Option<f64>,
    pub trend: Option<f64>,
    pub cv: Option<f64>,
    pub stats: Option<Snapshot>,
}

impl Snapshot {
    pub(super) fn classify(&self, settings: &Settings) -> (SteadyWindowStatus, f64) {
        let done = self.sample.counts.done();
        let turnovers = done as f64 / self.mean_flight.max(1.);
        let elapsed = self.sample.time;
        let status = if done > 0
            && !elapsed.is_zero()
            && elapsed >= settings.min_duration
            && turnovers >= settings.min_turnovers
        {
            SteadyWindowStatus::Valid
        } else {
            SteadyWindowStatus::Short
        };
        (status, turnovers)
    }
}

impl Window {
    /// When it opened, and how long it was if it is over.
    pub fn span(&self) -> (Option<Duration>, Option<Duration>) {
        let stats = self.result.as_ref().and_then(|over| over.stats.as_ref());
        let start = self.start.as_ref().map(|cut| cut.snapshot.sample.time);
        let over = self.result.as_ref().and_then(|over| over.start);
        (start.or(over), stats.map(|stats| stats.sample.time))
    }

    pub fn arm(&mut self) {
        self.armed = true;
    }

    pub fn observe(
        &mut self,
        settings: &Settings,
        sample: Sample,
        gauge: Gauge,
        queued: u64,
        cut: impl FnOnce() -> Cut,
    ) {
        if self.result.is_some() {
            return;
        }
        if self.armed {
            if queued == 0 && self.drained_once {
                self.close(settings, "scheduling exhaustion", cut);
                return;
            }
            self.drained_once = queued == 0;
        }
        if self.start.is_some() {
            self.series.observe(sample);
            return;
        }
        let mut flight = gauge.current as f64;
        if settings.warmup > 1.0 {
            if gauge.count == 0 {
                return;
            }
            flight = flight.max(gauge.mean());
        }
        if sample.counts.done() as f64 >= (settings.warmup * flight).max(1.) {
            let start = cut();
            self.series.push(start.snapshot.sample);
            self.start = Some(start);
        }
    }

    pub fn close(&mut self, settings: &Settings, cause: &str, cut: impl FnOnce() -> Cut) {
        if self.result.is_some() {
            return;
        }
        let end = cut();
        let mut result = Steady {
            status: SteadyWindowStatus::NotReached,
            cause: cause.to_owned(),
            start: None,
            start_cost: None,
            end_cost: end.acquisition,
            turnovers: None,
            trend: None,
            cv: None,
            stats: None,
        };
        if let Some(start) = self.start.take() {
            let mut stats = end.snapshot;
            self.series.push(stats.sample);
            let first = start.snapshot.sample;
            stats.sample.time -= first.time;
            stats.sample.counts = stats.sample.counts.since(first.counts);
            stats.timings.subtract(&start.snapshot.timings);
            let samples = end.gauge.count - start.gauge.count;
            stats.mean_flight = if samples > 0 {
                (end.gauge.sum - start.gauge.sum) as f64 / samples as f64
            } else {
                (end.gauge.current as f64 + start.gauge.current as f64) / 2.
            };
            let (status, turnovers) = stats.classify(settings);
            result.status = status;
            result.start = Some(first.time);
            result.start_cost = Some(start.acquisition);
            result.turnovers = Some(turnovers);
            (result.trend, result.cv) = self.series.indicators(turnovers);
            stats.mean = super::Rates::over(stats.sample.counts, stats.sample.time.as_secs_f64());
            result.stats = Some(stats);
        }
        self.series = Series::default();
        log::debug!(
            "Steady-state window closed by {}: {}, cut acquisition {:?} ns (start) and {} ns (end)",
            cause,
            result.status.as_str(),
            result.start_cost.map(|v| v.as_nanos()),
            result.end_cost.as_nanos()
        );
        self.result = Some(Arc::new(result));
    }
}

#[derive(Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Sample {
    pub time: Duration,
    pub counts: Counts,
}

const CAPACITY: usize = 512;

#[derive(Default)]
struct Series {
    samples: Vec<Sample>,
    stride: usize,
    skipped: usize,
}

impl Series {
    fn observe(&mut self, sample: Sample) {
        self.skipped += 1;
        if self.skipped >= self.stride {
            self.push(sample);
        }
    }

    fn push(&mut self, sample: Sample) {
        if self.samples.is_empty() {
            self.samples.reserve_exact(CAPACITY);
            self.stride = 1;
        } else if self.samples.len() == CAPACITY {
            for i in 1..CAPACITY / 2 {
                self.samples[i] = self.samples[2 * i];
            }
            self.samples.truncate(CAPACITY / 2);
            self.stride *= 2;
        }
        self.samples.push(sample);
        self.skipped = 0;
    }

    // Average at least 100 completions and 20 turnovers per bin. Failures
    // affect the bin width, but the rate uses only successful operations.
    fn indicators(&self, turnovers: f64) -> (Option<f64>, Option<f64>) {
        let samples = &self.samples;
        let intervals = samples.len() - 1;
        let done = samples[intervals].counts.done() - samples[0].counts.done();
        if done == 0 {
            return (None, None);
        }
        let n = intervals as f64;
        let width = (100. * n / done as f64).max(20. * n / turnovers).ceil() as usize;
        let rates: Vec<_> = (width..=intervals)
            .step_by(width)
            .filter_map(|end| {
                let a = samples[end - width];
                let b = samples[end];
                let seconds = (b.time - a.time).as_secs_f64();
                (seconds > 0.).then(|| (b.counts.success - a.counts.success) as f64 / seconds)
            })
            .collect();
        if rates.len() < 6 {
            return (None, None);
        }
        let third = rates.len() / 3;
        let first = rates[..third].iter().sum::<f64>();
        let last = rates[rates.len() - third..].iter().sum::<f64>();
        let trend = (first > 0.).then_some(100. * (last - first) / first);
        let mean = rates.iter().sum::<f64>() / rates.len() as f64;
        let cv = (mean > 0.).then(|| {
            let squares = rates.iter().map(|x| (x - mean).powi(2)).sum::<f64>();
            (squares / rates.len() as f64).sqrt() / mean
        });
        (trend, cv)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_java_calibration_replay_with_nine_interval_bins() {
        // SteadyStabilityTest.matchesTheReplayOnASeriesWithNineIntervalBins
        let mut series = Series::default();
        let mut counts = Counts::default();
        series.push(Sample::default());
        for i in 1..=200 {
            counts.success += 30 + ((i - 1) * 13) % 20;
            counts.failed = i / 9;
            series.observe(Sample {
                time: Duration::from_millis(250 * i),
                counts,
            });
        }
        let (trend, cv) = series.indicators(counts.done() as f64 / 16.);
        assert!((trend.unwrap() - 0.20169423154498614).abs() < 1e-10);
        assert!((cv.unwrap() - 0.028714603773476385).abs() < 1e-12);
        assert_eq!(series.indicators(100.), (None, None));
    }

    #[test]
    fn series_stays_bounded_through_repeated_halving_and_keeps_both_edges() {
        let mut series = Series::default();
        let sample = |i: u64| Sample {
            time: Duration::from_millis(i * 10),
            counts: Counts {
                success: i * 10,
                ..Counts::default()
            },
        };
        series.push(sample(0));
        for i in 1..=30_000 {
            series.observe(sample(i));
            assert!(series.samples.len() <= CAPACITY);
        }
        assert_eq!(series.samples[0].time, Duration::ZERO);
        for window in series.samples.windows(2) {
            assert_eq!(
                window[1].time - window[0].time,
                Duration::from_millis(10 * series.stride as u64)
            );
        }
        series.push(sample(30_001));
        assert_eq!(series.samples.last().unwrap().time, sample(30_001).time);
        assert_eq!(series.indicators(300_010.), (Some(0.), Some(0.)));
    }
}
