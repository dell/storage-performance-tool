//! Java MetricsCsvLogMessage, MetricsTotalCsvLogMessage,
//! MetricsSteadyTotalCsvLogMessage and ExtResultsXmlLogMessage wire formats.
use super::{Rows, Snapshot, Steady, StepMetrics, meter::Timing};
use crate::METRICS_CSV_HEADER;
use spt_core::format_spt_iso8601_utc;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const MIB: f64 = 1_048_576.;
const STEADY_COLUMNS: &str = "SteadyStart[s],SteadyTurnovers,SteadyTrend[%],SteadyCV,SteadyStatus";

fn total_header(quantiles: &[f64]) -> String {
    let mut header = METRICS_CSV_HEADER
        .split_once(",DurationAvg")
        .unwrap()
        .0
        .replace("CountFail,Size", "CountFail,CountCorrupt,Size");
    timing_header(&mut header, quantiles);
    header
}

/// The columns that [timing_cells] fills for each timing.
pub(super) fn timing_header(header: &mut String, quantiles: &[f64]) {
    for name in ["Duration", "Latency", "Ttfb"] {
        header.push_str(&format!(",{name}Avg[us],{name}Min[us]"));
        for q in quantiles {
            // Double.toString switches to scientific notation below 0.001.
            let label = if *q < 0.001 {
                let scientific = format!("{q:E}");
                let (mantissa, exponent) = scientific.split_once('E').unwrap();
                let decimal = if mantissa.contains('.') { "" } else { ".0" };
                format!("{mantissa}{decimal}E{exponent}")
            } else {
                q.to_string()
            };
            header.push_str(&format!(",{name}Q_{label}[us]"));
        }
        header.push_str(&format!(",{name}Max[us]"));
    }
}

pub(super) fn timing_cells(
    cells: &mut Vec<String>,
    t: &Timing,
    quantiles: &[f64],
    blank_missing: bool,
    periodic: bool,
) {
    if blank_missing && t.hist.is_empty() {
        cells.resize(cells.len() + 3 + quantiles.len(), String::new());
        return;
    }
    cells.push(t.mean.to_string());
    cells.push(t.min.to_string());
    for &q in quantiles {
        cells.push(if periodic || !t.hist.is_empty() {
            t.percentile(q).to_string()
        } else {
            String::new()
        });
    }
    cells.push(t.max.to_string());
}

impl StepMetrics {
    pub(super) fn csv_row(
        &self,
        stats: Option<&Snapshot>,
        steady: Option<&Steady>,
        periodic: bool,
        nodes: usize,
    ) -> String {
        let mut cells = vec![
            format!(
                "\"{}\"",
                format_spt_iso8601_utc(stats.map_or_else(SystemTime::now, |s| {
                    // A steady snapshot stores the duration since the opening cut.
                    let start = steady.and_then(|window| window.start).unwrap_or_default();
                    self.wall_time(start + s.sample.time)
                }))
            ),
            self.op_type.as_str().to_owned(),
            self.concurrency.to_string(),
            nodes.to_string(),
        ];
        let quantiles: &[f64] = if periodic {
            &[0.25, 0.5, 0.75]
        } else {
            &self.settings.quantiles
        };
        if let Some(stats) = stats {
            let c = stats.sample.counts;
            let t = &stats.timings;
            cells.extend([
                stats.flight.to_string(),
                stats.mean_flight.to_string(),
                c.success.to_string(),
                c.failed.to_string(),
            ]);
            if !periodic {
                cells.push(c.corrupt.to_string());
            }
            cells.extend([
                c.bytes.to_string(),
                (stats.sample.time.as_millis() as f64 / 1000.).to_string(),
                if steady.is_some() && t.duration.hist.is_empty() {
                    String::new()
                } else {
                    (t.duration.sum as f64 / 1_000_000.).to_string()
                },
                stats.mean.success.to_string(),
                stats.last.success.to_string(),
                (stats.mean.bytes / MIB).to_string(),
                (stats.last.bytes / MIB).to_string(),
            ]);
            timing_cells(
                &mut cells,
                &t.duration,
                quantiles,
                steady.is_some(),
                periodic,
            );
            timing_cells(
                &mut cells,
                &t.latency,
                quantiles,
                steady.is_some(),
                periodic,
            );
            if !periodic {
                timing_cells(&mut cells, &t.ttfb, quantiles, true, false);
            }
        } else {
            // The four identity cells and status are the only populated cells.
            cells.resize(16 + 3 * (3 + quantiles.len()), String::new());
        }
        if let Some(s) = steady {
            cells.extend(
                [
                    s.start.map(|v| v.as_millis() as f64 / 1000.),
                    s.turnovers,
                    s.trend,
                    s.cv,
                ]
                .map(|v| v.map(|x| x.to_string()).unwrap_or_default()),
            );
            cells.push(s.status.as_str().to_owned());
        }
        cells.join(",")
    }

    /// Like [Rows::write_periodic] for a step on its own.
    pub fn write_periodic(&self, step_dir: &Path) -> io::Result<()> {
        // This is called on every sweep, and hardly ever writes.
        if self.settings.period.is_none() {
            return Ok(());
        }
        self.together().write_periodic(step_dir, &[])
    }

    /// Like [Rows::write_artifacts] for a step on its own.
    pub fn write_artifacts(&self, step_dir: &Path) -> io::Result<()> {
        self.together().write_artifacts(step_dir)
    }
}

impl Rows<'_> {
    /// Call after each manager tick. Writes the first sample immediately, then
    /// only when the configured period has elapsed. No history is buffered.
    /// Rows with a step ID in `beside` go to that directory.
    pub fn write_periodic(&self, step_dir: &Path, beside: &[(String, PathBuf)]) -> io::Result<()> {
        // The first load with such a file sets its pace for all of them.
        let Some((first, period)) = self.all.iter().find_map(|m| Some((m, m.settings.period?)))
        else {
            return Ok(());
        };
        let mut last = first.last_output.lock().unwrap();
        let now = first.started.elapsed();
        if last.is_some_and(|previous| now - previous < period) {
            return Ok(());
        }
        let cuts: Vec<_> = self
            .snapshots()
            .filter(|(metrics, _)| metrics.settings.period.is_some())
            .collect();
        if cuts[0].1.2 && last.is_some() {
            return Ok(());
        }
        let place = |id: &str| {
            let own = beside.iter().find(|(other, _)| other == id);
            own.map_or(step_dir, |(_, dir)| dir)
        };
        for dir in std::iter::once(step_dir).chain(beside.iter().map(|(_, dir)| &**dir)) {
            let rows = cuts.iter().filter(|(m, _)| place(&m.step_id) == dir);
            let mut rows = rows.peekable();
            if rows.peek().is_none() {
                continue;
            }
            fs::create_dir_all(dir)?;
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(last.is_none())
                .append(last.is_some())
                .open(dir.join("metrics.csv"))?;
            if last.is_none() {
                writeln!(file, "{METRICS_CSV_HEADER}")?;
            }
            for (metrics, (stats, _, _)) in rows {
                writeln!(file, "{}", metrics.csv_row(Some(stats), None, true, 1))?;
            }
        }
        // Keep the original cadence instead of adding tick latency on every row.
        *last = Some(last.map_or(now, |previous| {
            let periods = (now - previous).as_secs() / period.as_secs();
            previous + std::time::Duration::from_secs(periods * period.as_secs())
        }));
        Ok(())
    }

    /// Freeze after worker join and emit enabled files in the step directory.
    /// A very short step may finish before its first periodic observation.
    pub fn write_artifacts(&self, step_dir: &Path) -> io::Result<()> {
        self.finish();
        self.write_periodic(step_dir, &[])?;
        self.write_summary(step_dir, 1)
    }

    /// Only the totals of a step that [Self::finish] has frozen.
    pub fn write_summary(&self, step_dir: &Path, nodes: usize) -> io::Result<()> {
        if !self.all.iter().any(|metrics| metrics.settings.summary) {
            return Ok(());
        }
        fs::create_dir_all(step_dir)?;
        let header = total_header(&self.first().settings.quantiles);
        let mut total = format!("{header}\n");
        let mut window = format!("{header},{STEADY_COLUMNS}\n");
        let mut xml = String::from("<result>\n");
        let rows = self.snapshots().filter(|(m, _)| m.settings.summary);
        for (metrics, (stats, steady, _)) in rows {
            let steady = steady.expect("finish closes the steady window");
            total += &metrics.csv_row(Some(&stats), None, false, nodes);
            total.push('\n');
            window += &metrics.csv_row(steady.stats.as_ref(), Some(&steady), false, nodes);
            window.push('\n');
            xml += &metrics.result_xml(&stats, nodes);
        }
        xml += "</result>\n";
        fs::write(step_dir.join("metrics.total.csv"), total)?;
        fs::write(step_dir.join("metrics.steady.total.csv"), window)?;
        fs::write(step_dir.join("result.xml"), xml)
    }
}

impl StepMetrics {
    fn result_xml(&self, stats: &Snapshot, nodes: usize) -> String {
        let start = self
            .start_wall
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let elapsed = stats.sample.time.as_millis();
        let date = |time| format_spt_iso8601_utc(time)[..19].replace('T', " ");
        let lat = &stats.timings.latency;
        let dur = &stats.timings.duration;
        format!(
            concat!(
                "<result id=\"{}\" StartDate=\"{}\" StartTimestamp=\"{}\" ",
                "EndDate=\"{}\" EndTimestamp=\"{}\" operation=\"{}\" threads=\"{}\" ",
                "RequestThreads=\"{}\" clients=\"{}\" error=\"{}\" runtime=\"{}\" filesize=\"{}\" ",
                "tps=\"{}\" tps_unit=\"Fileps\" bw=\"{}\" bw_unit=\"MiBps\" ",
                "latency=\"{}\" latency_unit=\"us\" latency_min=\"{}\" latency_max=\"{}\" ",
                "duration=\"{}\" duration_unit=\"us\" duration_min=\"{}\" duration_max=\"{}\" />\n"
            ),
            escape(&self.step_id),
            date(self.start_wall),
            start,
            date(self.wall_time(stats.sample.time)),
            start + elapsed,
            self.op_type.as_str(),
            self.concurrency,
            self.concurrency,
            nodes,
            stats.sample.counts.failed,
            elapsed as f64 / 1000.,
            format_size(&self.settings.size),
            stats.mean.success,
            stats.mean.bytes / MIB,
            lat.mean,
            lat.min,
            lat.max,
            dur.mean,
            dur.min,
            dur.max,
        )
    }
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn format_size(text: &str) -> String {
    let parts = text.split('-').map(fixed_size).collect::<Option<Vec<_>>>();
    parts.map_or_else(|| escape(text), |p| p.join("-"))
}

fn fixed_size(text: &str) -> Option<String> {
    const UNITS: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];
    let mut value = spt_core::size::parse_engine(text)? as f64;
    let mut i = 0;
    while value >= 1024. && i + 1 < UNITS.len() {
        value /= 1024.;
        i += 1;
    }
    let precision = if value.fract() == 0. {
        0
    } else if value < 10. {
        3
    } else if value < 100. {
        2
    } else {
        1
    };
    Some(format!("{value:.precision$}{}", UNITS[i]))
}

#[cfg(test)]
mod tests {
    use super::format_size;

    #[test]
    fn xml_labels_follow_effective_whole_bytes() {
        assert_eq!(format_size("1.9B"), "1B");
        assert_eq!(format_size("1023.999B"), "1023B");
        assert_eq!(format_size(".5K-1.5MB"), "512B-1.500MiB");
        assert_eq!(format_size("<invalid>"), "&lt;invalid&gt;");
    }
}
