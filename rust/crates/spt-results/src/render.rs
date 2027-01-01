//! A summary as text. The whole report goes to a file, and a shorter one to
//! the message pane of the terminal display.
use crate::{
    Summary,
    identity::launcher,
    rows::MIXED,
    summary::{Metrics, Step, capital, label},
    text::{NONE, bytes, number, percent, seconds, table, width, wrap},
};

/// For the file.
const FULL: usize = 110;
const CONSOLE: usize = 100;
/// Room for both tables of a few phases.
const LINES: usize = 48;
const LINES_MIXED: usize = 60;
const COMPACT: usize = 72;
const MIBPS: &str = "MiB/s";

struct Report {
    text: String,
    width: usize,
    /// Each line has to fit.
    narrow: bool,
}

/// A dash if nothing was measured.
fn time_to_first_byte(value: f64) -> String {
    if value > 0.0 {
        number(value, "ms")
    } else {
        NONE.into()
    }
}

/// Each label once, with the number of its steps.
fn labels(all: &[String]) -> String {
    let count = |label: &String| all.iter().filter(|one| *one == label).count();
    let first = all
        .iter()
        .enumerate()
        .filter(|(i, label)| !all[..*i].contains(label));
    let texts = first.map(|(_, label)| match count(label) {
        1 => label.clone(),
        count => format!("{label} ×{count}"),
    });
    texts.collect::<Vec<_>>().join(", ")
}

impl Report {
    fn new(width: usize, narrow: bool) -> Self {
        Self {
            text: String::new(),
            width,
            narrow,
        }
    }

    fn line(&mut self, text: &str) {
        if !self.narrow {
            self.text += text;
            self.text.push('\n');
            return;
        }
        for line in wrap(text, self.width) {
            let chars: Vec<char> = line.chars().collect();
            let parts = chars
                .chunks(self.width)
                .map(|part| part.iter().collect::<String>());
            for part in parts.chain(chars.is_empty().then(String::new)) {
                self.text += &part;
                self.text.push('\n');
            }
        }
    }

    fn bullet(&mut self, label: &str, value: &str) {
        match (label, value) {
            (_, "") => {}
            ("", value) => self.line(&format!("  • {value}")),
            _ => self.line(&format!("  • {label:<18} {value}")),
        }
    }

    /// A long value below its own first line.
    fn aligned(&mut self, label: &str, value: &str) {
        let start = format!("  • {label:<18} ");
        for (i, line) in wrap(value, self.width - width(&start)).iter().enumerate() {
            let start = if i == 0 {
                start.clone()
            } else {
                " ".repeat(width(&start))
            };
            self.text += &format!("{start}{line}\n");
        }
    }

    fn end(&mut self) {
        self.text.push('\n');
    }

    fn identity(&mut self, summary: &Summary) {
        self.line("Environment");
        self.bullet("CLI", &launcher(&summary.params));
        match &summary.identity {
            None => self.bullet("Engine", "unavailable (engine identity was not recorded)"),
            Some(Err(reason)) => {
                self.bullet(
                    "Engine",
                    "unavailable (engine build information could not be verified)",
                );
                self.line(&format!(
                    "  WARNING: Engine Build Information unavailable: {reason}"
                ));
            }
            Some(Ok(identity)) => {
                let (line, notes) = identity.describe();
                self.bullet("Engine", &line);
                let mut notes = notes.iter();
                if let Some(note) = notes.next() {
                    self.line(&format!("  {note}"));
                }
                notes.for_each(|group| self.bullet("Engine group", group));
            }
        }
    }

    fn environment(&mut self, summary: &Summary) {
        let params = &summary.params;
        self.identity(summary);
        self.bullet("Spt image", &params.spt_image);
        self.bullet("API endpoint", &params.base_url);
        let hosts = params.hosts.iter();
        let hosts = hosts.map(|host| {
            if host.original.is_empty() {
                &host.host
            } else {
                &host.original
            }
        });
        let hosts: Vec<_> = hosts
            .map(String::as_str)
            .filter(|name| !name.is_empty())
            .collect();
        self.bullet(&format!("Hosts ({})", hosts.len()), &hosts.join(", "));
        let options = &params.results_options;
        let linger = options.shutdown_linger_seconds;
        let flags = [
            (options.auto_results, "auto-results on".to_owned()),
            (
                options.shutdown_on_complete,
                format!("shutdown-on-complete (linger {linger}s)"),
            ),
            (options.debug, "debug".to_owned()),
        ];
        self.flags("Runtime", flags);
        self.bullet("Scenario file", &params.scenario_stored_path);
        self.end();
    }

    fn flags<const N: usize>(&mut self, label: &str, flags: [(bool, String); N]) {
        let set = flags
            .into_iter()
            .filter(|(set, _)| *set)
            .map(|(_, text)| text);
        self.bullet(label, &set.collect::<Vec<_>>().join(", "));
    }

    fn workload(&mut self, summary: &Summary) {
        let params = &summary.params;
        let given = &params.scenario_params;
        let lists = params.is("list");
        self.line("Workload Configuration");
        self.bullet("Workload", &capital(&params.workload_type));
        let size = params.object_size();
        if lists {
            self.bullet("Object size", "not applicable");
        } else if !size.is_empty() {
            let count = match given.object_count {
                0 => String::new(),
                count => format!(" ({count} objects)"),
            };
            self.bullet("Object size", &(size + &count));
        } else if params.is("read") || params.is("read-verify") {
            self.bullet("Object size", "discovered at runtime");
        }
        if given.threads > 0 {
            self.bullet("Threads", &given.threads.to_string());
        }
        self.bullet("Endpoints", &given.endpoints.join(", "));
        self.bullet("Interfaces", &given.interfaces.join(","));
        let hosts = params
            .host_interfaces
            .iter()
            .map(|(host, names)| format!("{host}={names}"));
        self.bullet("Host interfaces", &hosts.collect::<Vec<_>>().join("; "));
        self.bullet("Event loops", &summary.event_loops);
        let base = given
            .bucket
            .trim_matches('/')
            .split('/')
            .next()
            .unwrap_or_default();
        match (&given.bucket_names[..], given.bucket_count) {
            ([first, .., last], _) => {
                let count = given.bucket_names.len();
                self.bullet("Buckets", &format!("{count} ({first} ... {last})"));
            }
            (_, count @ 2..) => {
                self.bullet(
                    "Buckets",
                    &format!("{count} ({base}-0 ... {base}-{})", count - 1),
                );
            }
            _ => self.bullet("Bucket", &given.bucket),
        }
        if lists {
            let prefix = if given.prefix.trim().is_empty() {
                "(not set)"
            } else {
                &given.prefix
            };
            self.bullet("Prefix", prefix);
        }
        self.bullet("Requested duration", &given.duration);
        let flags = [
            (given.cleanup, "cleanup".to_owned()),
            (given.keep_scenario, "keep-scenario".to_owned()),
            (given.slice_endpoints, "slice-endpoints".to_owned()),
        ];
        self.flags("Options", flags);
        self.end();
    }

    /// Two tables, as one would be wider than a terminal.
    fn performance(&mut self, summary: &Summary) {
        let lists = summary.steps.iter().any(|step| step.operation == "LIST");
        let names = match lists {
            true => ["Rate Avg", "Rate Steady"],
            false => ["IOPS Avg", "IOPS Steady"],
        };
        let rates = [
            "Phase",
            names[0],
            names[1],
            "Bandwidth Avg",
            "Bandwidth Steady",
        ];
        let sizes = [
            "Phase",
            "Object Size",
            "Success",
            "Data Moved",
            "Latency P50",
            "TTFB P50",
            "Failed",
        ];
        self.line("Performance by Phase");
        self.table(summary, &rates, 1, |_, step, metrics| {
            rate_row(step, metrics)
        });
        self.table(summary, &sizes, 2, phase_row);
    }

    fn table(
        &mut self,
        summary: &Summary,
        headers: &[&str],
        left: usize,
        row: impl Fn(&Summary, &Step, &Metrics) -> Vec<String>,
    ) {
        let none = |label: &str| {
            let mut row = vec![NONE.to_owned(); headers.len()];
            row[0] = label.into();
            row
        };
        let rows = summary.steps.iter().filter_map(|step| match &step.metrics {
            Some(metrics) => Some(row(summary, step, metrics)),
            None => (!step.quiet).then(|| none(&step.label)),
        });
        let mut rows: Vec<_> = rows.collect();
        // A step that is not there need not be a missing phase, unless there
        // is nothing else.
        if summary.sums().counted == 0 {
            rows.extend(summary.absent.iter().map(|id| none(&label(id))));
        }
        if rows.is_empty() {
            rows.push(none(NONE));
        }
        self.text += &table(headers, left, &rows);
    }

    fn data_paths(&mut self, summary: &Summary) {
        for step in &summary.steps {
            let Some(path) = &step.data_path else {
                continue;
            };
            let scope = if step.parts.is_empty() {
                ""
            } else {
                " (all payload operations of the step)"
            };
            self.line(&format!("RDMA Data Path — {}{scope}", step.label));
            self.bullet(
                "Requests",
                &format!(
                    "{} transfers reported over RDMA, {} payload requests sent over HTTP",
                    path.over_rdma, path.over_http
                ),
            );
            path.problems
                .iter()
                .for_each(|problem| self.bullet("Problem", problem));
            self.end();
        }
    }

    fn deletes(&mut self, summary: &Summary) {
        for step in &summary.steps {
            let Some(delete) = &step.delete else { continue };
            self.line(&format!("DELETE Results — {}", step.label));
            delete
                .lines
                .iter()
                .for_each(|(label, text)| self.bullet(label, text));
            self.end();
        }
    }

    fn integrity(&mut self, summary: &Summary) {
        let Some(found) = &summary.integrity else {
            return;
        };
        let digest = &found.digest_performance;
        self.line("Integrity Verification");
        self.bullet(
            "Finalization",
            if found.complete {
                "complete"
            } else {
                "incomplete"
            },
        );
        if found.verification_deferred {
            self.bullet("Verification", "deferred");
        }
        if found.selection_counts_valid && summary.steps.iter().any(|step| step.operation == "LIST")
        {
            self.bullet(
                "Discovery",
                &format!(
                    "source {}, unique {}, selected {}, delete markers excluded {}",
                    found.selection_source_count,
                    found.selection_unique_count,
                    found.selection_count,
                    found.excluded_delete_marker_count
                ),
            );
        }
        self.bullet(
            "Finalization error",
            found.finalization_error.as_deref().unwrap_or_default(),
        );
        self.bullet(
            "Selection",
            &format!(
                "selected {}, attempted {}, verified {}, remaining {}, corrupt {}",
                found.selection_count,
                found.verification_attempted_count,
                found.verified_count,
                found.remaining_count,
                found.corrupt_count
            ),
        );
        self.bullet(
            "Empty selection",
            &format!(
                "{} (allowed: {})",
                found.empty_selection, found.empty_allowed
            ),
        );
        self.bullet(
            "Digest work",
            &format!("{} objects, {}", digest.objects, bytes(digest.bytes)),
        );
        self.bullet(
            "Digest worker time",
            &format!("{:.6} s cumulative worker time", digest.hash_worker_seconds),
        );
        self.bullet(
            "Mean worker rate",
            &format!("{:.3} MiB/s", digest.mean_worker_hash_mib_per_second),
        );
        if let Some(delay) = digest.initial_write_delay_seconds_max_node {
            self.bullet(
                "Initial write delay",
                &format!("{delay:.6} s (maximum node interval)"),
            );
        }
        self.bullet(
            "Additional passes",
            &format!("{} full payload passes", digest.additional_payload_passes),
        );
        self.end();
    }

    fn ranges(&mut self, summary: &Summary) {
        for step in &summary.steps {
            let Some(ranges) = &step.ranges else { continue };
            let [
                selected,
                accepted,
                failed,
                unattempted,
                unresolved,
                sent,
                moved,
                local,
                http,
                response,
                transport,
            ] = ranges.total;
            self.line(&format!("Partial READ — {}", step.id));
            self.line(&format!(
                "  Terminal: {}; selected {selected}, successful {accepted}, failed {failed}, unattempted {unattempted}, unresolved {unresolved}",
                ranges.terminal
            ));
            self.line(&format!(
                "  Requests sent: {sent}; validated successful bytes: {moved}"
            ));
            self.line(&match ranges.workers {
                Some(count) => format!("  Worker count: {count}, checked against READ metrics"),
                None => "  Worker count: not independently verified".into(),
            });
            self.line(&format!(
                "  Failures: local selection {local}, HTTP {http}, response validation {response}, transport {transport}"
            ));
            for row in &ranges.rows {
                let offset = row
                    .offset
                    .map_or("random".into(), |offset| format!("fixed offset {offset}"));
                self.line(&format!(
                    "  Worker {} context {}: size {} bytes, {offset}, alignment {}",
                    row.worker, row.context, row.size, row.alignment
                ));
            }
            self.end();
        }
    }

    fn nic_paths(&mut self, summary: &Summary) {
        let lines: Vec<_> = summary
            .steps
            .iter()
            .filter_map(|step| step.nic_paths.as_deref())
            .collect();
        if !lines.is_empty() {
            lines.iter().for_each(|line| self.line(line));
            self.end();
        }
    }

    fn mixed(&mut self, summary: &Summary) {
        let steps: Vec<_> = summary
            .steps
            .iter()
            .filter(|step| !step.parts.is_empty())
            .collect();
        if steps.is_empty() {
            return;
        }
        self.line("Mixed Operation Breakdown");
        let shares = MIXED
            .iter()
            .filter_map(|operation| Some((operation, summary.params.share(operation)?)));
        let shares = shares.filter(|(_, share)| *share > 0);
        let shares: Vec<_> = shares
            .map(|(operation, share)| format!("{operation} {share}%"))
            .collect();
        for step in &steps {
            if !self.narrow || steps.len() > 1 {
                self.line(&format!("Step: {}", step.id));
            }
            if !self.narrow && !shares.is_empty() {
                self.line(&format!("Configured distribution: {}", shares.join(", ")));
            }
            let done = |one: &Metrics| one.succeeded + one.failed;
            let all: u64 = step.parts.iter().map(|(_, one)| done(one)).sum();
            let rows = step.parts.iter().map(|(operation, one)| {
                let share = summary.params.share(operation);
                let actual = match all {
                    0 => "0".into(),
                    all => format!(
                        "{} ({})",
                        percent(done(one) as f64 * 100.0 / all as f64),
                        done(one)
                    ),
                };
                let mut row = vec![
                    operation.clone(),
                    share.map_or("-".into(), |share| percent(f64::from(share))),
                    actual,
                ];
                if !self.narrow {
                    row.extend([
                        one.succeeded.to_string(),
                        one.failed.to_string(),
                        bytes(one.bytes),
                    ]);
                }
                row.push(number(one.rate, "ops/s"));
                if !self.narrow {
                    row.push(number(one.bandwidth, MIBPS));
                }
                row.extend([number(one.latency, "ms"), time_to_first_byte(one.ttfb)]);
                row
            });
            let rows: Vec<_> = rows.collect();
            let headers: &[&str] = match self.narrow {
                true => &[
                    "Operation",
                    "Configured",
                    "Actual Ops",
                    "IOPS Avg",
                    "Latency P50",
                    "TTFB P50",
                ],
                false => &[
                    "Operation",
                    "Configured",
                    "Actual Ops",
                    "Success",
                    "Failure",
                    "Data Moved",
                    "IOPS Avg",
                    "Bandwidth Avg",
                    "Latency P50",
                    "TTFB P50",
                ],
            };
            self.text += &table(headers, 1, &rows);
            if !self.narrow {
                self.end();
            }
        }
    }

    /// Partial or unknown totals have another first line than those of a whole
    /// run, so that no tool takes them for these.
    fn totals(&mut self, summary: &Summary) {
        let sums = summary.sums();
        let absent: Vec<_> = summary.absent.iter().map(|id| label(id)).collect();
        let missing = sums.missing.len();
        let known = sums.counted > 0 || missing + absent.len() + sums.quiet.len() == 0;
        let part = match missing {
            0 => String::new(),
            _ => format!(" ({} of {} phases)", sums.counted, sums.counted + missing),
        };
        let (duration, moved) = (seconds(sums.seconds), bytes(sums.bytes));
        if self.narrow {
            self.text += &match known {
                true => format!("Totals{part}: duration {duration}, data moved {moved}\n"),
                false => "Totals: unavailable (no phase has metrics)\n".into(),
            };
            return;
        }
        let mut uncounted = Vec::new();
        if missing > 0 {
            uncounted.push(format!("{} (metrics unavailable)", labels(&sums.missing)));
        }
        if !known && !sums.quiet.is_empty() {
            uncounted.push(format!(
                "{} (without metrics on purpose)",
                labels(&sums.quiet)
            ));
        }
        if !known && !absent.is_empty() {
            uncounted.push(format!("{} (not in results)", labels(&absent)));
        }
        if known {
            self.line(&format!("Run Totals{part}"));
            self.bullet("Duration", &duration);
            self.bullet("Data moved", &moved);
            if missing > 0 {
                self.bullet(
                    "Failed requests",
                    &format!("{} (counted phases only)", sums.failed),
                );
            } else if sums.failed > 0 {
                self.bullet("Failed requests", &sums.failed.to_string());
            }
        } else {
            self.line("Run Totals");
            for name in ["Duration", "Data moved", "Failed requests"] {
                self.bullet(name, "unavailable");
            }
        }
        if !uncounted.is_empty() {
            self.aligned("Not counted", &uncounted.join("; "));
        }
        self.bullet("Missing steps", &summary.absent.join(", "));
        self.end();
    }

    fn warnings(&mut self, summary: &Summary) {
        if !summary.warnings.is_empty() {
            self.line("Warnings");
            summary
                .warnings
                .iter()
                .for_each(|text| self.bullet("", text));
            self.end();
        }
        let steps = summary
            .steps
            .iter()
            .filter(|step| !step.incomplete.is_empty());
        let steps: Vec<_> = steps.collect();
        if !steps.is_empty() {
            self.line("Artifact Health");
            for step in steps {
                let names = step.incomplete.join(", ");
                self.bullet(
                    "",
                    &format!("{} missing required artifacts: {names}", step.id),
                );
            }
            self.end();
        }
    }
}

fn rate_row(step: &Step, metrics: &Metrics) -> Vec<String> {
    let rates = metrics.steady.unwrap_or(Err("missing"));
    let steady = |of: fn((f64, f64)) -> f64, unit: &str| match rates {
        Ok(rates) => number(of(rates), unit),
        Err(reason) => format!("n/a ({reason})"),
    };
    let mut row = vec![
        step.label.clone(),
        number(metrics.rate, "ops/s"),
        steady(|(rate, _)| rate, "ops/s"),
        number(metrics.bandwidth, MIBPS),
        steady(|(_, bandwidth)| bandwidth, MIBPS),
    ];
    if step.operation == "LIST" {
        // The objects can be those of a selection, which has no window.
        row[1] = number(metrics.rate, "objects/s");
        row[2..].fill(NONE.into());
    } else if step.operation == "DELETE" {
        row[3..].fill(NONE.into());
    }
    row
}

/// The failures are last, as tools know the third column as the successes.
fn phase_row(summary: &Summary, step: &Step, metrics: &Metrics) -> Vec<String> {
    let mut size = metrics.size.clone();
    if size.is_empty() {
        size = summary.params.object_size();
    }
    if size.is_empty() {
        size = NONE.into();
    }
    let (mut moved, mut succeeded) = (bytes(metrics.bytes), metrics.succeeded.to_string());
    let (mut latency, mut ttfb) = (
        number(metrics.latency, "ms"),
        time_to_first_byte(metrics.ttfb),
    );
    match &*step.operation {
        "LIST" => {
            (size, moved) = (NONE.into(), NONE.into());
            succeeded += " object identities";
        }
        "DELETE" => {
            (size, moved, ttfb) = (NONE.into(), NONE.into(), NONE.into());
            succeeded += " logical API requests";
            if let Some(delete) = &step.delete {
                latency = delete
                    .latency
                    .map_or(NONE.into(), |median| number(median, "ms"));
            }
        }
        _ if !step.parts.is_empty() => (latency, ttfb) = ("see ops".into(), "see ops".into()),
        _ => {}
    }
    vec![
        step.label.clone(),
        size,
        succeeded,
        moved,
        latency,
        ttfb,
        metrics.failed.to_string(),
    ]
}

impl Summary {
    /// The whole report.
    pub fn full(&self) -> String {
        self.report(FULL)
    }

    fn report(&self, width: usize) -> String {
        let mut report = Report::new(width, false);
        let mut title = format!(" SPT Run Summary  •  {}  •  {} UTC", self.name, self.at);
        let length = title.chars().count() + 2;
        if length > width {
            title = title.chars().take(width - 5).chain("...".chars()).collect();
        }
        let border = "=".repeat(length.clamp(60, width));
        report.text = format!("{border}\n{title}\n{border}\n\n");
        report.environment(self);
        report.workload(self);
        report.performance(self);
        report.end();
        report.data_paths(self);
        report.deletes(self);
        report.integrity(self);
        report.ranges(self);
        report.nic_paths(self);
        report.mixed(self);
        report.totals(self);
        report.warnings(self);
        report.text.trim_end_matches('\n').to_owned() + "\n"
    }

    /// As much of the report as a terminal shows at once.
    pub fn console(&self) -> String {
        let text = self.report(CONSOLE);
        let mixed = self.steps.iter().any(|step| !step.parts.is_empty());
        let limit = if mixed { LINES_MIXED } else { LINES };
        if text.lines().count() < limit {
            return text;
        }
        let lines: Vec<_> = text.lines().take(limit - 1).collect();
        lines.join("\n") + "\n… (report truncated; see file for full details)\n"
    }

    /// The numbers, for a narrow pane.
    pub fn compact(&self) -> String {
        let mut report = Report::new(COMPACT, true);
        report.line(&format!("Run {} ({})", self.name, self.at));
        report.identity(self);
        report.end();
        report.performance(self);
        report.data_paths(self);
        report.integrity(self);
        report.ranges(self);
        report.nic_paths(self);
        report.mixed(self);
        report.totals(self);
        if !self.warnings.is_empty() {
            report.text += "Warnings:\n";
            for line in self
                .warnings
                .iter()
                .flat_map(|text| wrap(text, COMPACT - 4))
            {
                report.text += &format!("    {line}\n");
            }
        }
        report.text
    }
}
